"""Local, laptop-sized run of the medallion pipeline (pandas, CSV tables).

Same rules as the Databricks jobs, so you can run, test and debug the logic
without a cluster. Behaviour:

* incremental: only landing files not yet processed are read (tracked in state.json)
* idempotent: re-running with no new files changes nothing; reprocessing uses MERGE semantics
* atomic: all tables are computed in memory, the data quality gate runs, and only then are
  tables and state written (a failed run leaves the warehouse untouched and is safely retried)

Usage:
    python -m telemetry_lakehouse.local_pipeline --landing data/landing/telemetry \
        --snapshot data/reference/equipment_master_v1.csv --effective-date 2026-12-01 --warehouse warehouse
"""
from __future__ import annotations

import argparse
import glob
import json
import os

import pandas as pd

from . import config as cfg
from . import transforms as t

TABLE_DATES = {
    "dim_equipment": ["valid_from", "valid_to"],
    "bronze_telemetry": [],
    "bronze_corrupt": [],
    "silver_telemetry": ["event_ts"],
    "silver_quarantine": ["event_ts"],
    "gold_equipment_hourly": ["hour_ts"],
    "gold_anomaly_events": ["event_start", "event_end"],
    "gold_equipment_daily_health": ["event_date"],
}


class DataQualityError(RuntimeError):
    pass


class Warehouse:
    def __init__(self, root: str):
        self.root = root
        os.makedirs(root, exist_ok=True)

    def path(self, name: str) -> str:
        return os.path.join(self.root, f"{name}.csv")

    def read(self, name: str) -> pd.DataFrame | None:
        p = self.path(name)
        if not os.path.exists(p):
            return None
        df = pd.read_csv(p, parse_dates=TABLE_DATES[name])
        if "is_current" in df:
            df["is_current"] = df["is_current"].astype(bool)
        return df

    def write(self, name: str, df: pd.DataFrame) -> None:
        tmp = self.path(name) + ".tmp"
        df.to_csv(tmp, index=False)
        os.replace(tmp, self.path(name))            # atomic file swap

    def state(self) -> dict:
        p = os.path.join(self.root, "state.json")
        if os.path.exists(p):
            with open(p) as f:
                return json.load(f)
        return {"processed_files": [], "last_batch_id": 0, "runs": []}

    def save_state(self, state: dict) -> None:
        tmp = os.path.join(self.root, "state.json.tmp")
        with open(tmp, "w") as f:
            json.dump(state, f, indent=2, default=str)
        os.replace(tmp, os.path.join(self.root, "state.json"))


def read_landing_files(files: list[str], landing: str, batch_id: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    rows, corrupt = [], []
    for path in files:
        rel = os.path.relpath(path, landing)
        with open(path) as f:
            for line_no, line in enumerate(f, 1):
                if not line.strip():
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    corrupt.append({"_source_file": rel, "line_no": line_no, "raw": line.strip()[:500],
                                    "_batch_id": batch_id})
                    continue
                rec.update({"_source_file": rel, "_batch_id": batch_id})
                rows.append(rec)
    return pd.DataFrame(rows), pd.DataFrame(corrupt, columns=["_source_file", "line_no", "raw", "_batch_id"])


def run(landing: str, snapshot: str, effective_date: str, warehouse: str, max_files: int | None = None) -> dict:
    wh = Warehouse(warehouse)
    state = wh.state()

    # 1) Dimension: SCD Type 2 from the equipment master snapshot.
    dim = t.apply_scd2(wh.read("dim_equipment"), pd.read_csv(snapshot), effective_date)
    known = set(dim.loc[dim["is_current"], "equipment_id"])

    # 2) Incremental file discovery.
    all_files = sorted(glob.glob(os.path.join(landing, "**", "*.jsonl"), recursive=True))
    done = set(state["processed_files"])
    new_files = [f for f in all_files if os.path.relpath(f, landing) not in done]
    if max_files is not None:
        new_files = new_files[:max_files]
    report = {"effective_date": effective_date, "new_files": len(new_files)}
    if not new_files:
        wh.write("dim_equipment", dim)
        report["status"] = "NO_NEW_DATA"
        return report

    batch_id = state["last_batch_id"] + 1

    # 3) Bronze: raw records exactly as received, plus lineage columns.
    bronze_new, corrupt_new = read_landing_files(new_files, landing, batch_id)
    bronze = pd.concat([x for x in [wh.read("bronze_telemetry"), bronze_new] if x is not None], ignore_index=True)
    corrupt = pd.concat([x for x in [wh.read("bronze_corrupt"), corrupt_new] if x is not None], ignore_index=True)

    # 4) Silver: standardise -> validate (quarantine) -> dedupe -> MERGE.
    std = t.standardize(bronze_new)
    valid, quarantined = t.validate(std, known)
    valid_dedup = t.dedupe_latest(valid)
    silver = t.merge_upsert(wh.read("silver_telemetry"), valid_dedup, cfg.TELEMETRY_KEY)
    quarantine = pd.concat([x for x in [wh.read("silver_quarantine"), quarantined] if x is not None],
                           ignore_index=True)

    # 5) Gold hourly metrics: recompute only the (equipment, hour) slices touched by this batch.
    touched = valid_dedup.assign(hour_ts=valid_dedup["event_ts"].dt.floor("h"))[["equipment_id", "hour_ts"]] \
        .drop_duplicates()
    silver_h = silver.assign(hour_ts=silver["event_ts"].dt.floor("h"))
    affected = silver_h.merge(touched, on=["equipment_id", "hour_ts"]).drop(columns="hour_ts")
    hourly = t.merge_upsert(wh.read("gold_equipment_hourly"), t.hourly_metrics(affected),
                            ["equipment_id", "hour_ts"])

    # 6) Anomalies + daily health for affected equipment (rolling baselines need their full history).
    eq = set(valid_dedup["equipment_id"])
    scored = t.score_anomalies(silver[silver["equipment_id"].isin(eq)], dim)
    events_old, health_old = wh.read("gold_anomaly_events"), wh.read("gold_equipment_daily_health")
    events = pd.concat([x for x in [None if events_old is None else events_old[~events_old["equipment_id"].isin(eq)],
                                    t.build_events(scored)] if x is not None], ignore_index=True)
    health = pd.concat([x for x in [None if health_old is None else health_old[~health_old["equipment_id"].isin(eq)],
                                    t.daily_health(silver[silver["equipment_id"].isin(eq)], scored)]
                        if x is not None], ignore_index=True)

    # 7) Data quality gate: fail BEFORE writing anything if the batch is too dirty.
    received = len(bronze_new) + len(corrupt_new)
    q_rate = (len(quarantined) + len(corrupt_new)) / max(received, 1)
    reasons = quarantined["dq_reasons"].str.split(";").explode().value_counts().to_dict() if len(quarantined) else {}
    report.update({
        "batch_id": batch_id, "records_received": received, "corrupt_lines": len(corrupt_new),
        "quarantined_rows": len(quarantined), "quarantine_reasons": reasons,
        "duplicates_removed": len(valid) - len(valid_dedup), "valid_rows": len(valid_dedup),
        "quarantine_rate": round(q_rate, 4), "silver_total_rows": len(silver),
        "anomaly_events_total": len(events),
    })
    if q_rate > cfg.MAX_QUARANTINE_RATE:
        report["status"] = "FAILED_DQ_GATE"
        raise DataQualityError(json.dumps(report, default=str))

    # 8) Publish: write tables, then advance state LAST (so a crash means a clean retry).
    for name, df in [("dim_equipment", dim), ("bronze_telemetry", bronze), ("bronze_corrupt", corrupt),
                     ("silver_telemetry", silver.sort_values(cfg.TELEMETRY_KEY)), ("silver_quarantine", quarantine),
                     ("gold_equipment_hourly", hourly.sort_values(["equipment_id", "hour_ts"])),
                     ("gold_anomaly_events", events.sort_values(["equipment_id", "event_start"])),
                     ("gold_equipment_daily_health", health.sort_values(["equipment_id", "event_date"]))]:
        wh.write(name, df.reset_index(drop=True))
    report["status"] = "SUCCESS"
    state["processed_files"] += [os.path.relpath(f, landing) for f in new_files]
    state["last_batch_id"] = batch_id
    state["runs"].append(report)
    wh.save_state(state)
    return report


def evaluate_detection(warehouse: str, ground_truth_csv: str) -> dict:
    """Compare detected anomaly events with the injected degradation episodes."""
    events = Warehouse(warehouse).read("gold_anomaly_events")
    truth = pd.read_csv(ground_truth_csv, parse_dates=["start_ts", "end_ts"])
    detected, lead = 0, []
    matched = pd.Series(False, index=events.index)
    for ep in truth.itertuples():
        hit = (events["equipment_id"] == ep.equipment_id) & (events["event_start"] <= ep.end_ts) & \
              (events["event_end"] >= ep.start_ts)
        if hit.any():
            detected += 1
            matched |= hit
            first = events.loc[hit, "event_start"].min()
            lead.append(round((first - ep.start_ts).total_seconds() / 60))
    return {"episodes": len(truth), "episodes_detected": detected,
            "minutes_from_episode_start_to_first_alert": lead,
            "events_total": len(events), "events_outside_episodes": int((~matched).sum())}


def main() -> None:
    ap = argparse.ArgumentParser(description="Run the local medallion pipeline")
    ap.add_argument("--landing", default="data/landing/telemetry")
    ap.add_argument("--snapshot", default="data/reference/equipment_master_v1.csv")
    ap.add_argument("--effective-date", default="2026-12-01")
    ap.add_argument("--warehouse", default="warehouse")
    ap.add_argument("--max-files", type=int, default=None, help="process at most N new files (simulate batches)")
    ap.add_argument("--ground-truth", default="data/reference/degradation_ground_truth.csv")
    args = ap.parse_args()
    print(json.dumps(run(args.landing, args.snapshot, args.effective_date, args.warehouse, args.max_files),
                     indent=2, default=str))
    if os.path.exists(args.ground_truth) and os.path.exists(os.path.join(args.warehouse, "gold_anomaly_events.csv")):
        print(json.dumps(evaluate_detection(args.warehouse, args.ground_truth), indent=2, default=str))


if __name__ == "__main__":
    main()
