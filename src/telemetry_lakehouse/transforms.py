"""Pure transformation logic (pandas), used by the local pipeline and the unit tests.

The Databricks jobs in `spark_jobs.py` implement the same rules in PySpark/Delta.
Every function here takes DataFrames in and returns DataFrames out (no I/O),
which keeps the logic easy to test.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from . import config as cfg

OPEN_END = pd.Timestamp("9999-12-31")


# --------------------------------------------------------------------------- silver
def standardize(raw: pd.DataFrame) -> pd.DataFrame:
    """Parse timestamps to UTC and convert every site to standard units (deg C, bar)."""
    df = raw.copy()
    df["event_ts"] = pd.to_datetime(df["event_ts"], utc=True, errors="coerce").dt.tz_localize(None)
    temp = pd.to_numeric(df["temperature"], errors="coerce")
    is_f = df["temperature_unit"].astype("string").str.upper().eq("F").fillna(False)
    df["temperature_c"] = np.where(is_f, (temp - 32) * 5 / 9, temp).round(3)
    pres = pd.to_numeric(df["pressure"], errors="coerce")
    is_psi = df["pressure_unit"].astype("string").str.lower().eq("psi").fillna(False)
    df["pressure_bar"] = np.where(is_psi, pres * cfg.PSI_TO_BAR, pres).round(3)
    for c in ["vibration_mm_s", "rpm", "flow_m3h"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df.drop(columns=["temperature", "temperature_unit", "pressure", "pressure_unit"])


def validate(df: pd.DataFrame, known_equipment: set[str]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split rows into (valid, quarantined). Quarantined rows carry every reason they failed."""
    reasons = pd.Series([[] for _ in range(len(df))], index=df.index, dtype=object)

    def flag(mask: pd.Series, reason: str) -> None:
        for i in df.index[mask.fillna(False).astype(bool)]:
            reasons.at[i].append(reason)

    for col in cfg.REQUIRED_FIELDS:
        flag(df[col].isna(), f"missing_{col}")
    for col, (lo, hi) in cfg.PLAUSIBLE_RANGES.items():
        flag(df[col].isna(), f"missing_{col}")
        flag(df[col].notna() & ~df[col].between(lo, hi), f"out_of_range_{col}")
    flag(df["equipment_id"].notna() & ~df["equipment_id"].isin(known_equipment), "unknown_equipment")

    bad = reasons.map(len) > 0
    quarantined = df[bad].copy()
    quarantined["dq_reasons"] = reasons[bad].map(";".join)
    return df[~bad].copy(), quarantined


def dedupe_latest(df: pd.DataFrame, key: list[str] = cfg.TELEMETRY_KEY) -> pd.DataFrame:
    """Keep one row per key: the most recently ingested (deterministic tie-break on file name)."""
    return (df.sort_values(key + ["_batch_id", "_source_file"])
              .drop_duplicates(subset=key, keep="last")
              .reset_index(drop=True))


def merge_upsert(existing: pd.DataFrame | None, incoming: pd.DataFrame, key: list[str]) -> pd.DataFrame:
    """MERGE semantics: update rows whose key exists, insert the rest. Re-running is a no-op."""
    if existing is None or existing.empty:
        return dedupe_latest(incoming, key) if "_batch_id" in incoming else incoming.reset_index(drop=True)
    combined = pd.concat([existing, incoming], ignore_index=True)
    if "_batch_id" in combined:
        return dedupe_latest(combined, key)
    return combined.drop_duplicates(subset=key, keep="last").reset_index(drop=True)


# --------------------------------------------------------------------------- dimension
def apply_scd2(dim: pd.DataFrame | None, snapshot: pd.DataFrame, effective_date: str) -> pd.DataFrame:
    """SCD Type 2 for the equipment dimension.

    * changed tracked attributes -> close the current row (valid_to = day before) and add a new version
    * new equipment               -> insert
    * unchanged                   -> nothing (so re-applying the same snapshot is idempotent)
    """
    eff = pd.Timestamp(effective_date)
    snap = snapshot.copy()
    snap["row_hash"] = snap[cfg.DIM_TRACKED_COLUMNS].astype(str).agg("||".join, axis=1)

    def new_rows(rows: pd.DataFrame) -> pd.DataFrame:
        out = rows.copy()
        out["valid_from"], out["valid_to"], out["is_current"] = eff, OPEN_END, True
        return out

    if dim is None or dim.empty:
        dim, inserts = None, new_rows(snap)
        next_sk = 1
    else:
        dim = dim.copy()
        current = dim[dim["is_current"]]
        joined = snap.merge(current[["equipment_id", "row_hash"]], on="equipment_id",
                            how="left", suffixes=("", "_cur"))
        is_new = joined["row_hash_cur"].isna()
        is_changed = ~is_new & (joined["row_hash"] != joined["row_hash_cur"])
        changed_ids = set(joined.loc[is_changed, "equipment_id"])
        close = dim["is_current"] & dim["equipment_id"].isin(changed_ids)
        dim.loc[close, "valid_to"] = eff - pd.Timedelta(days=1)
        dim.loc[close, "is_current"] = False
        inserts = new_rows(joined.loc[is_new | is_changed, snap.columns])
        next_sk = int(dim["equipment_sk"].max()) + 1

    # Surrogate keys: existing rows keep theirs forever; new versions get the next numbers.
    inserts = inserts.sort_values("equipment_id").reset_index(drop=True)
    inserts.insert(0, "equipment_sk", range(next_sk, next_sk + len(inserts)))
    out = inserts if dim is None else pd.concat([dim, inserts], ignore_index=True)
    return out.sort_values(["equipment_id", "valid_from"]).reset_index(drop=True)


def point_in_time_dim(readings: pd.DataFrame, dim: pd.DataFrame) -> pd.DataFrame:
    """Attach the dimension version that was valid on each reading's date (SCD2 point-in-time join)."""
    cols = ["equipment_id", "equipment_sk", "equipment_type", "rated_max_temp_c",
            "rated_max_vibration_mm_s", "valid_from", "valid_to"]
    m = readings.merge(dim[cols], on="equipment_id", how="left")
    day = m["event_ts"].dt.normalize()
    m = m[(day >= m["valid_from"]) & (day <= m["valid_to"])]
    return m.drop(columns=["valid_from", "valid_to"])


# --------------------------------------------------------------------------- gold
def hourly_metrics(silver: pd.DataFrame) -> pd.DataFrame:
    df = silver.assign(hour_ts=silver["event_ts"].dt.floor("h"))
    agg = df.groupby(["equipment_id", "hour_ts"]).agg(
        readings=("event_ts", "count"),
        avg_temperature_c=("temperature_c", "mean"), max_temperature_c=("temperature_c", "max"),
        avg_pressure_bar=("pressure_bar", "mean"),
        avg_vibration_mm_s=("vibration_mm_s", "mean"), max_vibration_mm_s=("vibration_mm_s", "max"),
        std_vibration_mm_s=("vibration_mm_s", "std"),
        avg_rpm=("rpm", "mean"), avg_flow_m3h=("flow_m3h", "mean"),
    ).reset_index()
    num = agg.select_dtypes("number").columns.drop("readings")
    agg[num] = agg[num].round(3)
    return agg


def score_anomalies(silver: pd.DataFrame, dim: pd.DataFrame) -> pd.DataFrame:
    """Rolling z-score per equipment against its own recent baseline, plus rated-limit breaches."""
    df = point_in_time_dim(silver.sort_values(["equipment_id", "event_ts"]), dim)
    parts = []
    for _, g in df.groupby("equipment_id", sort=True):
        g = g.sort_values("event_ts").copy()
        flags = pd.Series(False, index=g.index)
        for sig in cfg.ANOMALY_SIGNALS:
            base = g[sig].shift(1).rolling(cfg.ROLLING_BASELINE_READINGS, min_periods=cfg.MIN_BASELINE_READINGS)
            mean, std = base.mean(), base.std().clip(lower=cfg.MIN_STD[sig])
            g[f"{sig}_z"] = ((g[sig] - mean) / std).round(2)
            flags |= g[f"{sig}_z"].abs() > cfg.Z_SCORE_THRESHOLD
        g["limit_breach"] = (g["vibration_mm_s"] > g["rated_max_vibration_mm_s"]) | \
                            (g["temperature_c"] > g["rated_max_temp_c"])
        g["is_anomaly"] = flags | g["limit_breach"]
        parts.append(g)
    return pd.concat(parts, ignore_index=True) if parts else df.assign(is_anomaly=False)


def build_events(scored: pd.DataFrame) -> pd.DataFrame:
    """Collapse anomalous readings into events (gaps-and-islands with a tolerance)."""
    a = scored[scored["is_anomaly"]].sort_values(["equipment_id", "event_ts"]).copy()
    cols = ["equipment_id", "event_start", "event_end", "anomalous_readings",
            "peak_vibration_mm_s", "peak_temperature_c", "limit_breach"]
    if a.empty:
        return pd.DataFrame(columns=cols)
    gap = a.groupby("equipment_id")["event_ts"].diff() > pd.Timedelta(minutes=cfg.EVENT_GAP_MINUTES)
    first = a["equipment_id"] != a["equipment_id"].shift()
    a["event_no"] = (gap | first).cumsum()
    ev = a.groupby(["equipment_id", "event_no"]).agg(
        event_start=("event_ts", "min"), event_end=("event_ts", "max"),
        anomalous_readings=("event_ts", "count"),
        peak_vibration_mm_s=("vibration_mm_s", "max"), peak_temperature_c=("temperature_c", "max"),
        limit_breach=("limit_breach", "any"),
    ).reset_index().drop(columns="event_no")
    return ev[ev["anomalous_readings"] >= cfg.MIN_EVENT_READINGS].reset_index(drop=True)[cols]


def daily_health(silver: pd.DataFrame, scored: pd.DataFrame) -> pd.DataFrame:
    """One row per equipment per day: data completeness, anomaly minutes and a simple health score."""
    s = silver.assign(event_date=silver["event_ts"].dt.normalize())
    base = s.groupby(["equipment_id", "event_date"]).agg(
        readings=("event_ts", "count"), max_vibration_mm_s=("vibration_mm_s", "max"),
        avg_temperature_c=("temperature_c", "mean")).reset_index()
    sc = scored.assign(event_date=scored["event_ts"].dt.normalize())
    anom = sc.groupby(["equipment_id", "event_date"])["is_anomaly"].sum().rename("anomaly_minutes").reset_index()
    out = base.merge(anom, on=["equipment_id", "event_date"], how="left").fillna({"anomaly_minutes": 0})
    out["completeness_pct"] = (100 * out["readings"] / 1440).clip(upper=100).round(2)
    out["health_score"] = (100 - 0.5 * out["anomaly_minutes"] - 0.5 * (100 - out["completeness_pct"])) \
        .clip(lower=0).round(1)
    out["avg_temperature_c"] = out["avg_temperature_c"].round(3)
    return out
