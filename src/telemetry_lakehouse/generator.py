"""Synthetic industrial equipment telemetry generator.

Simulates minute-level sensor readings from electric submersible pumps (ESP),
gas compressors and gas turbines at three sites, written as hourly JSON-lines
files into a landing zone, the way an IoT gateway would drop them.

Real-world problems are injected on purpose so the pipeline has something to handle:
  * one site reports temperature in Fahrenheit and pressure in psi
  * missing values, physically impossible readings, corrupt JSON lines
  * duplicate (re-sent) records and an unknown equipment ID
  * late-arriving records that land in a later hour's file
  * gradual degradation episodes (vibration and temperature drift) on some
    equipment, with the ground truth saved for evaluating anomaly detection

Usage:
    python -m telemetry_lakehouse.generator --out data --start 2026-12-01 --days 3
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

# Typical operating point (mean, std) per equipment type, in standard units.
PROFILES = {
    "ESP_PUMP": {"temperature_c": (95, 1.5), "pressure_bar": (180, 4), "vibration_mm_s": (2.5, 0.25),
                 "rpm": (3500, 30), "flow_m3h": (120, 4)},
    "GAS_COMPRESSOR": {"temperature_c": (80, 1.2), "pressure_bar": (70, 2), "vibration_mm_s": (3.5, 0.3),
                       "rpm": (9000, 60), "flow_m3h": (900, 20)},
    "GAS_TURBINE": {"temperature_c": (540, 4), "pressure_bar": (18, 0.5), "vibration_mm_s": (4.0, 0.3),
                    "rpm": (12000, 80), "flow_m3h": (1500, 30)},
}
RATED_LIMITS = {  # (rated_max_temp_c, rated_max_vibration_mm_s)
    "ESP_PUMP": (120, 7.1),
    "GAS_COMPRESSOR": (105, 9.0),
    "GAS_TURBINE": (600, 11.0),
}
SITES = {
    "SITE_PERMIAN": {"country": "US", "temp_unit": "F", "pressure_unit": "psi"},
    "SITE_NORTH_SEA": {"country": "UK", "temp_unit": "C", "pressure_unit": "bar"},
    "SITE_ABU_DHABI": {"country": "AE", "temp_unit": "C", "pressure_unit": "bar"},
}


def build_equipment_master() -> pd.DataFrame:
    rows = []
    types = list(PROFILES.keys())
    n = 0
    for site in SITES:
        for i in range(4):
            n += 1
            etype = types[i % len(types)]
            max_t, max_v = RATED_LIMITS[etype]
            rows.append({"equipment_id": f"EQ-{n:03d}", "site_id": site, "equipment_type": etype,
                         "rated_max_temp_c": max_t, "rated_max_vibration_mm_s": max_v, "status": "ACTIVE"})
    return pd.DataFrame(rows)


def master_snapshot_v2(master: pd.DataFrame) -> pd.DataFrame:
    """Second snapshot of the equipment master, used to demonstrate SCD Type 2:
    EQ-002 overhauled (higher vibration rating), EQ-007 moved site, EQ-013 commissioned."""
    v2 = master.copy()
    v2.loc[v2.equipment_id == "EQ-002", "rated_max_vibration_mm_s"] = 10.0
    v2.loc[v2.equipment_id == "EQ-007", "site_id"] = "SITE_ABU_DHABI"
    new = {"equipment_id": "EQ-013", "site_id": "SITE_NORTH_SEA", "equipment_type": "ESP_PUMP",
           "rated_max_temp_c": 120, "rated_max_vibration_mm_s": 7.1, "status": "ACTIVE"}
    return pd.concat([v2, pd.DataFrame([new])], ignore_index=True)


def generate(out_dir: str, start: str = "2026-12-01", days: int = 3, seed: int = 42) -> dict:
    rng = np.random.default_rng(seed)
    start_ts = datetime.fromisoformat(start)
    minutes = days * 24 * 60
    timestamps = [start_ts + timedelta(minutes=m) for m in range(minutes)]

    master = build_equipment_master()
    landing = os.path.join(out_dir, "landing", "telemetry")
    os.makedirs(landing, exist_ok=True)
    os.makedirs(os.path.join(out_dir, "reference"), exist_ok=True)
    master.to_csv(os.path.join(out_dir, "reference", "equipment_master_v1.csv"), index=False)
    master_snapshot_v2(master).to_csv(os.path.join(out_dir, "reference", "equipment_master_v2.csv"), index=False)

    # Degradation episodes (ground truth): vibration ramps to ~2.5x, temperature drifts up.
    episodes = [
        {"equipment_id": "EQ-001", "start": start_ts + timedelta(days=1, hours=6), "hours": 5},
        {"equipment_id": "EQ-008", "start": start_ts + timedelta(days=2, hours=14), "hours": 4},
    ]
    episodes = [e for e in episodes if e["start"] + timedelta(hours=e["hours"]) <= start_ts + timedelta(days=days)]

    records = []
    for eq in master.itertuples(index=False):
        prof = PROFILES[eq.equipment_type]
        site = SITES[eq.site_id]
        values = {s: rng.normal(mu, sd, minutes) for s, (mu, sd) in prof.items()}
        # Slow daily cycle on temperature, as with ambient conditions.
        day_cycle = np.sin(np.arange(minutes) / (24 * 60) * 2 * np.pi)
        values["temperature_c"] = values["temperature_c"] + day_cycle * prof["temperature_c"][1] * 0.8

        for ep in episodes:
            if ep["equipment_id"] != eq.equipment_id:
                continue
            i0 = int((ep["start"] - start_ts).total_seconds() // 60)
            n = ep["hours"] * 60
            ramp = np.linspace(0, 1, n)
            values["vibration_mm_s"][i0:i0 + n] *= 1 + 1.5 * ramp
            values["temperature_c"][i0:i0 + n] += ramp * prof["temperature_c"][0] * 0.12

        for m, ts in enumerate(timestamps):
            temp_c = float(values["temperature_c"][m])
            pres_bar = float(values["pressure_bar"][m])
            rec = {
                "equipment_id": eq.equipment_id,
                "site_id": eq.site_id,
                "event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "temperature": round(temp_c * 9 / 5 + 32, 2) if site["temp_unit"] == "F" else round(temp_c, 2),
                "temperature_unit": site["temp_unit"],
                "pressure": round(pres_bar / 0.0689476, 2) if site["pressure_unit"] == "psi" else round(pres_bar, 2),
                "pressure_unit": site["pressure_unit"],
                "vibration_mm_s": round(float(values["vibration_mm_s"][m]), 3),
                "rpm": round(float(values["rpm"][m]), 1),
                "flow_m3h": round(float(values["flow_m3h"][m]), 2),
            }
            records.append(rec)

    # ---- inject data issues -------------------------------------------------
    n = len(records)
    stats = {"generated_readings": n}
    idx = rng.permutation(n)
    cut = lambda frac, offset: idx[offset: offset + int(n * frac)]  # noqa: E731
    off = 0
    for i in cut(0.004, off):                       # missing pressure
        records[i]["pressure"] = None
    stats["null_pressure"] = int(n * 0.004); off += int(n * 0.004)
    for i in cut(0.002, off):                       # sensor glitch: impossible values
        records[i]["vibration_mm_s"] = -1.0 if rng.random() < 0.5 else 999.0
    stats["out_of_range"] = int(n * 0.002); off += int(n * 0.002)
    dup_idx = cut(0.003, off); off += len(dup_idx)  # re-sent duplicates
    stats["duplicates"] = len(dup_idx)
    late_idx = set(cut(0.01, off).tolist()); off += len(late_idx)
    stats["late_arrivals"] = len(late_idx)

    unknown = [dict(records[i], equipment_id="EQ-999") for i in idx[off: off + 50]]
    stats["unknown_equipment"] = len(unknown)

    # ---- write hourly landing files by ARRIVAL hour ------------------------
    files: dict[str, list[str]] = {}

    def arrival_key(rec, late: bool) -> str:
        ts = datetime.strptime(rec["event_ts"], "%Y-%m-%dT%H:%M:%SZ")
        if late:
            ts += timedelta(hours=int(rng.integers(1, 4)))     # arrives 1-3 hours late
        return ts.strftime("arrival_date=%Y-%m-%d/hour=%H")

    for i, rec in enumerate(records):
        files.setdefault(arrival_key(rec, i in late_idx), []).append(json.dumps(rec))
    for i in dup_idx:
        files.setdefault(arrival_key(records[i], False), []).append(json.dumps(records[i]))
    for rec in unknown:
        files.setdefault(arrival_key(rec, False), []).append(json.dumps(rec))

    corrupt = 0
    for key in sorted(files):
        lines = files[key]
        if rng.random() < 0.15:                                     # occasional truncated line
            lines.append('{"equipment_id": "EQ-004", "site_id": "SITE_PERMIAN", "event_ts": "2026-')
            corrupt += 1
        path = os.path.join(landing, key)
        os.makedirs(path, exist_ok=True)
        with open(os.path.join(path, "part-0000.jsonl"), "w") as f:
            f.write("\n".join(lines) + "\n")
    stats["corrupt_lines"] = corrupt
    stats["landing_files"] = len(files)

    truth = pd.DataFrame([{"equipment_id": e["equipment_id"], "start_ts": e["start"],
                           "end_ts": e["start"] + timedelta(hours=e["hours"])} for e in episodes])
    truth.to_csv(os.path.join(out_dir, "reference", "degradation_ground_truth.csv"), index=False)
    with open(os.path.join(out_dir, "reference", "generation_stats.json"), "w") as f:
        json.dump(stats, f, indent=2)
    return stats


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--out", default="data")
    ap.add_argument("--start", default="2026-12-01")
    ap.add_argument("--days", type=int, default=3)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    print(json.dumps(generate(args.out, args.start, args.days, args.seed), indent=2))


if __name__ == "__main__":
    main()
