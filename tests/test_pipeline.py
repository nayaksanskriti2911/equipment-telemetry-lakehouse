"""End-to-end tests of the local pipeline on generated data."""
import json
import os

import pandas as pd
import pytest

from telemetry_lakehouse.generator import generate
from telemetry_lakehouse.local_pipeline import DataQualityError, Warehouse, evaluate_detection, run

GOLD_AND_SILVER = ["silver_telemetry", "silver_quarantine", "gold_equipment_hourly",
                   "gold_anomaly_events", "gold_equipment_daily_health"]


@pytest.fixture(scope="module")
def data_dir(tmp_path_factory):
    d = tmp_path_factory.mktemp("data")
    generate(str(d), start="2026-12-01", days=3, seed=42)
    return d


def run_all(data_dir, wh, **kw):
    return run(str(data_dir / "landing" / "telemetry"), str(data_dir / "reference" / "equipment_master_v1.csv"),
               "2026-12-01", str(wh), **kw)


def tables(wh):
    w = Warehouse(str(wh))
    return {name: w.read(name) for name in GOLD_AND_SILVER}


def test_every_injected_issue_is_caught(data_dir, tmp_path):
    report = run_all(data_dir, tmp_path / "wh")
    stats = json.loads((data_dir / "reference" / "generation_stats.json").read_text())
    assert report["status"] == "SUCCESS"
    assert report["quarantine_reasons"]["missing_pressure_bar"] == stats["null_pressure"]
    assert report["quarantine_reasons"]["out_of_range_vibration_mm_s"] == stats["out_of_range"]
    assert report["quarantine_reasons"]["unknown_equipment"] == stats["unknown_equipment"]
    assert report["duplicates_removed"] == stats["duplicates"]
    assert report["corrupt_lines"] == stats["corrupt_lines"]
    expected_valid = stats["generated_readings"] - stats["null_pressure"] - stats["out_of_range"]
    assert report["silver_total_rows"] == expected_valid


def test_silver_has_one_row_per_key(data_dir, tmp_path):
    run_all(data_dir, tmp_path / "wh")
    silver = Warehouse(str(tmp_path / "wh")).read("silver_telemetry")
    assert not silver.duplicated(["equipment_id", "event_ts"]).any()


def test_rerun_without_new_files_is_a_no_op(data_dir, tmp_path):
    wh = tmp_path / "wh"
    run_all(data_dir, wh)
    before = tables(wh)
    report = run_all(data_dir, wh)
    assert report["status"] == "NO_NEW_DATA"
    for name, df in tables(wh).items():
        pd.testing.assert_frame_equal(before[name], df, check_dtype=False)


def test_incremental_batches_equal_one_full_load(data_dir, tmp_path):
    """Processing files in small batches (late data arriving later) must give exactly the full-load result."""
    full, inc = tmp_path / "full", tmp_path / "inc"
    run_all(data_dir, full)
    while run_all(data_dir, inc, max_files=10)["status"] != "NO_NEW_DATA":
        pass
    a, b = tables(full), tables(inc)
    for name in GOLD_AND_SILVER:
        sort = [c for c in ["equipment_id", "event_ts", "hour_ts", "event_start", "event_date", "dq_reasons"]
                if c in a[name]]
        cols = [c for c in a[name].columns if c not in ("_batch_id",)]
        pd.testing.assert_frame_equal(a[name][cols].sort_values(sort).reset_index(drop=True),
                                      b[name][cols].sort_values(sort).reset_index(drop=True),
                                      check_dtype=False, obj=name)


def test_degradation_episodes_are_detected_without_false_alarms(data_dir, tmp_path):
    wh = tmp_path / "wh"
    run_all(data_dir, wh)
    result = evaluate_detection(str(wh), str(data_dir / "reference" / "degradation_ground_truth.csv"))
    assert result["episodes_detected"] == result["episodes"] == 2
    assert result["events_outside_episodes"] == 0
    assert all(m <= 120 for m in result["minutes_from_episode_start_to_first_alert"])


def test_dq_gate_blocks_a_dirty_batch_and_writes_nothing(tmp_path, monkeypatch):
    data = tmp_path / "dirty"
    generate(str(data), start="2026-12-01", days=1, seed=7)
    from telemetry_lakehouse import config
    monkeypatch.setattr(config, "MAX_QUARANTINE_RATE", 0.001)        # stricter than the data allows
    wh = tmp_path / "wh"
    with pytest.raises(DataQualityError):
        run(str(data / "landing" / "telemetry"), str(data / "reference" / "equipment_master_v1.csv"),
            "2026-12-01", str(wh))
    assert not os.path.exists(wh / "silver_telemetry.csv")              # nothing published
    assert Warehouse(str(wh)).state()["processed_files"] == []           # files will be retried
