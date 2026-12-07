import pandas as pd
import pytest

from telemetry_lakehouse import transforms as t


def raw(**overrides):
    rec = {"equipment_id": "EQ-001", "site_id": "SITE_NORTH_SEA", "event_ts": "2026-12-01T00:00:00Z",
           "temperature": 95.0, "temperature_unit": "C", "pressure": 180.0, "pressure_unit": "bar",
           "vibration_mm_s": 2.5, "rpm": 3500.0, "flow_m3h": 120.0,
           "_source_file": "f1.jsonl", "_batch_id": 1}
    rec.update(overrides)
    return rec


# ---------------------------------------------------------------- standardisation
def test_fahrenheit_and_psi_are_converted_to_celsius_and_bar():
    df = t.standardize(pd.DataFrame([raw(temperature=212.0, temperature_unit="F",
                                         pressure=1000.0, pressure_unit="psi")]))
    assert df.loc[0, "temperature_c"] == pytest.approx(100.0)
    assert df.loc[0, "pressure_bar"] == pytest.approx(68.948, abs=1e-3)
    assert "temperature" not in df and "pressure_unit" not in df


def test_timestamps_are_parsed_and_bad_ones_become_null():
    df = t.standardize(pd.DataFrame([raw(), raw(event_ts="not-a-date")]))
    assert df.loc[0, "event_ts"] == pd.Timestamp("2026-12-01 00:00:00")
    assert pd.isna(df.loc[1, "event_ts"])


# ---------------------------------------------------------------- validation
def test_validation_quarantines_with_every_reason():
    df = t.standardize(pd.DataFrame([
        raw(),                                             # valid
        raw(pressure=None),                                # missing pressure
        raw(vibration_mm_s=999.0),                         # impossible value
        raw(equipment_id="EQ-999"),                        # not in the equipment master
        raw(event_ts="garbage", vibration_mm_s=-1.0),      # two problems at once
    ]))
    valid, bad = t.validate(df, known_equipment={"EQ-001"})
    assert len(valid) == 1
    reasons = bad["dq_reasons"].tolist()
    assert reasons[0] == "missing_pressure_bar"
    assert reasons[1] == "out_of_range_vibration_mm_s"
    assert reasons[2] == "unknown_equipment"
    assert set(reasons[3].split(";")) == {"missing_event_ts", "out_of_range_vibration_mm_s"}


# ---------------------------------------------------------------- dedupe / merge
def test_dedupe_keeps_latest_ingested_version():
    df = t.standardize(pd.DataFrame([raw(vibration_mm_s=2.0, _batch_id=1),
                                     raw(vibration_mm_s=3.0, _batch_id=2)]))
    out = t.dedupe_latest(df)
    assert len(out) == 1 and out.loc[0, "vibration_mm_s"] == 3.0


def test_merge_upsert_is_idempotent():
    new = t.standardize(pd.DataFrame([raw(), raw(event_ts="2026-12-01T00:01:00Z")]))
    once = t.merge_upsert(None, new, ["equipment_id", "event_ts"])
    twice = t.merge_upsert(once, new, ["equipment_id", "event_ts"])
    pd.testing.assert_frame_equal(once, twice)


# ---------------------------------------------------------------- SCD Type 2
def master(**changes):
    rows = [{"equipment_id": "EQ-001", "site_id": "S1", "equipment_type": "ESP_PUMP",
             "rated_max_temp_c": 120, "rated_max_vibration_mm_s": 7.1, "status": "ACTIVE"},
            {"equipment_id": "EQ-002", "site_id": "S1", "equipment_type": "GAS_COMPRESSOR",
             "rated_max_temp_c": 105, "rated_max_vibration_mm_s": 9.0, "status": "ACTIVE"}]
    df = pd.DataFrame(rows)
    for eq, (col, val) in changes.items():
        df.loc[df.equipment_id == eq, col] = val
    return df


def test_scd2_closes_old_version_and_inserts_new_one():
    dim = t.apply_scd2(None, master(), "2026-12-01")
    dim = t.apply_scd2(dim, master(**{"EQ-002": ("rated_max_vibration_mm_s", 10.0)}), "2026-12-03")

    eq2 = dim[dim.equipment_id == "EQ-002"].sort_values("valid_from")
    assert len(eq2) == 2
    old, new = eq2.iloc[0], eq2.iloc[1]
    assert not old.is_current and old.valid_to == pd.Timestamp("2026-12-02")
    assert new.is_current and new.rated_max_vibration_mm_s == 10.0 and new.valid_from == pd.Timestamp("2026-12-03")
    assert len(dim[dim.equipment_id == "EQ-001"]) == 1           # unchanged equipment: no new version
    assert dim.equipment_sk.is_unique


def test_scd2_reapplying_same_snapshot_changes_nothing():
    dim = t.apply_scd2(None, master(), "2026-12-01")
    again = t.apply_scd2(dim, master(), "2026-12-05")
    pd.testing.assert_frame_equal(dim, again)


def test_scd2_existing_surrogate_keys_never_change():
    dim = t.apply_scd2(None, master(), "2026-12-01")
    before = dict(zip(dim.equipment_id, dim.equipment_sk))
    dim2 = t.apply_scd2(dim, master(**{"EQ-001": ("site_id", "S2")}), "2026-12-03")
    closed = dim2[~dim2.is_current]
    assert closed.set_index("equipment_id").equipment_sk.to_dict() == {"EQ-001": before["EQ-001"]}


def test_point_in_time_join_uses_the_version_valid_on_that_day():
    dim = t.apply_scd2(None, master(), "2026-12-01")
    dim = t.apply_scd2(dim, master(**{"EQ-002": ("rated_max_vibration_mm_s", 10.0)}), "2026-12-03")
    readings = pd.DataFrame({"equipment_id": ["EQ-002", "EQ-002"],
                             "event_ts": pd.to_datetime(["2026-12-02 10:00", "2026-12-03 10:00"])})
    out = t.point_in_time_dim(readings, dim).sort_values("event_ts")
    assert out.rated_max_vibration_mm_s.tolist() == [9.0, 10.0]


# ---------------------------------------------------------------- gold
def test_hourly_metrics_aggregate_per_equipment_hour():
    df = t.standardize(pd.DataFrame([raw(event_ts="2026-12-01T00:00:00Z", vibration_mm_s=2.0),
                                     raw(event_ts="2026-12-01T00:30:00Z", vibration_mm_s=4.0),
                                     raw(event_ts="2026-12-01T01:00:00Z", vibration_mm_s=3.0)]))
    out = t.hourly_metrics(df)
    first = out[out.hour_ts == pd.Timestamp("2026-12-01 00:00")].iloc[0]
    assert first.readings == 2 and first.avg_vibration_mm_s == 3.0 and first.max_vibration_mm_s == 4.0
    assert len(out) == 2


def test_events_merge_nearby_anomalies_and_drop_blips():
    ts = pd.to_datetime(["2026-12-01 10:00", "2026-12-01 10:01", "2026-12-01 10:04",   # one event (3 readings)
                         "2026-12-01 12:00"])                                         # isolated blip
    scored = pd.DataFrame({"equipment_id": "EQ-001", "event_ts": ts, "is_anomaly": True, "limit_breach": False,
                           "vibration_mm_s": [5.0, 6.0, 7.0, 9.0], "temperature_c": 100.0})
    ev = t.build_events(scored)
    assert len(ev) == 1
    assert ev.loc[0, "event_start"] == ts[0] and ev.loc[0, "event_end"] == ts[2]
    assert ev.loc[0, "peak_vibration_mm_s"] == 7.0
