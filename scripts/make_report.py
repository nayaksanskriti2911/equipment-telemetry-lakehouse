"""One command to reproduce the results shown in the README.

    python scripts/make_report.py

Generates sample telemetry, runs the pipeline (incremental: base load, then an SCD2 snapshot),
and writes small result tables to `results/` and charts to `docs/images/`.
"""
from __future__ import annotations

import json
import os
import shutil
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "src"))

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from telemetry_lakehouse.generator import generate  # noqa: E402
from telemetry_lakehouse.local_pipeline import Warehouse, evaluate_detection, run  # noqa: E402

DATA, WH = os.path.join(ROOT, "data"), os.path.join(ROOT, "warehouse")
RESULTS, IMAGES = os.path.join(ROOT, "results"), os.path.join(ROOT, "docs", "images")

# Chart styling (light surface): one hue for data, grey for context, red reserved for alerts.
INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
BLUE, BLUE_LIGHT, CRITICAL, CONTEXT = "#257de0", "#9dc8f7", "#dc3c3d", "#efefef"
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10, "text.color": INK, "axes.labelcolor": INK2,
    "axes.edgecolor": AXIS, "xtick.color": INK2, "ytick.color": INK2, "axes.titlesize": 12,
    "axes.titleweight": "bold", "axes.titlelocation": "left", "axes.spines.top": False,
    "axes.spines.right": False, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "figure.dpi": 150, "savefig.bbox": "tight", "figure.facecolor": "white",
})


def reset() -> None:
    for d in (DATA, WH):
        shutil.rmtree(d, ignore_errors=True)
    os.makedirs(RESULTS, exist_ok=True)
    os.makedirs(IMAGES, exist_ok=True)


def chart_vibration(silver: pd.DataFrame, events: pd.DataFrame, truth: pd.DataFrame) -> None:
    eq = "EQ-001"
    ep = truth[truth.equipment_id == eq].iloc[0]
    start, end = ep.start_ts - pd.Timedelta(hours=8), ep.end_ts + pd.Timedelta(hours=4)
    s = silver[(silver.equipment_id == eq) & silver.event_ts.between(start, end)].sort_values("event_ts")
    ev = events[events.equipment_id == eq].iloc[0]

    fig, ax = plt.subplots(figsize=(10, 4.2))
    ax.axvspan(ep.start_ts, ep.end_ts, color=CONTEXT, zorder=0, label="Injected degradation (ground truth)")
    ax.plot(s.event_ts, s.vibration_mm_s, color=BLUE_LIGHT, linewidth=0.8, zorder=2)
    roll = s.set_index("event_ts").vibration_mm_s.rolling("15min").mean()
    ax.plot(roll.index, roll.values, color=BLUE, linewidth=2, zorder=3)
    ax.axvline(ev.event_start, color=CRITICAL, linewidth=1.5, zorder=4)
    lead = int((ev.event_start - ep.start_ts).total_seconds() // 60)
    ax.annotate(f"First alert: {lead} min after drift began", xy=(ev.event_start, s.vibration_mm_s.max() * 0.97),
                xytext=(10, 0), textcoords="offset points", color=INK, fontsize=9.5, va="top")
    ax.annotate("Degradation window", xy=(ep.start_ts, 1.0), xytext=(4, 4), textcoords="offset points",
                color=INK2, fontsize=9)
    ax.set_ylim(bottom=1.0)
    ax.set_title(f"{eq} (electric submersible pump): vibration, mm/s")
    ax.set_ylabel("mm/s  (thin: 1-min readings, bold: 15-min average)")
    ax.xaxis.set_major_locator(matplotlib.dates.HourLocator(interval=2))
    ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%H:%M\n%d %b"))
    fig.savefig(os.path.join(IMAGES, "vibration_alert.png"))
    plt.close(fig)


def chart_health(health: pd.DataFrame) -> None:
    pivot = health.pivot(index="equipment_id", columns="event_date", values="health_score").sort_index()
    fig, ax = plt.subplots(figsize=(7, 5.2))
    ax.grid(False)
    cmap = matplotlib.colors.LinearSegmentedColormap.from_list("blues_rev", ["#0e3d7e", "#519ced", "#cce3fd"])
    im = ax.imshow(pivot.values, cmap=cmap, vmin=40, vmax=100, aspect="auto")
    ax.set_xticks(range(len(pivot.columns)), [pd.Timestamp(c).strftime("%d %b") for c in pivot.columns])
    ax.set_yticks(range(len(pivot.index)), pivot.index)
    for i in range(pivot.shape[0]):
        for j in range(pivot.shape[1]):
            v = pivot.values[i, j]
            ax.text(j, i, f"{v:.0f}", ha="center", va="center", fontsize=9,
                    color="white" if v < 75 else INK)
    for side in ax.spines.values():
        side.set_visible(False)
    ax.set_title("Daily equipment health score (100 = no anomalies, full data)")
    cb = fig.colorbar(im, ax=ax, fraction=0.04, pad=0.03)
    cb.outline.set_visible(False)
    cb.ax.tick_params(color=AXIS, labelcolor=INK2)
    fig.savefig(os.path.join(IMAGES, "daily_health.png"))
    plt.close(fig)


def chart_quality(report: dict) -> None:
    items = {
        "Missing pressure": report["quarantine_reasons"].get("missing_pressure_bar", 0),
        "Impossible vibration value": report["quarantine_reasons"].get("out_of_range_vibration_mm_s", 0),
        "Unknown equipment ID": report["quarantine_reasons"].get("unknown_equipment", 0),
        "Corrupt JSON line": report["corrupt_lines"],
        "Duplicate (removed)": report["duplicates_removed"],
    }
    items = dict(sorted(items.items(), key=lambda kv: kv[1]))
    fig, ax = plt.subplots(figsize=(8, 3.4))
    ax.grid(axis="y", visible=False)
    bars = ax.barh(list(items), list(items.values()), color=BLUE, height=0.55)
    for b, v in zip(bars, items.values()):
        ax.text(b.get_width() + 3, b.get_y() + b.get_height() / 2, f"{v}", va="center", fontsize=9.5, color=INK)
    ax.set_xlim(0, max(items.values()) * 1.15)
    ax.set_title(f"Data quality: issues caught in {report['records_received']:,} incoming records")
    ax.set_xlabel("rows")
    fig.savefig(os.path.join(IMAGES, "data_quality.png"))
    plt.close(fig)


def main() -> None:
    reset()
    gen_stats = generate(DATA, start="2026-12-01", days=3, seed=42)
    landing = os.path.join(DATA, "landing", "telemetry")
    ref = os.path.join(DATA, "reference")
    base = run(landing, os.path.join(ref, "equipment_master_v1.csv"), "2026-12-01", WH)
    rerun = run(landing, os.path.join(ref, "equipment_master_v1.csv"), "2026-12-01", WH)
    scd2 = run(landing, os.path.join(ref, "equipment_master_v2.csv"), "2026-12-03", WH)
    detection = evaluate_detection(WH, os.path.join(ref, "degradation_ground_truth.csv"))

    wh = Warehouse(WH)
    silver, events, health = wh.read("silver_telemetry"), wh.read("gold_anomaly_events"), \
        wh.read("gold_equipment_daily_health")
    truth = pd.read_csv(os.path.join(ref, "degradation_ground_truth.csv"), parse_dates=["start_ts", "end_ts"])

    # Small, readable result tables for the repo (the large tables stay out of git).
    events.to_csv(os.path.join(RESULTS, "gold_anomaly_events.csv"), index=False)
    health.to_csv(os.path.join(RESULTS, "gold_equipment_daily_health.csv"), index=False)
    wh.read("dim_equipment").to_csv(os.path.join(RESULTS, "dim_equipment_scd2.csv"), index=False)
    wh.read("silver_quarantine").groupby("dq_reasons").head(5) \
        .to_csv(os.path.join(RESULTS, "silver_quarantine_sample.csv"), index=False)
    hourly = wh.read("gold_equipment_hourly")
    hourly[hourly.equipment_id == "EQ-001"].to_csv(os.path.join(RESULTS, "gold_hourly_EQ-001.csv"), index=False)
    with open(os.path.join(RESULTS, "run_summary.json"), "w") as f:
        json.dump({"generation": gen_stats, "base_load": base, "rerun_without_new_data": rerun,
                   "scd2_snapshot_v2": scd2, "anomaly_detection": detection}, f, indent=2, default=str)

    chart_vibration(silver, events, truth)
    chart_health(health)
    chart_quality(base)
    print(json.dumps({"base_load": base["status"], "rerun": rerun["status"], "detection": detection}, indent=2))


if __name__ == "__main__":
    main()
