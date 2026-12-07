"""Shared configuration: data contracts, data quality rules and anomaly thresholds.

Both the local (pandas) pipeline and the Databricks (PySpark + Delta) jobs read
these values, so the business rules live in one place.
"""

# Columns every raw telemetry record must carry.
REQUIRED_FIELDS = ["equipment_id", "site_id", "event_ts"]

# Physical plausibility ranges, applied AFTER unit standardisation.
# Anything outside these is a sensor/transmission fault, not a real reading,
# so it is quarantined rather than loaded.
PLAUSIBLE_RANGES = {
    "temperature_c": (-40.0, 900.0),
    "pressure_bar": (0.0, 500.0),
    "vibration_mm_s": (0.0, 100.0),
    "rpm": (0.0, 30000.0),
    "flow_m3h": (0.0, 5000.0),
}

SENSOR_COLUMNS = list(PLAUSIBLE_RANGES.keys())

# Unit conversion (some sites report Fahrenheit and psi).
PSI_TO_BAR = 0.0689476

# Natural key of a telemetry reading: one reading per equipment per timestamp.
TELEMETRY_KEY = ["equipment_id", "event_ts"]

# Equipment dimension (SCD Type 2): attributes whose change creates a new version.
DIM_TRACKED_COLUMNS = [
    "site_id",
    "equipment_type",
    "rated_max_temp_c",
    "rated_max_vibration_mm_s",
    "status",
]

# Anomaly detection.
ROLLING_BASELINE_READINGS = 1440       # previous 24 hours of 1-minute readings: slow drift stands out
MIN_BASELINE_READINGS = 360           # need at least 6 hours of history before scoring
Z_SCORE_THRESHOLD = 4.0            # |z| above this is anomalous
MIN_STD = {                        # floor on std so a very stable signal does not explode z
    "vibration_mm_s": 0.15,
    "temperature_c": 0.5,
}
ANOMALY_SIGNALS = ["vibration_mm_s", "temperature_c"]
EVENT_GAP_MINUTES = 15             # anomalous readings closer than this belong to one event
MIN_EVENT_READINGS = 3             # ignore isolated single-reading blips

# Data quality gate: fail the run if too much data is quarantined.
MAX_QUARANTINE_RATE = 0.05
