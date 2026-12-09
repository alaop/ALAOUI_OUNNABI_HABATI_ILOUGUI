
import math


# Fields required in every air quality record
REQUIRED_FIELDS = [
    "pm2_5",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity"
]


def validate_and_clean(data):
    """
    Validate an air quality record and clean its measurements.
    Returns (cleaned_data, errors).
    """

    if not isinstance(data, dict):
        return None, ["Invalid record format"]

    if not data.get("sensor_id"):
        return None, ["Missing sensor_id"]

    if not data.get("timestamp"):
        return None, ["Missing timestamp"]

    measurements = data.get("measurements")

    if not isinstance(measurements, dict):
        return None, ["Missing or invalid measurements"]

    cleaned_measurements = {}

    for field in REQUIRED_FIELDS:
        value = measurements.get(field)

        if isinstance(value, bool) or value is None:
            return None, [f"Invalid value: {field}"]

        try:
            value = float(value)
        except (ValueError, TypeError):
            return None, [f"Non-numeric value: {field}"]

        if not math.isfinite(value) or value < 0:
            return None, [f"Invalid measurement: {field}"]

        cleaned_measurements[field] = value

    cleaned_data = data.copy()
    cleaned_data["measurements"] = cleaned_measurements

    return cleaned_data, []


def detect_anomalies(data):
    """
    Detect anomalies in a validated air quality record.
    """

    reasons = []

    pm2_5 = data["measurements"]["pm2_5"]

    if pm2_5 > 100:
        reasons.append("High PM2.5 concentration")

    return reasons


def process_record(data):
    """
    Complete ETL transformation for one record.
    """

    cleaned_data, errors = validate_and_clean(data)

    if errors:
        return None, errors

    reasons = detect_anomalies(cleaned_data)

    cleaned_data["is_anomaly"] = bool(reasons)
    cleaned_data["anomaly_reasons"] = reasons

    return cleaned_data, []
