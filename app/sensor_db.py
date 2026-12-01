
"""Database schema for synthetic vaccine-fridge sensor data.

Uses the existing replicated YugabyteDB cluster.
Schema initialization does not delete existing records.
"""

from .db import connect


SENSOR_SCHEMA = """
CREATE TABLE IF NOT EXISTS sensor_readings (
    sensor_id TEXT NOT NULL,
    facility_id TEXT NOT NULL,
    reading_ts TIMESTAMPTZ NOT NULL,
    temp_c DOUBLE PRECISION NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (sensor_id, reading_ts)
);

CREATE TABLE IF NOT EXISTS temperature_alerts (
    sensor_id TEXT NOT NULL,
    reading_ts TIMESTAMPTZ NOT NULL,
    facility_id TEXT NOT NULL,
    temp_c DOUBLE PRECISION NOT NULL,
    alert_type TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (sensor_id, reading_ts)
);
"""


def init_sensor_schema():
    """Create sensor tables if they do not already exist."""

    with connect() as db:
        with db.cursor() as cur:
            for statement in SENSOR_SCHEMA.strip().split(";"):
                if statement.strip():
                    cur.execute(statement)
