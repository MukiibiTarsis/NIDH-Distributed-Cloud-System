
"""Validation models for synthetic vaccine-fridge sensor data."""

from datetime import datetime

from pydantic import BaseModel, Field


class SensorReading(BaseModel):
    sensor_id: str = Field(
        pattern=r"^SYN-SENSOR-\d{4}$"
    )
    facility_id: str = Field(
        pattern=r"^F\d{4}$"
    )
    ts: datetime
    temp_c: float = Field(
        ge=-50,
        le=100
    )


class SensorBatch(BaseModel):
    readings: list[SensorReading] = Field(
        min_length=1,
        max_length=500
    )
