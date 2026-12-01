
"""FastAPI ingestion endpoint for synthetic temperature sensors.

Sensor readings are accepted through a separate RabbitMQ queue.
A successful HTTP response confirms broker acceptance,
not completion of YugabyteDB processing.
"""

from fastapi import APIRouter, HTTPException

from .sensor_models import SensorBatch
from .sensor_broker import publish_sensor_batch


router = APIRouter(tags=["Synthetic Sensors"])


@router.post("/sensors/batches")
def ingest_sensor_batch(batch: SensorBatch):
    """Accept a validated batch of synthetic sensor readings."""

    readings = batch.model_dump(mode="json")

    # Reject duplicate sensor/time pairs inside one request.
    keys = [
        (reading["sensor_id"], reading["ts"])
        for reading in readings["readings"]
    ]

    if len(keys) != len(set(keys)):
        raise HTTPException(
            status_code=400,
            detail="Duplicate sensor timestamp inside batch",
        )

    try:
        message_id = publish_sensor_batch(readings)

    except Exception:
        # If broker confirmation is ambiguous, the client
        # should retain the original payload for safe retry.
        raise HTTPException(
            status_code=503,
            detail=(
                "Sensor broker receipt unconfirmed; "
                "retain batch and retry safely"
            ),
            headers={"Retry-After": "5"},
        )

    return {
        "message_id": message_id,
        "acknowledged": True,
        "record_count": len(batch.readings),
        "meaning": (
            "replicated sensor broker accepted "
            "batch for processing"
        ),
    }
