
"""NIDH FastAPI application.

Provides vaccination ingestion, sensor ingestion,
batch-status queries and district reporting.
"""

import os
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Header

from .models import Batch
from .broker import publish_batch
from .db import connect as db_connect
from .read_db import connect as read_connect
from .dashboard import router as dashboard_router
from .sensor_api import router as sensor_router


app = FastAPI(
    title="NIDH synthetic prototype",
    version="0.2.0",
)

# Register reporting dashboard and sensor endpoints.
app.include_router(dashboard_router)
app.include_router(sensor_router)


@app.get("/health")
def health():
    return {
        "status": "api-up",
        "durability": "not-tested",
    }


@app.post("/batches")
def ingest(batch: Batch):
    ids = [str(x.record_id) for x in batch.records]

    if len(set(ids)) != len(ids):
        raise HTTPException(
            400,
            "Duplicate record_id inside batch",
        )

    # Envelope structure is checked synchronously.
    # Business-level validation happens downstream.
    try:
        publish_batch(batch.model_dump(mode="json"))

    except Exception:
        raise HTTPException(
            503,
            "Durable receipt unconfirmed; retain batch and retry safely",
            headers={"Retry-After": "5"},
        )

    return {
        "batch_id": batch.batch_id,
        "acknowledged": True,
        "meaning": "replicated broker accepted batch for processing",
    }


def role(token):
    if token == os.getenv(
        "ANALYST_TOKEN",
        "synthetic-analyst-token",
    ):
        return "national_analyst"

    if token == os.getenv(
        "OFFICER_TOKEN",
        "synthetic-officer-token",
    ):
        return "district_officer"

    raise HTTPException(
        401,
        "Invalid synthetic access token",
    )


@app.get("/batches/{batch_id}/status")
def batch_status(
    batch_id: str,
    x_mock_token: str | None = Header(default=None),
):
    who = role(x_mock_token)

    try:
        with db_connect() as db:
            with db.cursor() as cur:
                cur.execute(
                    """
                    SELECT expected_count, facility_id
                    FROM batch_receipts
                    WHERE batch_id=%s
                    """,
                    (batch_id,),
                )

                receipt = cur.fetchone()

                if (
                    who == "district_officer"
                    and receipt
                    and receipt[1]
                    != os.getenv(
                        "OFFICER_FACILITY",
                        "F0001",
                    )
                ):
                    raise HTTPException(
                        403,
                        "Officer not authorised for batch facility",
                    )

                if not receipt:
                    return {
                        "batch_id": batch_id,
                        "status": "UNKNOWN",
                        "note": (
                            "Not yet visible in DB; "
                            "not proof queue rejected it"
                        ),
                    }

                cur.execute(
                    """
                    SELECT status, COUNT(*)
                    FROM ingestion_outcomes
                    WHERE batch_id=%s
                    GROUP BY status
                    """,
                    (batch_id,),
                )

                counts = dict(cur.fetchall())

                cur.execute(
                    """
                    INSERT INTO audit_reads
                    (id, role_name, requested_scope)
                    VALUES (%s, %s, %s)
                    """,
                    (uuid4(), who, batch_id),
                )

        return {
            "batch_id": batch_id,
            "expected": receipt[0],
            "facility_id": receipt[1],
            "outcomes": counts,
            "pending": max(
                0,
                receipt[0] - sum(counts.values()),
            ),
        }

    except HTTPException:
        raise

    except Exception:
        raise HTTPException(
            503,
            "Database not ready",
        )


@app.get("/districts/{district_id}/coverage")
def district_coverage(
    district_id: str,
    x_mock_token: str | None = Header(default=None),
):
    who = role(x_mock_token)

    if (
        who == "district_officer"
        and district_id
        != os.getenv("OFFICER_DISTRICT", "D001")
    ):
        raise HTTPException(
            403,
            "Officer may read only assigned district",
        )

    try:
        with read_connect() as pg:
            with pg.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        COALESCE(SUM(vaccination_count), 0),
                        MAX(updated_at)
                    FROM district_vaccine_summary
                    WHERE district_id=%s
                    """,
                    (district_id,),
                )

                count, updated_at = cur.fetchone()

        # Audit logging uses the authoritative database.
        with db_connect() as db:
            with db.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO audit_reads
                    (id, role_name, requested_scope)
                    VALUES (%s, %s, %s)
                    """,
                    (uuid4(), who, district_id),
                )

        return {
            "district_id": district_id,
            "vaccination_count": int(count),
            "read_path": "PostgreSQL B-tree CQRS projection",
            "summary_updated_at": updated_at,
        }

    except HTTPException:
        raise

    except Exception:
        raise HTTPException(
            503,
            "Read projection unavailable; authoritative ingest unaffected",
        )


from .conflict_api import router as conflict_router
app.include_router(conflict_router)
