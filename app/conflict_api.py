"""NIDH E6-B synthetic versioned correction demonstration.
Corrections are append/change metadata; original vaccination is not overwritten.
Optimistic locking rejects stale expected_version values with HTTP 409.
"""
import os
from uuid import UUID
from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel, Field
from .db import connect

router = APIRouter()
class Correction(BaseModel):
    expected_version: int = Field(ge=0)
    clinic_id: str = Field(pattern=r"^F\d{4}$")
    reason: str = Field(min_length=3, max_length=200)

@router.put("/vaccinations/{record_id}/correction")
def correct(record_id: UUID, change: Correction, x_mock_token: str | None = Header(default=None)):
    if x_mock_token != os.getenv("ANALYST_TOKEN", "synthetic-analyst-token"):
        raise HTTPException(401, "Synthetic analyst token required")
    try:
        with connect(attempts=2) as db:
            with db.cursor() as cur:
                cur.execute("""UPDATE vaccination_corrections
                    SET version=version+1, clinic_id=%s, reason=%s, edited_at=now()
                    WHERE record_id=%s AND version=%s RETURNING version""",
                    (change.clinic_id, change.reason, record_id, change.expected_version))
                row=cur.fetchone()
            if row is None:
                raise HTTPException(409, "Stale version; edit rejected")
        return {"record_id":str(record_id), "accepted":True, "version":row[0]}
    except HTTPException:
        raise
    except Exception as e:
        # Yugabyte concurrent serialization conflicts are also safe rejections.
        if getattr(e, "sqlstate", None) in ("40001","40P01"):
            raise HTTPException(409, "Concurrent transaction rejected; refresh and retry")
        raise HTTPException(503, "Correction database unavailable")
