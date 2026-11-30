from datetime import datetime
from uuid import UUID
from pydantic import BaseModel, Field

VACCINES = {"BCG", "OPV", "PENTA", "PCV", "ROTA", "IPV", "MCV"}

class Record(BaseModel):
    record_id: UUID
    child_id: str = Field(pattern=r"^SYN-\d{10}$")
    facility_id: str = Field(pattern=r"^F\d{4}$")
    district_id: str = Field(pattern=r"^D\d{3}$")
    vaccine_code: str
    dose_no: int
    batch_no: str = Field(pattern=r"^SYN-")
    device_id: str = Field(pattern=r"^SYN-")
    administered_at: datetime
    device_ts: datetime
    payload: str = ""

class Batch(BaseModel):
    batch_id: str = Field(pattern=r"^SYN-BATCH-[A-Za-z0-9-]+$")
    records: list[Record] = Field(min_length=1, max_length=500)
