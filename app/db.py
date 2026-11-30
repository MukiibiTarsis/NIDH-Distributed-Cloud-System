import os
import time
import psycopg

DSN = lambda: os.getenv("DB_DSN", "postgresql://yugabyte@yb1:5433/yugabyte")

def connect(attempts=10):
    for i in range(attempts):
        try:
            return psycopg.connect(DSN(), connect_timeout=5, autocommit=False)
        except psycopg.OperationalError:
            if i == attempts - 1:
                raise
            time.sleep(2)

SCHEMA = """
CREATE TABLE IF NOT EXISTS batch_receipts (
 batch_id TEXT PRIMARY KEY, received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 expected_count INT NOT NULL, facility_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ingestion_outcomes (
 record_id UUID PRIMARY KEY, batch_id TEXT NOT NULL, child_id TEXT NOT NULL,
 vaccine_code TEXT NOT NULL, dose_no INT NOT NULL, status TEXT NOT NULL,
 reason_code TEXT, processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS vaccinations (
 record_id UUID PRIMARY KEY, child_id TEXT NOT NULL, vaccine_code TEXT NOT NULL,
 dose_no INT NOT NULL, district_id TEXT NOT NULL, facility_id TEXT NOT NULL,
 administered_at TIMESTAMPTZ NOT NULL,
 CONSTRAINT unique_logical_dose UNIQUE(child_id, vaccine_code, dose_no)
);
CREATE TABLE IF NOT EXISTS read_projection_outbox (
 event_id UUID PRIMARY KEY, record_id UUID NOT NULL,
 district_id TEXT NOT NULL, facility_id TEXT NOT NULL,
 vaccine_code TEXT NOT NULL, event_type TEXT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS audit_reads (
 id UUID PRIMARY KEY, role_name TEXT NOT NULL, requested_scope TEXT NOT NULL,
 read_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

def init_schema():
    with connect() as db:
        with db.cursor() as cur:
            for stmt in SCHEMA.strip().split(";"):
                if stmt.strip():
                    cur.execute(stmt)
