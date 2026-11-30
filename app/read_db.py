"""PostgreSQL read projection (not authoritative clinical storage)."""
import os, time
import psycopg

def connect(attempts=8):
    dsn=os.getenv("READ_DB_DSN", "postgresql://nidh_read:synthetic_read_dev_only@postgres_read:5432/nidh_read")
    for i in range(attempts):
        try: return psycopg.connect(dsn, connect_timeout=4)
        except psycopg.OperationalError:
            if i==attempts-1: raise
            time.sleep(2)

SCHEMA = """
CREATE TABLE IF NOT EXISTS projected_events (
 event_id UUID PRIMARY KEY, source_created_at TIMESTAMPTZ NOT NULL,
 projected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS district_vaccine_summary (
 district_id TEXT NOT NULL, vaccine_code TEXT NOT NULL, vaccination_count BIGINT NOT NULL DEFAULT 0,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY(district_id,vaccine_code)
);
CREATE TABLE IF NOT EXISTS facility_vaccine_summary (
 facility_id TEXT NOT NULL, district_id TEXT NOT NULL, vaccine_code TEXT NOT NULL,
 vaccination_count BIGINT NOT NULL DEFAULT 0, updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY(facility_id,vaccine_code)
);
CREATE INDEX IF NOT EXISTS idx_facility_by_district_btree
 ON facility_vaccine_summary USING btree (district_id,facility_id);
CREATE TABLE IF NOT EXISTS projector_state (
 singleton_id SMALLINT PRIMARY KEY CHECK(singleton_id=1),
 last_success_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

def init_schema():
    with connect() as db:
        for stmt in SCHEMA.strip().split(';'):
            if stmt.strip(): db.execute(stmt)
