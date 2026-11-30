"""Idempotent YugabyteDB -> PostgreSQL read-model projector.

No distributed 2PC is assumed: event is immutable in YugabyteDB; PostgreSQL
transaction deduplicates the event atomically with both summary increments.
A crash after PG commit but before next YB scan is harmless.
"""
import logging, os, time
from .db import connect as source_connect, init_schema as init_source
from .read_db import connect as target_connect, init_schema as init_target
logging.basicConfig(level=logging.INFO)
log=logging.getLogger('nidh.projector')

def apply_event(event):
    event_id, record_id, district, facility, vaccine, created_at = event
    with target_connect() as pg:
        with pg.cursor() as c:
            c.execute("""INSERT INTO projected_events(event_id,source_created_at)
                       VALUES (%s,%s) ON CONFLICT DO NOTHING RETURNING event_id""",
                      (event_id, created_at))
            if c.fetchone() is None: return False
            c.execute("""INSERT INTO district_vaccine_summary(district_id,vaccine_code,vaccination_count)
                       VALUES (%s,%s,1) ON CONFLICT(district_id,vaccine_code)
                       DO UPDATE SET vaccination_count=district_vaccine_summary.vaccination_count+1, updated_at=now()""",
                      (district,vaccine))
            c.execute("""INSERT INTO facility_vaccine_summary(facility_id,district_id,vaccine_code,vaccination_count)
                       VALUES (%s,%s,%s,1) ON CONFLICT(facility_id,vaccine_code)
                       DO UPDATE SET vaccination_count=facility_vaccine_summary.vaccination_count+1,updated_at=now()""",
                      (facility,district,vaccine))
            c.execute("""INSERT INTO projector_state(singleton_id,last_success_at) VALUES (1,now())
                       ON CONFLICT(singleton_id) DO UPDATE SET last_success_at=now()""")
    return True

def poll_once():
    """Scan source events in keyset pages, replay-safe across restarts.

    Intentionally retains full source history; replace with a proper CDC/checkpoint
    mechanism for sustained production workloads, after handling commit-order races.
    """
    processed=examined=0
    cursor=None
    while True:
        with source_connect() as db:
            with db.cursor() as c:
                if cursor is None:
                    c.execute("""SELECT event_id,record_id,district_id,facility_id,vaccine_code,created_at
                                 FROM read_projection_outbox ORDER BY created_at,event_id LIMIT 300""")
                else:
                    c.execute("""SELECT event_id,record_id,district_id,facility_id,vaccine_code,created_at
                                 FROM read_projection_outbox WHERE (created_at,event_id)>(%s,%s)
                                 ORDER BY created_at,event_id LIMIT 300""", cursor)
                events=c.fetchall()
        if not events: break
        for event in events:
            if apply_event(event): processed+=1
        examined+=len(events)
        cursor=(events[-1][5],events[-1][0])
        if len(events)<300: break
    return processed,examined

def main():
    init_source();init_target()
    delay=float(os.getenv('PROJECTOR_POLL_SECONDS','2'))
    while True:
        try:
            applied,examined=poll_once()
            if applied: log.info('Projected %s of %s fetched events',applied,examined)
        except Exception: log.exception('Projection failure: source outbox remains recoverable')
        time.sleep(delay)
if __name__=='__main__': main()
