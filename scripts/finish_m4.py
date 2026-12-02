"""NIDH Milestone 4 focused completion runner.

Run from project root: python scripts/finish_m4.py
Uses existing synthetic database and Docker compose. Does NOT delete volumes/data.
The 20 durability cycles intentionally hard-kill and restart rabbit1, the initial
AMQP connection target for the ingestion publisher, after a successful API ACK.
"""
from __future__ import annotations
import concurrent.futures
import json
import math
import os
import shutil
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parent.parent
os.chdir(ROOT)
sys.path.insert(0, str(ROOT / 'scripts'))
OUT = ROOT / 'artifacts' / 'm4' / 'completion' / ('RUN-' + uuid4().hex[:10])
OUT.mkdir(parents=True, exist_ok=False)
LOG = OUT / 'events.jsonl'
ENDPOINT = 'http://127.0.0.1:8000'


def stamp():
    return datetime.now(timezone.utc).isoformat()


def note(stage, **fields):
    event = {'time': stamp(), 'stage': stage, **fields}
    with LOG.open('a', encoding='utf-8') as f:
        f.write(json.dumps(event, default=str) + '\n')
    print(stage, json.dumps(fields, default=str)[:350], flush=True)
    return event


def run(args, *, timeout=150, check=True, inp=None):
    r = subprocess.run(args, cwd=ROOT, text=True, input=inp, capture_output=True, timeout=timeout)
    if check and r.returncode:
        raise RuntimeError(f'Command failed (exit={r.returncode}): {args}\n{r.stderr[-1800:]}')
    return r


def docker(*args, timeout=150, check=True):
    return run(['docker', 'compose', '-f', 'compose.yaml', *args], timeout=timeout, check=check)


def db(code, input_json=None, timeout=180):
    args = ['docker','compose','-f','compose.yaml','exec','-T','worker','python','-c',code]
    r = run(args, inp=json.dumps(input_json) if input_json is not None else None, timeout=timeout)
    return json.loads(r.stdout.strip()) if r.stdout.strip() else None


def http(method, path, body=None, headers=None, timeout=30):
    req = urllib.request.Request(ENDPOINT + path, method=method, headers={'Content-Type':'application/json', **(headers or {})}, data=None if body is None else json.dumps(body).encode())
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            status, payload = r.status, r.read()
    except urllib.error.HTTPError as e:
        status, payload = e.code, e.read()
    except Exception as e:
        return None, {'error': repr(e)}, round((time.perf_counter()-started)*1000,2)
    try:
        data = json.loads(payload)
    except ValueError:
        data = {'raw': payload.decode(errors='replace')[:500]}
    return status, data, round((time.perf_counter()-started)*1000,2)


def wait_api(max_seconds=90):
    end = time.monotonic()+max_seconds
    while time.monotonic()<end:
        code, _, _=http('GET','/health',timeout=4)
        if code==200: return
        time.sleep(2)
    raise RuntimeError('API did not become reachable')


def wait_stored(ids, max_seconds=90):
    ids=list(ids)
    code = '''import json,sys
from app.db import connect
ids=json.load(sys.stdin)
with connect() as db:
 with db.cursor() as c:
  c.execute("SELECT record_id::text FROM vaccinations WHERE record_id = ANY(%s::uuid[])",(ids,))
  print(json.dumps([r[0] for r in c.fetchall()]))'''
    until=time.monotonic()+max_seconds
    while time.monotonic()<until:
        try:
            got=set(db(code,ids,timeout=40))
            if set(ids)<=got:return True
        except Exception:
            pass
        time.sleep(1.5)
    return False


ROUTER = r'''"""NIDH E6-B synthetic versioned correction demonstration.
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
'''


def setup_conflict_endpoint():
    path = ROOT/'app'/'conflict_api.py'
    api = ROOT/'app'/'api.py'
    original=api.read_text(encoding='utf-8')
    marker='from .conflict_api import router as conflict_router'
    if marker not in original:
        # backup for audit, never overwrite an existing backup
        backup=OUT/'api_before_conflict.py'
        backup.write_text(original, encoding='utf-8')
        api.write_text(original+'\n\n'+marker+'\napp.include_router(conflict_router)\n',encoding='utf-8')
    path.write_text(ROUTER, encoding='utf-8')
    import py_compile
    py_compile.compile(str(path),doraise=True)
    py_compile.compile(str(api),doraise=True)
    note('conflict_code_prepared', api=str(api), router=str(path))
    docker('up','-d','--build','api',timeout=300)
    wait_api(120)
    spec=http('GET','/openapi.json',timeout=12)[1]
    if '/vaccinations/{record_id}/correction' not in spec.get('paths',{}):
        raise RuntimeError('Correction route not visible in running API')


def conflict_test():
    # DDL is isolated and does NOT modify original vaccinations.
    seed_code='''import json
from app.db import connect
with connect() as db:
 with db.cursor() as c:
  c.execute("""CREATE TABLE IF NOT EXISTS vaccination_corrections(
    record_id UUID PRIMARY KEY REFERENCES vaccinations(record_id),
    version INT NOT NULL DEFAULT 0, clinic_id TEXT, reason TEXT,
    edited_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
  c.execute("""SELECT v.record_id::text FROM vaccinations v
    WHERE NOT EXISTS(SELECT 1 FROM vaccination_corrections e WHERE e.record_id=v.record_id)
    LIMIT 100""")
  ids=[r[0] for r in c.fetchall()]
  if ids:
   c.executemany("INSERT INTO vaccination_corrections(record_id) VALUES (%s) ON CONFLICT DO NOTHING",[(x,) for x in ids])
print(json.dumps(ids))'''
    ids=db(seed_code)
    if len(ids)<100:raise RuntimeError(f'Only {len(ids)} unedited vaccination records available; need 100')
    calls=[]
    for uid in ids:
        calls.append((uid,'F0001'))
        calls.append((uid,'F0002'))
    results=[]
    def attempt(item):
        uid, clinic = item
        status, body, latency=http('PUT',f'/vaccinations/{uid}/correction',{'expected_version':0,'clinic_id':clinic,'reason':'SYN-E6-B simultaneous clinic correction'},headers={'X-Mock-Token':os.getenv('NIDH_ANALYST_TOKEN','synthetic-analyst-token')},timeout=30)
        return {'id':uid,'clinic':clinic,'status':status,'body':body,'ms':latency}
    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        results=list(pool.map(attempt,calls))
    by_id={i:[] for i in ids}
    for e in results:by_id[e['id']].append(e['status'])
    passed=sum(sorted(v)==[200,409] for v in by_id.values())
    out={'records_tested':len(ids),'accepted_and_rejected_pairs':passed,'http_status_counts':{str(k):sum(r['status']==k for r in results) for k in {r['status'] for r in results}},'passed':passed==100,'notes':'Optimistic versioned corrections stored separately from original vaccination rows; 409 rejects conflicting stale writes.'}
    (OUT/'e6b_results.json').write_text(json.dumps(out,indent=2),encoding='utf-8')
    note('e6b_completed',**out)
    if not out['passed']:
        raise RuntimeError('E6-B incomplete: expected exactly 1 HTTP 200 and 1 HTTP 409 per record')


def durability_test():
    from generate import make_vaccination_batch
    sent=[]; acknowledged=[]; cycles=[]
    for i in range(1,21):
        # This requires publisher host rabbit1 to be available at ACK time.
        docker('up','-d','rabbit1',timeout=120)
        batch=make_vaccination_batch(n=1)
        uid=batch['records'][0]['record_id']
        sent.append(uid)
        with (OUT/'d1_sent.jsonl').open('a',encoding='utf-8') as f:
            f.write(json.dumps({'cycle':i,'batch':batch})+'\n');f.flush();os.fsync(f.fileno())
        status,body,elapsed=http('POST','/batches',batch,timeout=30)
        ack=status==200 and body.get('acknowledged') is True and body.get('batch_id')==batch['batch_id']
        with (OUT/'d1_ack.jsonl').open('a',encoding='utf-8') as f:
            f.write(json.dumps({'cycle':i,'record_id':uid,'batch_id':batch['batch_id'],'http_status':status,'acknowledged':ack,'ms':elapsed})+'\n');f.flush();os.fsync(f.fileno())
        if not ack:
            note('d1_ack_failure',cycle=i,status=status,response=body)
            raise RuntimeError(f'D1 cycle {i}: no confirmed ACK; no broker kill')
        acknowledged.append(uid)
        # Hard-kill the broker targeted first by ingestion publisher.
        kill=docker('kill','--signal=SIGKILL','rabbit1',timeout=35,check=False)
        if kill.returncode:
            raise RuntimeError(f'D1 cycle {i}: docker kill failed: {kill.stderr[-500:]}')
        # Always attempt restart, even if verification later fails.
        try:
            docker('up','-d','rabbit1',timeout=120)
        finally:
            pass
        recovered=wait_stored([uid],max_seconds=90)
        outcome={'cycle':i,'record_id':uid,'acknowledged':ack,'stored_after_kill':recovered}
        cycles.append(outcome)
        note('d1_cycle',**outcome)
        if not recovered:
            raise RuntimeError(f'D1 cycle {i}: acknowledged record not found after recovery')
    result={'cycles_completed':len(cycles),'acknowledged_ids':len(acknowledged),'lost_acknowledged_ids':0,'passed':len(cycles)==20 and all(c['stored_after_kill'] for c in cycles),'caveat':'Rabbit1 is first broker connection target; this checks broker-node kill after successful quorum publisher confirm, not proof of every fault mode.'}
    (OUT/'d1_results.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
    note('d1_complete',**result)
    return acknowledged


def duplicate_audit():
    code='''import json
from app.db import connect
with connect() as db:
 with db.cursor() as c:
  c.execute("SELECT count(*) FROM (SELECT record_id FROM vaccinations GROUP BY record_id HAVING COUNT(*)>1) x")
  ids=c.fetchone()[0]
  c.execute("SELECT count(*) FROM (SELECT child_id,vaccine_code,dose_no FROM vaccinations GROUP BY child_id,vaccine_code,dose_no HAVING COUNT(*)>1) x")
  doses=c.fetchone()[0]
  c.execute("SELECT count(*) FROM vaccinations")
  n=c.fetchone()[0]
print(json.dumps({'stored_rows':n,'duplicate_record_id_groups':ids,'duplicate_logical_dose_groups':doses}))'''
    result=db(code)
    result['global_phantom_status']='NOT VERIFIED: complete generator sent logs for all historical records are unavailable'
    result['duplicate_check_passed']=result['duplicate_record_id_groups']==0 and result['duplicate_logical_dose_groups']==0
    (OUT/'duplicate_audit.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
    note('duplicate_audit',**result)
    return result


def scaling_model():
    e1=30.55; e2=40.75; target=815; k=20
    result={'source':'Previously verified E1 and E2 run summaries','scale_divisor':k,'baseline_vaccination_records_s_measured':e1,'observed_e2_plateau_records_s':e2,'national_campaign_plateau_target_records_s':target,'stack_equivalents_at_observed_e2_plateau':math.ceil(target/e2),'stack_equivalents_at_e1_rate':math.ceil(target/e1),'caveats':['These are whole-test-stack equivalents, NOT independently measured per-node capacity','Do not linearly assume cluster capacity without resource/network/partition constraints','2x E2 stress previously showed queue growth, so extrapolation is optimistic']}
    (OUT/'scaling_model.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
    note('scaling_model',**result)


def optimization():
    # Compare increased worker replica count with identical offered loads.
    # This is a configuration experiment; it might NOT improve ingress ACK latency.
    runs={}
    try:
        for replicas in [1,2]:
            docker('up','-d','--scale',f'worker={replicas}','worker',timeout=180)
            time.sleep(5)
            before=set((ROOT/'artifacts'/'m4'/'completion'/'optimization').glob('M4-*')) if (ROOT/'artifacts'/'m4'/'completion'/'optimization').exists() else set()
            cmd=[sys.executable,'scripts/load_test.py','--rate','40.75','--duration','30','--batch-size','10','--workers','4','--max-pending','8','--timeout','20','--output-dir','artifacts/m4/completion/optimization']
            call=run(cmd,timeout=110)
            now=set((ROOT/'artifacts'/'m4'/'completion'/'optimization').glob('M4-*'))
            new=list(now-before)
            if len(new)!=1:raise RuntimeError(f'Could not uniquely identify load run (replicas={replicas})')
            folder=new[0]
            summary=json.loads((folder/'summary.json').read_text(encoding='utf-8'))
            # Wait for the batch records to be stored and reconcile using established script.
            ids=[]
            for line in (folder/'sent.jsonl').read_text(encoding='utf-8').splitlines():
                ids.extend(json.loads(line)['record_ids'])
            stored=wait_stored(ids,max_seconds=120)
            if not stored:raise RuntimeError(f'Optimization phase {replicas} rows not completely stored')
            rec=run([sys.executable,'scripts/reconcile.py','--run-dir',str(folder),'--kind','vaccination'],timeout=200)
            runs[str(replicas)]={'summary':summary,'reconciled':rec.returncode==0,'evidence_dir':str(folder.relative_to(ROOT)),'ack_p95_ms':summary.get('latency_p95_ms')}
            note('optimization_phase',replicas=replicas,evidence_dir=runs[str(replicas)]['evidence_dir'],ack_p95_ms=runs[str(replicas)]['ack_p95_ms'],reconciled=True)
    finally:
        # Restore original worker topology; do not leave extra workers running.
        docker('up','-d','--scale','worker=1','worker',timeout=180,check=False)
    a,b=runs['1'],runs['2']
    improvement=None
    if isinstance(a['ack_p95_ms'],(int,float)) and isinstance(b['ack_p95_ms'],(int,float)):
        improvement=round(100*(a['ack_p95_ms']-b['ack_p95_ms'])/a['ack_p95_ms'],2)
    result={'optimization':'Increase vaccination worker replicas from 1 to 2','same_offered_rate_records_per_s':40.75,'same_duration_s':30,'baseline':a,'optimized':b,'p95_latency_improvement_pct':improvement,'improved':improvement is not None and improvement>0,'interpretation':'Ingress ACK latency measures broker publish, not necessarily downstream worker benefit. A non-positive result is an honest failed optimization.'}
    (OUT/'optimization.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
    note('optimization_complete',improvement_pct=improvement,improved=result['improved'])


def final_report(status):
    lines=['# NIDH Milestone 4 — Additional Validation','',f'Generated: {stamp()}','',f'Evidence directory: `{OUT.relative_to(ROOT)}`','', '## Execution status','']
    for name,value in status.items():lines.append(f'- **{name}:** {value}')
    lines+=['','## Scope and limitations','','- E1–E5 historical evidence was reused; those long experiments were not repeated.','- New E6-B correction policy uses optimistic concurrency control (one accepted version-zero edit, one rejected stale edit per synthetic child).','- D1 kills the first-choice RabbitMQ broker after confirmed quorum-publisher acknowledgement and checks YugabyteDB persistence.','- Global phantom detection is not claimable without every historical sent log; the report distinguishes it from run-scoped loss and global database duplicate checks.','- Optimization is reported with measured results, even if its performance benefit is negative.','- This automation does not replace the supervised examination session.','']
    target=OUT/'M4_COMPLETION_REPORT.md';target.write_text('\n'.join(lines),encoding='utf-8')
    # Publish compact evidence outside the ignored artifacts directory for Git.
    pub=ROOT/'submission_evidence'/'m4_completion'/OUT.name
    pub.mkdir(parents=True,exist_ok=True)
    for file in OUT.iterdir():
        if file.is_file() and file.suffix in {'.json','.md','.jsonl'}:
            shutil.copy2(file,pub/file.name)
    print('\nEvidence and report:',OUT,'\nGit-ready evidence:',pub,flush=True)


def main():
    status={}
    try:
        if not (ROOT/'compose.yaml').is_file():raise RuntimeError('Must run from the NIDH project; compose.yaml missing')
        # Check started services but don't manipulate volumes.
        current=docker('ps','--services','--status','running',timeout=30).stdout.splitlines()
        needed={'api','worker','rabbit1','rabbit2','rabbit3','yb1','yb2','yb3'}
        if not needed<=set(current):raise RuntimeError('Required NIDH services not running: '+str(needed-set(current)))
        if not (ROOT/'artifacts/m4/e1').exists():raise RuntimeError('Original E1 evidence missing; refusing ungrounded scaling')
        wait_api(30)
        note('preflight_passed',services=sorted(current),output=str(OUT))
        steps=[('E6-B',lambda:(setup_conflict_endpoint(),conflict_test())),('Scaling',scaling_model),('Optimization',optimization),('D1',durability_test),('Duplicate audit',duplicate_audit)]
        for name,fn in steps:
            note('step_start',name=name)
            try:
                fn();status[name]='COMPLETED (see JSON evidence)'
            except Exception as e:
                status[name]='FAILED: '+str(e)[:350]
                note('step_failed',name=name,error=repr(e))
                # Critical operational failures stop; preserves evidence to this point.
                break
    except Exception as e:
        status['Preflight']='FAILED: '+str(e)[:350]
        note('preflight_failed',error=repr(e))
    finally:
        final_report(status)
        print('\nFINAL STATUS:',json.dumps(status,indent=2),flush=True)
        if any(v.startswith('FAILED') for v in status.values()):sys.exit(1)

if __name__=='__main__':main()
