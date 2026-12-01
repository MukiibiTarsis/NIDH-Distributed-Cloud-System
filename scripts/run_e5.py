"""NIDH Milestone 4 E5: controlled sequential rolling restarts under E1 ingestion.

Run from project root: python scripts/run_e5.py
Prerequisites: healthy three-node RabbitMQ and YugabyteDB clusters; empty four
ingestion queues; healthy /health endpoint; workers attached to all queues.

This tests a *selected-service* rolling restart, not full cluster or API rollout.
The API, rabbit1 and yb1 are intentionally not restarted. It does NOT assert
zero data loss without subsequent queue drainage and record-level reconciliation.
"""

import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parent.parent
E1 = ROOT / 'scripts' / 'run_e1.py'
OUTPUT = ROOT / 'artifacts' / 'm4' / 'e5'
DURATION = 600
RESTART_PLAN = [(90, 'rabbit2'), (165, 'rabbit3'), (240, 'yb2'),
                (315, 'yb3'), (390, 'worker'), (465, 'sensor_worker')]
EXPECTED_QUEUES = {'vaccination.q0', 'vaccination.q1',
                   'vaccination.q2', 'sensor.readings.q'}
RABBIT_NODES = {'rabbit@rabbit1', 'rabbit@rabbit2', 'rabbit@rabbit3'}
DB_NODES = {'yb1', 'yb2', 'yb3'}


def utc():
    return datetime.now(timezone.utc).isoformat()


def shell(args, timeout=45):
    t0 = time.monotonic()
    try:
        proc = subprocess.run(args, cwd=ROOT, capture_output=True, text=True,
                              timeout=timeout)
        return {'command': args, 'returncode': proc.returncode,
                'stdout': proc.stdout.strip(), 'stderr': proc.stderr.strip(),
                'seconds': round(time.monotonic()-t0, 3)}
    except subprocess.TimeoutExpired as exc:
        return {'command': args, 'returncode': None, 'stdout': '',
                'stderr': f'timeout after {timeout}s: {exc}',
                'seconds': round(time.monotonic()-t0, 3)}
    except Exception as exc:
        return {'command': args, 'returncode': None, 'stdout': '',
                'stderr': repr(exc), 'seconds': round(time.monotonic()-t0, 3)}


def ensure(result, context):
    if result['returncode'] != 0:
        raise RuntimeError(f'{context}: {result["stderr"] or result["stdout"]}')
    return result['stdout']


def api_sample():
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=4) as resp:
            body = resp.read(1024).decode('utf-8', errors='replace')
            status = resp.status
        return {'available': status == 200, 'http_status': status,
                'body': body, 'latency_ms': round((time.monotonic()-t0)*1000, 2)}
    except Exception as exc:
        return {'available': False, 'http_status': None,
                'error': repr(exc), 'latency_ms': round((time.monotonic()-t0)*1000, 2)}


def queue_sample():
    stdout = ensure(shell(['docker','compose','exec','-T','rabbit1',
        'rabbitmqctl','list_queues','-p','/','name','messages_ready',
        'messages_unacknowledged','consumers'], timeout=90), 'queue sample')
    values = {}
    for line in stdout.splitlines():
        fields = line.split()
        if len(fields) == 4 and fields[0] in EXPECTED_QUEUES:
            try:
                values[fields[0]] = {'ready': int(fields[1]),
                                     'unacked': int(fields[2]),
                                     'consumers': int(fields[3])}
            except ValueError:
                continue
    if set(values) != EXPECTED_QUEUES:
        raise RuntimeError('Incomplete queue snapshot: ' + repr(values))
    return {'queues': values,
            'ready': sum(v['ready'] for v in values.values()),
            'unacked': sum(v['unacked'] for v in values.values())}


def rabbit_ready():
    result = shell(['docker','compose','exec','-T','rabbit1',
        'rabbitmq-diagnostics','cluster_status'], timeout=55)
    ensure(result, 'RabbitMQ cluster status')
    output = result['stdout']
    running = output.split('Running Nodes', 1)[-1].split('Versions', 1)[0]
    found = set(re.findall(r'rabbit@rabbit[123]', running))
    if found != RABBIT_NODES:
        raise RuntimeError('RabbitMQ nodes not all running: ' + repr(found))
    for heading in ('Alarms', 'Network Partitions'):
        body = output.split('\n'+heading+'\n',1)[-1].split('\n\n',1)[0]
        if body.strip() != '(none)':
            raise RuntimeError(f'RabbitMQ {heading}: {body!r}')
    return {'running_nodes': sorted(found), 'alarms': 'none', 'partitions': 'none'}


def yugabyte_ready():
    prefix = ['docker','compose','exec','-T','yb1','/home/yugabyte/bin/yb-admin',
              '--master_addresses','yb1:7100,yb2:7100,yb3:7100']
    masters = ensure(shell(prefix+['list_all_masters'],timeout=55), 'YB masters')
    tablets = ensure(shell(prefix+['list_all_tablet_servers'],timeout=55), 'YB tservers')
    for node in DB_NODES:
        if not re.search(r'\b'+node+r':7100\s+ALIVE\b', masters):
            raise RuntimeError('YB master not ALIVE: '+node)
        if not re.search(r'\b'+node+r':9100\s+\S+\s+ALIVE\b', tablets):
            raise RuntimeError('YB tserver not ALIVE: '+node)
    return {'master_nodes_alive': sorted(DB_NODES),
            'tablet_servers_alive': sorted(DB_NODES)}


def worker_ready(service):
    target = 'sensor.readings.q' if service == 'sensor_worker' else None
    snap = queue_sample()
    for name, info in snap['queues'].items():
        if (name == target if target is not None else name.startswith('vaccination.')):
            if info['consumers'] < 1:
                raise RuntimeError(f'No consumer on {name}')
    return {'consumer_queues_verified': 'sensor' if target else 'vaccination'}


def service_running(service):
    txt = ensure(shell(['docker','compose','ps','--status','running','--services']),
                 'running service check')
    if service not in txt.splitlines():
        raise RuntimeError(f'{service} not running')
    return True


def check_service(service):
    service_running(service)
    if service.startswith('rabbit'):
        return rabbit_ready()
    if service.startswith('yb'):
        return yugabyte_ready()
    return worker_ready(service)


def readiness(service, limit=65, delay=4):
    start = time.monotonic()
    last = 'not yet checked'
    while time.monotonic()-start < limit:
        try:
            return check_service(service)
        except Exception as exc:
            last = str(exc)
        time.sleep(delay)
    raise RuntimeError(f'{service} did not become ready within {limit}s: {last}')


def main():
    if not E1.is_file():
        raise SystemExit('Missing scripts/run_e1.py')
    print('NIDH E5 SELECTED-SERVICE ROLLING RESTART TEST')
    print('Run plan:', ', '.join(f'{s}@{t}s' for t,s in RESTART_PLAN))
    print('Duration:', DURATION, 'seconds')
    print('Verifying prerequisites...')
    if not api_sample()['available']:
        raise SystemExit('Preflight failed: API /health unavailable')
    snap = queue_sample()
    if snap['ready'] or snap['unacked']:
        raise SystemExit(f'Preflight failed: queues are not empty: {snap}')
    if any(v['consumers'] == 0 for v in snap['queues'].values()):
        raise SystemExit(f'Preflight failed: missing queue consumers: {snap}')
    rabbit_ready()
    yugabyte_ready()
    for _, service in RESTART_PLAN:
        service_running(service)
    print('Prerequisites passed.')

    run_id = 'E5-'+uuid4().hex[:12]
    out = OUTPUT/run_id
    out.mkdir(parents=True, exist_ok=False)
    events_path = out/'events.jsonl'
    e1_log_path = out/'e1_console.txt'
    summary_path = out/'e5_summary.json'
    (out/'configuration.json').write_text(json.dumps({
        'run_id':run_id,'created_at':utc(),'duration_seconds':DURATION,
        'restart_plan':[{'at_seconds':t,'service':s} for t,s in RESTART_PLAN],
        'vaccination_rate':30.55,'sensor_rate':2.65,
        'scope':'selected services; api, rabbit1, yb1 not restarted',
        'reconciliation':'required after queues drain'},indent=2), encoding='utf-8')
    print('Evidence:', out)
    e1_cmd = [sys.executable, str(E1), '--duration',str(DURATION),
              '--vaccination-rate','30.55','--sensor-rate','2.65',
              '--vaccination-batch-size','10','--sensor-batch-size','5',
              '--monitor-interval','5','--queue-monitor-interval','10']
    state = {'run_id':run_id,'started_at':utc(),'completed_restarts':[],
             'api_samples':0,'api_failures':0,'api_max_latency_ms':0,
             'monitor_errors':0,'max_sampled_queue_messages':0,
             'e1_exit_code':None,'error':None,
             'evidence_dir':str(out),'reconciliation':'PENDING'}
    started = time.monotonic()
    child = None
    stop_monitor = threading.Event()
    events_lock = threading.Lock()

    with events_path.open('a',encoding='utf-8') as events, \
         e1_log_path.open('w',encoding='utf-8') as e1_log:
        def log(name, **kwargs):
            event = {'timestamp':utc(),'elapsed_seconds':round(time.monotonic()-started,3),
                     'event':name,**kwargs}
            with events_lock:
                events.write(json.dumps(event,separators=(',',':'))+'\n')
                events.flush()
                os.fsync(events.fileno())

        def monitor():
            # Separate thread so API probes continue during Docker commands.
            n = 0
            while not stop_monitor.is_set():
                health = api_sample()
                log('api_health', **health)
                state['api_samples'] += 1
                state['api_failures'] += int(not health['available'])
                state['api_max_latency_ms'] = max(state['api_max_latency_ms'],
                                                   health['latency_ms'])
                # Queue sampling is best-effort and deliberately less frequent.
                if n % 8 == 0:
                    try:
                        q = queue_sample()
                        log('queues', **q)
                        state['max_sampled_queue_messages'] = max(
                            state['max_sampled_queue_messages'],q['ready']+q['unacked'])
                    except Exception as exc:
                        state['monitor_errors'] += 1
                        log('queue_monitor_error',error=repr(exc))
                n += 1
                stop_monitor.wait(2)

        try:
            child = subprocess.Popen(e1_cmd, cwd=ROOT, stdout=e1_log,
                                     stderr=subprocess.STDOUT)
            log('e1_started',pid=child.pid)
            print('E1 ingestion started.')
            thread = threading.Thread(target=monitor,daemon=True)
            thread.start()
            for scheduled, service in RESTART_PLAN:
                while time.monotonic()-started < scheduled:
                    if child.poll() is not None:
                        raise RuntimeError('E1 ended before scheduled restart')
                    time.sleep(0.5)
                if child.poll() is not None:
                    raise RuntimeError('E1 ended before restart of '+service)
                # Ensure previous members are healthy BEFORE taking another down.
                rabbit_ready()
                yugabyte_ready()
                check_service(service)
                log('restart_started',service=service,scheduled_seconds=scheduled)
                print(f'Restarting {service} (scheduled {scheduled}s)...',flush=True)
                result = shell(['docker','compose','restart',service],timeout=80)
                log('restart_command_completed',service=service,result=result)
                ensure(result,service+' restart command')
                ready_info = readiness(service)
                # Check both replicated clusters before proceeding.
                rabbit_ready()
                yugabyte_ready()
                log('restart_ready',service=service,readiness=ready_info)
                state['completed_restarts'].append(service)
                print(service,'recovered; continuing.',flush=True)
            print('All scheduled restarts completed; monitoring remaining ingestion.')
            while child.poll() is None:
                time.sleep(0.5)
            state['e1_exit_code']=child.returncode
            log('e1_finished',exit_code=child.returncode)
            if child.returncode != 0:
                raise RuntimeError(f'E1 coordinator failed: {child.returncode}')
        except BaseException as exc:
            state['error']=repr(exc)
            log('experiment_error',error=state['error'])
            print('Experiment interrupted:', state['error'])
            # Never initiate another restart after readiness fails.
            # Restore a stopped service if Docker restart failed.
            for _, service in RESTART_PLAN:
                if service in state['completed_restarts']:
                    continue
                try:
                    service_running(service)
                except Exception:
                    result=shell(['docker','compose','up','-d','--no-build','--no-deps',service],timeout=100)
                    log('safety_restore',service=service,result=result)
                    break
            # Keep the E1 child evidence: allow normal completion if possible.
            if child is not None and child.poll() is None:
                print('E1 continues to collect evidence; monitoring its completion...')
                try:
                    state['e1_exit_code']=child.wait(timeout=700)
                    log('e1_finished_after_error',exit_code=state['e1_exit_code'])
                except subprocess.TimeoutExpired:
                    log('e1_wait_timeout',note='Manual inspection needed; child not force-killed')
        finally:
            stop_monitor.set()
            if 'thread' in locals():
                thread.join(timeout=100)
            state['finished_at']=utc()
            state['elapsed_seconds']=round(time.monotonic()-started,3)
            summary_path.write_text(json.dumps(state,indent=2),encoding='utf-8')
            print('\nE5 RESULTS\n'+'='*46)
            print('Run:',run_id)
            print('Completed restarts:',state['completed_restarts'])
            print('API samples / failures:',state['api_samples'],'/',state['api_failures'])
            print('Monitor errors:',state['monitor_errors'])
            print('Max sampled queue messages:',state['max_sampled_queue_messages'])
            print('E1 exit code:',state['e1_exit_code'])
            print('Experiment error:',state['error'])
            print('Summary:',summary_path)
            print('Queue drainage and database reconciliation: PENDING')
    if state['error'] is not None or state['e1_exit_code'] != 0 or len(state['completed_restarts']) != len(RESTART_PLAN):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
