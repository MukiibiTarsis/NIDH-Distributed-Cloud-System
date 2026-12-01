
"""NIDH Milestone 4 - E2 campaign burst and step-stress.

Exam profile at k=20:
- 5-minute linear ramp to 40.75 vaccination records/s
- 15-minute plateau at 40.75 records/s
- 10-minute linear decay to zero
- 2x plateau for up to 5 minutes
- 3x plateau for up to 5 minutes
- Stop stress early when measured saturation is detected

The campaign is scheduled for 30 minutes independently of
the time required to drain outstanding HTTP requests.

RabbitMQ backlog is monitored during load generation.
Database reconciliation is performed separately after all
RabbitMQ ingestion queues have drained.

This script uses synthetic vaccination data only.
"""

import argparse
import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent))

from generate import make_vaccination_batch
from load_test import submit_batch, percentile

import subprocess


PROJECT = Path(__file__).resolve().parent.parent

RAMP_SECONDS = 300
PLATEAU_SECONDS = 900
DECAY_SECONDS = 600
STRESS_SECONDS = 300

CAMPAIGN_END = 1800
STRESS_2X_END = 2100
STRESS_3X_END = 2400

PLATEAU_RATE = 815 / 20

EXPECTED_QUEUES = {
    "vaccination.q0",
    "vaccination.q1",
    "vaccination.q2",
    "sensor.readings.q",
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def write_json(path, data):
    path.write_text(
        json.dumps(data, indent=2),
        encoding="utf-8",
    )


def append_jsonl(file, obj, lock):
    with lock:
        file.write(
            json.dumps(obj, separators=(",", ":")) + "\n"
        )
        file.flush()
        os.fsync(file.fileno())


def phase_at(elapsed):
    if elapsed < RAMP_SECONDS:
        return "ramp"

    if elapsed < RAMP_SECONDS + PLATEAU_SECONDS:
        return "plateau"

    if elapsed < CAMPAIGN_END:
        return "decay"

    if elapsed < STRESS_2X_END:
        return "stress_2x"

    if elapsed < STRESS_3X_END:
        return "stress_3x"

    return "finished"


def target_rate(elapsed):
    if elapsed < 0:
        return 0

    if elapsed < RAMP_SECONDS:
        return PLATEAU_RATE * elapsed / RAMP_SECONDS

    if elapsed < RAMP_SECONDS + PLATEAU_SECONDS:
        return PLATEAU_RATE

    if elapsed < CAMPAIGN_END:
        remaining = CAMPAIGN_END - elapsed
        return PLATEAU_RATE * remaining / DECAY_SECONDS

    if elapsed < STRESS_2X_END:
        return 2 * PLATEAU_RATE

    if elapsed < STRESS_3X_END:
        return 3 * PLATEAU_RATE

    return 0


def target_cumulative_records(elapsed):
    """Integral of the prescribed, piecewise traffic profile."""

    t = max(0, elapsed)

    ramp_total = PLATEAU_RATE * RAMP_SECONDS / 2

    plateau_total = PLATEAU_RATE * PLATEAU_SECONDS

    decay_total = PLATEAU_RATE * DECAY_SECONDS / 2

    if t < RAMP_SECONDS:
        return PLATEAU_RATE * t * t / (2 * RAMP_SECONDS)

    if t < RAMP_SECONDS + PLATEAU_SECONDS:
        return (
            ramp_total
            + PLATEAU_RATE * (t - RAMP_SECONDS)
        )

    if t < CAMPAIGN_END:
        d = t - RAMP_SECONDS - PLATEAU_SECONDS

        return (
            ramp_total
            + plateau_total
            + PLATEAU_RATE * d
            - PLATEAU_RATE * d * d / (2 * DECAY_SECONDS)
        )

    campaign_total = ramp_total + plateau_total + decay_total

    if t < STRESS_2X_END:
        return (
            campaign_total
            + 2 * PLATEAU_RATE * (t - CAMPAIGN_END)
        )

    stress_2x_total = 2 * PLATEAU_RATE * STRESS_SECONDS

    if t < STRESS_3X_END:
        return (
            campaign_total
            + stress_2x_total
            + 3 * PLATEAU_RATE * (t - STRESS_2X_END)
        )

    return (
        campaign_total
        + stress_2x_total
        + 3 * PLATEAU_RATE * STRESS_SECONDS
    )


def run_command(command, timeout=90):
    started = time.perf_counter()

    result = subprocess.run(
        command,
        cwd=PROJECT,
        capture_output=True,
        text=True,
        timeout=timeout,
    )

    if result.returncode:
        raise RuntimeError(
            result.stderr.strip()
            or result.stdout.strip()
            or f"Command failed: {result.returncode}"
        )

    return result.stdout, time.perf_counter() - started


def get_queue_sample():
    stdout, duration = run_command(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "rabbit1",
            "rabbitmqctl",
            "list_queues",
            "-p",
            "/",
            "name",
            "messages_ready",
            "messages_unacknowledged",
            "messages",
        ],
        timeout=90,
    )

    queues = {}

    for line in stdout.splitlines():
        parts = line.split()

        if len(parts) != 4:
            continue

        name, ready, unacked, messages = parts

        if name not in EXPECTED_QUEUES:
            continue

        try:
            queues[name] = {
                "ready": int(ready),
                "unacknowledged": int(unacked),
                "messages": int(messages),
            }

        except ValueError:
            continue

    missing = sorted(EXPECTED_QUEUES - set(queues))

    if missing:
        raise RuntimeError(
            f"Missing RabbitMQ queues: {missing}"
        )

    vaccination_messages = sum(
        values["messages"]
        for name, values in queues.items()
        if name.startswith("vaccination.")
    )

    return {
        "timestamp": utc_now(),
        "query_duration_seconds": round(duration, 3),
        "queues": queues,
        "vaccination_messages": vaccination_messages,
        "all_messages": sum(
            q["messages"] for q in queues.values()
        ),
    }


def get_docker_sample():
    stdout, duration = run_command(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{json .}}",
        ],
        timeout=30,
    )

    containers = [
        json.loads(line)
        for line in stdout.splitlines()
        if line.strip()
    ]

    return {
        "timestamp": utc_now(),
        "query_duration_seconds": round(duration, 3),
        "containers": containers,
    }


def make_hot_district_batch(batch_size, record_offset):
    """Exactly 20% of records target district D001.

    All other generated records are assigned a different
    district so the percentage is not inflated accidentally.
    """

    batch = make_vaccination_batch(n=batch_size)

    for index, record in enumerate(batch["records"]):
        global_index = record_offset + index

        if global_index % 5 == 0:
            record["district_id"] = "D001"

        elif record.get("district_id") == "D001":
            record["district_id"] = "D002"

    return batch


def main():
    parser = argparse.ArgumentParser(
        description="NIDH E2 campaign and stress experiment."
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=10,
    )

    parser.add_argument(
        "--workers",
        type=int,
        default=16,
    )

    parser.add_argument(
        "--max-pending",
        type=int,
        default=64,
    )

    parser.add_argument(
        "--timeout",
        type=float,
        default=15,
    )

    parser.add_argument(
        "--url",
        default="http://localhost:8000/batches",
    )

    parser.add_argument(
        "--queue-interval",
        type=float,
        default=10,
    )

    parser.add_argument(
        "--docker-interval",
        type=float,
        default=15,
    )

    parser.add_argument(
        "--saturation-growth",
        type=int,
        default=100,
        help=(
            "Additional queued batch messages indicating "
            "sustained overload during stress."
        ),
    )

    parser.add_argument(
        "--output-dir",
        default="artifacts/m4/e2",
    )

    args = parser.parse_args()

    if not 1 <= args.batch_size <= 500:
        parser.error("Batch size must be between 1 and 500")

    if args.workers < 1:
        parser.error("Workers must be positive")

    if args.max_pending < args.workers:
        parser.error(
            "max-pending must be at least workers"
        )

    if (
        args.timeout <= 0
        or args.queue_interval <= 0
        or args.docker_interval <= 0
        or args.saturation_growth < 1
    ):
        parser.error("Invalid timeout or monitoring settings")

    run_id = "E2-" + uuid4().hex[:12]

    root = Path(args.output_dir)

    if not root.is_absolute():
        root = PROJECT / root

    root = root / run_id

    vaccination_run = (
        root
        / "vaccination"
        / ("M4-" + uuid4().hex[:12])
    )

    vaccination_run.mkdir(
        parents=True,
        exist_ok=False,
    )

    sent_path = vaccination_run / "sent.jsonl"
    ack_path = vaccination_run / "ack.jsonl"
    generator_summary_path = vaccination_run / "summary.json"

    queue_path = root / "rabbitmq_queue_stats.jsonl"
    docker_path = root / "docker_stats.jsonl"
    summary_path = root / "e2_summary.json"

    write_json(
        root / "configuration.json",
        {
            "run_id": run_id,
            "scale_divisor": 20,
            "campaign_seconds": CAMPAIGN_END,
            "stress_2x_seconds": STRESS_SECONDS,
            "stress_3x_seconds": STRESS_SECONDS,
            "plateau_rate": PLATEAU_RATE,
            "batch_size": args.batch_size,
            "workers": args.workers,
            "max_pending": args.max_pending,
            "hot_district": "D001",
            "hot_district_fraction": 0.20,
            "saturation_growth_threshold_batches": (
                args.saturation_growth
            ),
            "created_at": utc_now(),
        },
    )

    print()
    print("NIDH E2 CAMPAIGN BURST AND STEP-STRESS")
    print("=" * 52)
    print("Run:", run_id)
    print("Scale divisor: 20")
    print("Campaign: 30 minutes")
    print("Plateau: 40.75 records/s")
    print("Stress: 81.50 then 122.25 records/s")
    print("Hot district: D001 (20%)")
    print("Evidence:", root)
    print()

    sent_lock = threading.Lock()
    ack_lock = threading.Lock()
    monitor_lock = threading.Lock()

    stop_monitoring = threading.Event()
    pending_slots = threading.BoundedSemaphore(
        args.max_pending
    )

    state = {
        "queue_samples": [],
        "docker_samples": 0,
        "monitor_errors": [],
        "saturation": None,
        "stress_start_backlog": None,
    }

    sent_counts = {}
    phase_latencies = {}
    acknowledged_counts = {}
    phase_errors = {}

    attempted = 0
    acknowledged = 0
    http_errors = 0
    transport_errors = 0
    scheduling_lags = []
    latencies = []
    futures = []

    started_at = utc_now()
    start = time.monotonic()

    def monitor(
        queue_file,
        docker_file,
    ):
        next_queue = time.monotonic()
        next_docker = time.monotonic()

        while not stop_monitoring.is_set():
            now = time.monotonic()
            elapsed = now - start

            if now >= next_queue:
                try:
                    sample = get_queue_sample()
                    sample["elapsed_seconds"] = round(
                        time.monotonic() - start, 3
                    )
                    sample["phase"] = phase_at(elapsed)

                    append_jsonl(
                        queue_file,
                        sample,
                        monitor_lock,
                    )

                    with monitor_lock:
                        state["queue_samples"].append(
                            {
                                "elapsed": elapsed,
                                "phase": sample["phase"],
                                "backlog": sample[
                                    "vaccination_messages"
                                ],
                            }
                        )

                except Exception as exc:
                    error = {
                        "timestamp": utc_now(),
                        "monitor": "rabbitmq",
                        "error": repr(exc),
                    }

                    with monitor_lock:
                        state["monitor_errors"].append(error)

                    append_jsonl(
                        queue_file,
                        error,
                        monitor_lock,
                    )

                next_queue = (
                    time.monotonic() + args.queue_interval
                )

            if time.monotonic() >= next_docker:
                try:
                    sample = get_docker_sample()
                    sample["elapsed_seconds"] = round(
                        time.monotonic() - start, 3
                    )

                    append_jsonl(
                        docker_file,
                        sample,
                        monitor_lock,
                    )

                    with monitor_lock:
                        state["docker_samples"] += 1

                except Exception as exc:
                    error = {
                        "timestamp": utc_now(),
                        "monitor": "docker",
                        "error": repr(exc),
                    }

                    with monitor_lock:
                        state["monitor_errors"].append(error)

                    append_jsonl(
                        docker_file,
                        error,
                        monitor_lock,
                    )

                next_docker = (
                    time.monotonic() + args.docker_interval
                )

            stop_monitoring.wait(0.2)

    def send_one(batch, phase, ack_file):
        try:
            status, response, error, latency = submit_batch(
                args.url,
                batch,
                args.timeout,
            )

            success = False

            if status == 200:
                try:
                    decoded = json.loads(response)
                    success = (
                        decoded.get("acknowledged") is True
                        and decoded.get("batch_id")
                        == batch["batch_id"]
                    )

                except (TypeError, ValueError):
                    pass

            event = {
                "run_id": run_id,
                "timestamp": utc_now(),
                "phase": phase,
                "batch_id": batch["batch_id"],
                "record_ids": (
                    [r["record_id"] for r in batch["records"]]
                    if success else []
                ),
                "record_count": len(batch["records"]),
                "http_status": status,
                "acknowledged": success,
                "latency_ms": round(latency, 3),
                "response": response,
                "error": error,
            }

            append_jsonl(
                ack_file,
                event,
                ack_lock,
            )

            return event

        finally:
            pending_slots.release()

    def saturation_detected(elapsed):
        """Detect sustained backlog growth during step-stress.

        This is an explicit operational saturation heuristic,
        not a measured database capacity limit.
        """

        if elapsed < CAMPAIGN_END + 60:
            return False

        with monitor_lock:
            samples = [
                item
                for item in state["queue_samples"]
                if item["elapsed"] >= CAMPAIGN_END
            ]

        if len(samples) < 3:
            return False

        recent = samples[-3:]

        if not all(
            recent[i]["backlog"]
            < recent[i + 1]["backlog"]
            for i in range(2)
        ):
            return False

        growth = (
            recent[-1]["backlog"]
            - recent[0]["backlog"]
        )

        if growth < args.saturation_growth:
            return False

        state["saturation"] = {
            "timestamp": utc_now(),
            "elapsed_seconds": round(elapsed, 3),
            "phase": phase_at(elapsed),
            "recent_backlog_growth": growth,
            "backlog_at_detection": (
                recent[-1]["backlog"]
            ),
            "criterion": (
                "Three increasing queue samples "
                "with backlog growth >= threshold "
                "during stress, after 60 seconds"
            ),
        }

        return True

    with (
        sent_path.open("a", encoding="utf-8") as sent_file,
        ack_path.open("a", encoding="utf-8") as ack_file,
        queue_path.open("a", encoding="utf-8") as queue_file,
        docker_path.open("a", encoding="utf-8") as docker_file,
        ThreadPoolExecutor(
            max_workers=args.workers
        ) as executor,
    ):
        monitor_thread = threading.Thread(
            target=monitor,
            args=(queue_file, docker_file),
            daemon=True,
        )

        monitor_thread.start()

        try:
            while True:
                elapsed = time.monotonic() - start
                phase = phase_at(elapsed)

                if phase == "finished":
                    break

                if (
                    phase.startswith("stress")
                    and saturation_detected(elapsed)
                ):
                    print()
                    print(
                        "Saturation detected. "
                        "Stopping step-stress early."
                    )
                    break

                target_records = target_cumulative_records(
                    elapsed
                )

                # Avoid sending batches ahead of the
                # prescribed cumulative traffic curve.
                if attempted + args.batch_size > target_records:
                    time.sleep(0.02)
                    continue

                if not pending_slots.acquire(
                    timeout=0.1
                ):
                    continue

                dispatch_elapsed = time.monotonic() - start
                phase = phase_at(dispatch_elapsed)

                if phase == "finished":
                    pending_slots.release()
                    break

                batch = make_hot_district_batch(
                    args.batch_size,
                    attempted,
                )

                append_jsonl(
                    sent_file,
                    {
                        "run_id": run_id,
                        "timestamp": utc_now(),
                        "phase": phase,
                        "batch_id": batch["batch_id"],
                        "record_ids": [
                            r["record_id"]
                            for r in batch["records"]
                        ],
                        "record_count": len(batch["records"]),
                        "payload": batch,
                    },
                    sent_lock,
                )

                attempted += len(batch["records"])

                sent_counts[phase] = (
                    sent_counts.get(phase, 0)
                    + len(batch["records"])
                )

                scheduling_lags.append(
                    max(
                        0,
                        attempted - target_records,
                    )
                )

                future = executor.submit(
                    send_one,
                    batch,
                    phase,
                    ack_file,
                )

                futures.append(future)

        except KeyboardInterrupt:
            print()
            print(
                "Interrupted. Retaining partial evidence."
            )

            raise

        finally:
            load_finished_elapsed = time.monotonic() - start

            print()
            print("Load scheduling finished.")
            print("Collecting outstanding HTTP responses...")

            for future in as_completed(futures):
                event = future.result()

                phase = event["phase"]
                latency = event["latency_ms"]

                latencies.append(latency)

                phase_latencies.setdefault(
                    phase, []
                ).append(latency)

                if event["acknowledged"]:
                    acknowledged += event["record_count"]

                    acknowledged_counts[phase] = (
                        acknowledged_counts.get(phase, 0)
                        + event["record_count"]
                    )

                else:
                    phase_errors[phase] = (
                        phase_errors.get(phase, 0) + 1
                    )

                    if event["http_status"] is None:
                        transport_errors += 1
                    else:
                        http_errors += 1

            stop_monitoring.set()
            monitor_thread.join(timeout=95)

    queue_samples = state["queue_samples"]

    max_queue = (
        max(
            s["backlog"]
            for s in queue_samples
        )
        if queue_samples else None
    )

    phases = {}

    for phase in (
        "ramp",
        "plateau",
        "decay",
        "stress_2x",
        "stress_3x",
    ):
        values = phase_latencies.get(phase, [])

        phases[phase] = {
            "attempted_records": sent_counts.get(phase, 0),
            "acknowledged_records": (
                acknowledged_counts.get(phase, 0)
            ),
            "error_batches": phase_errors.get(phase, 0),
            "latency_p50_ms": percentile(values, 50),
            "latency_p95_ms": percentile(values, 95),
            "latency_p99_ms": percentile(values, 99),
        }

    summary = {
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": utc_now(),
        "scale_divisor": 20,
        "campaign_prescribed_seconds": 1800,
        "load_scheduling_elapsed_seconds": round(
            load_finished_elapsed, 3
        ),
        "expected_campaign_records_approx": (
            target_cumulative_records(1800)
        ),
        "attempted_records": attempted,
        "acknowledged_records": acknowledged,
        "http_error_batches": http_errors,
        "transport_error_batches": transport_errors,
        "latency_p50_ms": percentile(latencies, 50),
        "latency_p95_ms": percentile(latencies, 95),
        "latency_p99_ms": percentile(latencies, 99),
        "max_observed_vaccination_queue_messages": max_queue,
        "rabbitmq_queue_samples": len(queue_samples),
        "docker_stats_samples": state["docker_samples"],
        "monitor_errors": state["monitor_errors"],
        "saturation": state["saturation"],
        "phases": phases,
        "vaccination_evidence_dir": str(vaccination_run),
        "limitations": [
            "Traffic is scheduled against a cumulative "
            "target curve; actual dispatch may lag.",
            "Configured load is not committed DB throughput.",
            "Publisher confirmations are not DB commits.",
            "Queue observations are sampled, not exact peaks.",
            "Queue message counts are batch counts.",
            "Saturation detection uses an explicit "
            "queue-growth heuristic.",
            "Client-side waiting is excluded from "
            "HTTP request latency.",
            "Monitoring commands impose some overhead.",
            "Database reconciliation is performed after "
            "RabbitMQ queues drain.",
        ],
    }

    write_json(summary_path, summary)

    write_json(
        generator_summary_path,
        {
            "run_id": run_id,
            "attempted_records": attempted,
            "acknowledged_records": acknowledged,
            "http_error_batches": http_errors,
            "transport_error_batches": transport_errors,
            "latency_p50_ms": percentile(latencies, 50),
            "latency_p95_ms": percentile(latencies, 95),
            "latency_p99_ms": percentile(latencies, 99),
        },
    )

    print()
    print("=" * 52)
    print("E2 RESULTS")
    print("=" * 52)

    print("Attempted:", attempted)
    print("Acknowledged:", acknowledged)
    print("HTTP error batches:", http_errors)
    print("Transport error batches:", transport_errors)

    print(
        "p95 HTTP latency:",
        round(percentile(latencies, 95), 2)
        if latencies else None,
        "ms",
    )

    print(
        "Maximum observed vaccination backlog:",
        max_queue,
        "batch messages",
    )

    print(
        "Saturation:",
        state["saturation"]
        if state["saturation"]
        else "Not detected by configured heuristic",
    )

    for name, values in phases.items():
        print(
            name,
            "attempted:",
            values["attempted_records"],
            "acknowledged:",
            values["acknowledged_records"],
            "errors:",
            values["error_batches"],
        )

    print()
    print("Summary:", summary_path)
    print("Vaccination evidence:", vaccination_run)
    print("Database reconciliation: NOT YET PERFORMED")


if __name__ == "__main__":
    main()
