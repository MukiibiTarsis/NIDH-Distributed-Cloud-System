
"""NIDH Milestone 4 - concurrent synthetic sensor load generator.

Generates controlled sensor traffic and append-only JSONL evidence.

A successful HTTP acknowledgement means RabbitMQ accepted the
sensor batch. Database storage must be verified separately.

Each sensor observation is identified by (sensor_id, timestamp).
"""

import argparse
import json
import math
import os
import sys
import threading
import time
import urllib.error
import urllib.request

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import mean
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent))

from generate import make_sensor_data


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def append_event(file, event, lock):
    """Write one JSONL event and flush it to disk."""
    with lock:
        file.write(
            json.dumps(event, separators=(",", ":")) + "\n"
        )
        file.flush()
        os.fsync(file.fileno())


def percentile(values, percent):
    """Calculate an interpolated percentile."""
    if not values:
        return None

    ordered = sorted(values)

    position = (len(ordered) - 1) * percent / 100

    low = math.floor(position)
    high = math.ceil(position)

    return ordered[low] + (
        ordered[high] - ordered[low]
    ) * (position - low)


def observation_id(reading):
    """Create a stable logical identifier for reconciliation."""
    return (
        f"{reading['sensor_id']}|"
        f"{reading['ts']}"
    )


def make_test_readings(count, starting_index, base_time):
    """Produce readings with distinct sensor/timestamp pairs.

    A scaled k=20 environment represents 160 sensors.

    Each sensor receives a new observation timestamp
    whenever its next simulated minute occurs.
    """

    readings = make_sensor_data(
        n=count,
        seed=uuid4().hex,
    )

    for offset, reading in enumerate(readings):
        index = starting_index + offset

        sensor_number = 1 + (index % 160)
        minute_number = index // 160

        reading["sensor_id"] = (
            f"SYN-SENSOR-{sensor_number:04d}"
        )

        reading["facility_id"] = (
            f"F{sensor_number:04d}"
        )

        reading["ts"] = (
            base_time + timedelta(minutes=minute_number)
        ).isoformat()

    return readings


def submit_batch(url, readings, timeout):
    """Submit one sensor batch and measure HTTP response latency."""

    request = urllib.request.Request(
        url,
        data=json.dumps(
            {"readings": readings},
            separators=(",", ":"),
        ).encode("utf-8"),
        headers={
            "Content-Type": "application/json"
        },
        method="POST",
    )

    start = time.perf_counter()

    try:
        with urllib.request.urlopen(
            request,
            timeout=timeout,
        ) as response:

            status = response.status
            content = response.read().decode("utf-8")
            error = None

    except urllib.error.HTTPError as exc:

        status = exc.code

        content = exc.read().decode(
            "utf-8",
            errors="replace",
        )

        error = str(exc)

    except Exception as exc:

        status = None
        content = None
        error = repr(exc)

    latency_ms = (
        time.perf_counter() - start
    ) * 1000

    return status, content, error, latency_ms


def main():

    parser = argparse.ArgumentParser(
        description="NIDH concurrent sensor load test."
    )

    parser.add_argument(
        "--rate",
        type=float,
        default=2.65,
    )

    parser.add_argument(
        "--duration",
        type=float,
        default=20,
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=5,
    )

    parser.add_argument(
        "--workers",
        type=int,
        default=8,
    )

    parser.add_argument(
        "--max-pending",
        type=int,
        default=32,
    )

    parser.add_argument(
        "--timeout",
        type=float,
        default=10,
    )

    parser.add_argument(
        "--url",
        default="http://localhost:8000/sensors/batches",
    )

    parser.add_argument(
        "--output-dir",
        default="artifacts/m4",
    )

    args = parser.parse_args()

    if (
        args.rate <= 0
        or args.duration <= 0
        or args.timeout <= 0
    ):
        parser.error(
            "Rate, duration and timeout must be positive"
        )

    if not 1 <= args.batch_size <= 500:
        parser.error(
            "Batch size must be between 1 and 500"
        )

    if args.workers < 1:
        parser.error(
            "Workers must be at least 1"
        )

    if args.max_pending < args.workers:
        parser.error(
            "max-pending must be at least the worker count"
        )

    run_id = f"SENSOR-{uuid4().hex[:12]}"

    output = Path(args.output_dir) / run_id

    output.mkdir(
        parents=True,
        exist_ok=False,
    )

    sent_path = output / "sent.jsonl"
    ack_path = output / "ack.jsonl"
    summary_path = output / "summary.json"

    sent_lock = threading.Lock()
    ack_lock = threading.Lock()

    pending_slots = threading.BoundedSemaphore(
        args.max_pending
    )

    interval = args.batch_size / args.rate

    attempted = 0
    acknowledged = 0

    http_errors = 0
    transport_errors = 0

    latencies = []
    schedule_lags = []
    futures = []

    # Fixed simulation start for consistent sensor timestamps.
    base_time = datetime.now(timezone.utc)

    started_at = utc_now()

    print(f"Run ID: {run_id}")
    print(f"Target: {args.rate:.3f} readings/s")
    print(f"Duration: {args.duration:.1f} seconds")
    print(f"Batch size: {args.batch_size}")
    print(f"Workers: {args.workers}")
    print(f"Maximum pending: {args.max_pending}")
    print(f"Output: {output}")
    print()

    def send_one(batch_id, readings, ack_file):
        """Send one batch and persist the acknowledgement result."""

        try:
            status, response, error, latency_ms = submit_batch(
                args.url,
                readings,
                args.timeout,
            )

            accepted = False

            if status == 200:
                try:
                    result = json.loads(response)

                    accepted = (
                        result.get("acknowledged") is True
                        and result.get("record_count")
                        == len(readings)
                        and bool(result.get("message_id"))
                    )

                except (ValueError, TypeError):
                    pass

            event = {
                "run_id": run_id,
                "timestamp": utc_now(),
                "batch_id": batch_id,
                "observation_ids": [
                    observation_id(r)
                    for r in readings
                ],
                "record_count": len(readings),
                "http_status": status,
                "acknowledged": accepted,
                "latency_ms": round(
                    latency_ms,
                    3,
                ),
                "response": response,
                "error": error,
            }

            append_event(
                ack_file,
                event,
                ack_lock,
            )

            return event

        finally:
            pending_slots.release()

    start = time.monotonic()
    deadline = start + args.duration

    next_due = start

    with (
        sent_path.open("a", encoding="utf-8") as sent_file,
        ack_path.open("a", encoding="utf-8") as ack_file,
        ThreadPoolExecutor(
            max_workers=args.workers
        ) as executor,
    ):

        while True:

            now = time.monotonic()

            if now >= deadline:
                break

            if now < next_due:
                time.sleep(
                    min(
                        next_due - now,
                        deadline - now,
                    )
                )
                continue

            remaining = (
                deadline - time.monotonic()
            )

            if remaining <= 0:
                break

            if not pending_slots.acquire(
                timeout=remaining
            ):
                break

            dispatch_time = time.monotonic()

            if dispatch_time >= deadline:
                pending_slots.release()
                break

            schedule_lags.append(
                max(
                    0,
                    dispatch_time - next_due,
                ) * 1000
            )

            try:
                readings = make_test_readings(
                    args.batch_size,
                    attempted,
                    base_time,
                )

                batch_id = (
                    f"SENSOR-BATCH-{uuid4()}"
                )

                # Persist the full batch before dispatch.
                append_event(
                    sent_file,
                    {
                        "run_id": run_id,
                        "timestamp": utc_now(),
                        "batch_id": batch_id,
                        "observation_ids": [
                            observation_id(r)
                            for r in readings
                        ],
                        "record_count": len(readings),
                        "readings": readings,
                    },
                    sent_lock,
                )

                attempted += len(readings)

                future = executor.submit(
                    send_one,
                    batch_id,
                    readings,
                    ack_file,
                )

                futures.append(future)

            except Exception:
                pending_slots.release()
                raise

            next_due += interval

        dispatch_finished = time.monotonic()

        # Allow submitted HTTP requests to finish.
        # Drain time is measured separately.
        for future in as_completed(futures):

            result = future.result()

            latencies.append(
                result["latency_ms"]
            )

            if result["acknowledged"]:
                acknowledged += (
                    result["record_count"]
                )

            elif result["http_status"] is None:
                transport_errors += 1

            else:
                http_errors += 1

    finished = time.monotonic()

    total_elapsed = finished - start

    summary = {
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": utc_now(),
        "target_rate_readings_per_second": args.rate,
        "target_duration_seconds": args.duration,
        "batch_size": args.batch_size,
        "workers": args.workers,
        "max_pending": args.max_pending,
        "dispatch_elapsed_seconds": round(
            dispatch_finished - start,
            3,
        ),
        "total_elapsed_including_drain": round(
            total_elapsed,
            3,
        ),
        "attempted_readings": attempted,
        "acknowledged_readings": acknowledged,
        "offered_rate_during_window": round(
            attempted / args.duration,
            3,
        ),
        "acknowledged_rate_including_drain": round(
            acknowledged / total_elapsed,
            3,
        ),
        "http_error_batches": http_errors,
        "transport_error_batches": transport_errors,
        "latency_mean_ms": (
            round(mean(latencies), 3)
            if latencies else None
        ),
        "latency_p50_ms": percentile(
            latencies, 50
        ),
        "latency_p95_ms": percentile(
            latencies, 95
        ),
        "latency_p99_ms": percentile(
            latencies, 99
        ),
        "max_schedule_lag_ms": max(
            schedule_lags,
            default=0,
        ),
        "limitations": [
            "HTTP acknowledgement is not database commit.",
            "Database reconciliation is required.",
            "Sensor client count assumes k=20.",
            "Sensor observation timestamps are simulated.",
            "HTTP latency excludes client scheduling delay.",
            "Acknowledgements may finish after the dispatch window.",
        ],
    }

    summary_path.write_text(
        json.dumps(summary, indent=2),
        encoding="utf-8",
    )

    print("Test completed.")
    print(f"Attempted readings: {attempted}")
    print(f"Acknowledged readings: {acknowledged}")
    print(
        "Offered rate: "
        f"{summary['offered_rate_during_window']:.3f} readings/s"
    )
    print(
        "Acknowledged rate including drain: "
        f"{summary['acknowledged_rate_including_drain']:.3f} readings/s"
    )
    print(f"HTTP error batches: {http_errors}")
    print(f"Transport error batches: {transport_errors}")
    print(f"p50 HTTP latency: {summary['latency_p50_ms']}")
    print(f"p95 HTTP latency: {summary['latency_p95_ms']}")
    print(f"p99 HTTP latency: {summary['latency_p99_ms']}")
    print(
        "Maximum schedule lag: "
        f"{summary['max_schedule_lag_ms']:.3f} ms"
    )
    print(f"Summary: {summary_path}")


if __name__ == "__main__":
    main()
