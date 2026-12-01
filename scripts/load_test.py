
"""NIDH Milestone 4 - concurrent vaccination load generator.

The scheduler maintains a target submission rate while multiple HTTP
requests are in flight.

Logs are append-only JSONL files. Every batch is logged before dispatch.
HTTP acknowledgements do not imply successful database commits.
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
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent))
from generate import make_vaccination_batch


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def append_event(file, event, lock):
    with lock:
        file.write(json.dumps(event, separators=(",", ":")) + "\n")
        file.flush()
        os.fsync(file.fileno())


def percentile(values, percent):
    if not values:
        return None

    ordered = sorted(values)
    position = (len(ordered) - 1) * percent / 100
    low = math.floor(position)
    high = math.ceil(position)

    return ordered[low] + (
        ordered[high] - ordered[low]
    ) * (position - low)


def submit_batch(url, batch, timeout):
    body = json.dumps(batch, separators=(",", ":")).encode("utf-8")

    request = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    start = time.perf_counter()

    try:
        with urllib.request.urlopen(
            request, timeout=timeout
        ) as response:
            status = response.status
            content = response.read().decode("utf-8")
            error = None

    except urllib.error.HTTPError as exc:
        status = exc.code
        content = exc.read().decode(
            "utf-8", errors="replace"
        )
        error = str(exc)

    except Exception as exc:
        status = None
        content = None
        error = repr(exc)

    latency_ms = (time.perf_counter() - start) * 1000

    return status, content, error, latency_ms


def main():
    parser = argparse.ArgumentParser(
        description="NIDH concurrent vaccination load test."
    )

    parser.add_argument("--rate", type=float, default=5)
    parser.add_argument("--duration", type=float, default=20)
    parser.add_argument("--batch-size", type=int, default=10)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--max-pending", type=int, default=32)
    parser.add_argument("--timeout", type=float, default=10)

    parser.add_argument(
        "--url",
        default="http://localhost:8000/batches",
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
        parser.error("Batch size must be between 1 and 500")

    if args.workers < 1:
        parser.error("Workers must be at least 1")

    if args.max_pending < args.workers:
        parser.error(
            "max-pending must be at least the worker count"
        )

    run_id = f"M4-{uuid4().hex[:12]}"

    output_dir = Path(args.output_dir) / run_id
    output_dir.mkdir(parents=True, exist_ok=False)

    sent_path = output_dir / "sent.jsonl"
    ack_path = output_dir / "ack.jsonl"
    summary_path = output_dir / "summary.json"

    sent_lock = threading.Lock()
    ack_lock = threading.Lock()

    pending_slots = threading.BoundedSemaphore(
        args.max_pending
    )

    interval = args.batch_size / args.rate

    latencies = []
    scheduling_lags = []
    futures = []

    attempted_records = 0
    acknowledged_records = 0
    http_error_batches = 0
    transport_error_batches = 0

    print(f"Run ID: {run_id}")
    print(f"Target rate: {args.rate:.3f} records/s")
    print(f"Duration: {args.duration:.1f} seconds")
    print(f"Batch size: {args.batch_size}")
    print(f"Workers: {args.workers}")
    print(f"Maximum outstanding batches: {args.max_pending}")
    print(f"Output directory: {output_dir}")
    print()

    def send_one(batch, ack_file):
        batch_id = batch["batch_id"]

        try:
            status, response, error, latency_ms = submit_batch(
                args.url,
                batch,
                args.timeout,
            )

            acknowledged = False

            if status == 200:
                try:
                    response_json = json.loads(response)

                    acknowledged = (
                        response_json.get("acknowledged") is True
                        and response_json.get("batch_id") == batch_id
                    )

                except (TypeError, ValueError):
                    pass

            event = {
                "run_id": run_id,
                "timestamp": utc_now(),
                "batch_id": batch_id,
                "record_ids": (
                    [r["record_id"] for r in batch["records"]]
                    if acknowledged else []
                ),
                "record_count": len(batch["records"]),
                "http_status": status,
                "acknowledged": acknowledged,
                "latency_ms": round(latency_ms, 3),
                "response": response,
                "error": error,
            }

            append_event(ack_file, event, ack_lock)

            return event

        finally:
            pending_slots.release()

    started_at = utc_now()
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

        # Schedule requests until the test duration expires.
        while True:
            now = time.monotonic()

            if now >= deadline:
                break

            if now < next_due:
                time.sleep(
                    min(next_due - now, deadline - now)
                )
                continue

            # Bound outstanding work to avoid unbounded
            # client-side memory growth during overload.
            remaining = deadline - time.monotonic()

            if remaining <= 0:
                break

            if not pending_slots.acquire(timeout=remaining):
                break

            dispatch_time = time.monotonic()

            if dispatch_time >= deadline:
                pending_slots.release()
                break

            scheduling_lags.append(
                max(0, dispatch_time - next_due) * 1000
            )

            try:
                batch = make_vaccination_batch(
                    n=args.batch_size
                )

                append_event(
                    sent_file,
                    {
                        "run_id": run_id,
                        "timestamp": utc_now(),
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

                attempted_records += len(batch["records"])

                future = executor.submit(
                    send_one,
                    batch,
                    ack_file,
                )

                futures.append(future)

            except Exception:
                pending_slots.release()
                raise

            next_due += interval

        dispatch_finished = time.monotonic()

        # Drain in-flight HTTP requests after the scheduling
        # window; this is measured separately from the test.
        for future in as_completed(futures):
            event = future.result()

            latencies.append(event["latency_ms"])

            if event["acknowledged"]:
                acknowledged_records += event["record_count"]

            elif event["http_status"] is None:
                transport_error_batches += 1

            else:
                http_error_batches += 1

    finished = time.monotonic()

    dispatch_elapsed = dispatch_finished - start
    total_elapsed = finished - start

    summary = {
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": utc_now(),
        "target_rate_records_per_second": args.rate,
        "target_duration_seconds": args.duration,
        "batch_size": args.batch_size,
        "workers": args.workers,
        "max_pending": args.max_pending,
        "dispatch_elapsed_seconds": round(
            dispatch_elapsed, 3
        ),
        "total_elapsed_including_drain_seconds": round(
            total_elapsed, 3
        ),
        "attempted_records": attempted_records,
        "acknowledged_records": acknowledged_records,
        "attempted_rate_during_window": round(
            attempted_records / args.duration, 3
        ),
        "acknowledged_records_per_window_second": round(
            acknowledged_records / args.duration, 3
        ),
        "acknowledged_rate_including_drain": round(
            acknowledged_records / total_elapsed, 3
        ),
        "http_error_batches": http_error_batches,
        "transport_error_batches": transport_error_batches,
        "latency_mean_ms": (
            round(mean(latencies), 3)
            if latencies else None
        ),
        "latency_p50_ms": percentile(latencies, 50),
        "latency_p95_ms": percentile(latencies, 95),
        "latency_p99_ms": percentile(latencies, 99),
        "max_schedule_lag_ms": max(
            scheduling_lags, default=0
        ),
        "limitations": [
            "Only vaccination ingestion is tested.",
            "Latency is HTTP acknowledgement latency.",
            "HTTP acknowledgement does not prove DB commit.",
            "Database ID reconciliation is required.",
            "Acknowledged rate during the window is a "
            "cohort metric; replies may arrive during drain.",
            "Client-side queue waiting is not included "
            "in HTTP request latency.",
        ],
    }

    summary_path.write_text(
        json.dumps(summary, indent=2),
        encoding="utf-8",
    )

    print("Test completed.")
    print(f"Attempted records: {attempted_records}")
    print(f"Acknowledged records: {acknowledged_records}")
    print(
        "Offered rate: "
        f"{summary['attempted_rate_during_window']:.3f} records/s"
    )
    print(
        "Acknowledged rate including drain: "
        f"{summary['acknowledged_rate_including_drain']:.3f} records/s"
    )
    print(f"HTTP error batches: {http_error_batches}")
    print(f"Transport error batches: {transport_error_batches}")
    print(f"p50 HTTP latency: {summary['latency_p50_ms']}")
    print(f"p95 HTTP latency: {summary['latency_p95_ms']}")
    print(f"p99 HTTP latency: {summary['latency_p99_ms']}")
    print(
        "Maximum scheduling lag: "
        f"{summary['max_schedule_lag_ms']:.3f} ms"
    )
    print(f"Summary saved: {summary_path}")


if __name__ == "__main__":
    main()
