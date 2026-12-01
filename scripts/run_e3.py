
"""NIDH Milestone 4 - E3 concurrent dashboard experiment.

Runs 200 virtual dashboard users for 10 minutes while
the existing E1 vaccination and sensor ingestion workload
runs simultaneously.

Workload:
- 140 users request national dashboard summaries.
- 60 users request the verified facility F0001.
- Each virtual user attempts a request every 10 seconds.
- Each user waits for its previous request before sending another.

All request attempts are recorded in append-only JSONL logs.
HTTP dashboard latency is distinct from ingestion latency.
"""

import argparse
import json
import math
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean
from uuid import uuid4


PROJECT = Path(__file__).resolve().parent.parent
E1_SCRIPT = PROJECT / "scripts" / "run_e1.py"

SUMMARY_PATH = "/dashboard/data"
FACILITY_PATH = "/dashboard/facilities/F0001"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def percentile(values, percent):
    if not values:
        return None

    ordered = sorted(values)
    position = (len(ordered) - 1) * percent / 100

    low = math.floor(position)
    high = math.ceil(position)

    return (
        ordered[low]
        + (ordered[high] - ordered[low])
        * (position - low)
    )


def write_json(path, data):
    path.write_text(
        json.dumps(data, indent=2),
        encoding="utf-8",
    )


def request_dashboard(url, timeout):
    started = time.perf_counter()

    status = None
    error = None
    response_bytes = 0

    try:
        request = urllib.request.Request(
            url,
            headers={"Accept": "application/json"},
            method="GET",
        )

        with urllib.request.urlopen(
            request,
            timeout=timeout,
        ) as response:
            status = response.status
            body = response.read()
            response_bytes = len(body)

            # Both endpoints should return JSON.
            json.loads(body.decode("utf-8"))

    except urllib.error.HTTPError as exc:
        status = exc.code
        error = str(exc)

        try:
            response_bytes = len(exc.read())
        except Exception:
            pass

    except Exception as exc:
        error = repr(exc)

    latency_ms = (
        time.perf_counter() - started
    ) * 1000

    return {
        "http_status": status,
        "latency_ms": round(latency_ms, 3),
        "response_bytes": response_bytes,
        "error": error,
        "successful": status == 200 and error is None,
    }


def main():
    parser = argparse.ArgumentParser(
        description="NIDH E3 simultaneous dashboard and ingestion test."
    )

    parser.add_argument(
        "--duration",
        type=float,
        default=600,
    )

    parser.add_argument(
        "--users",
        type=int,
        default=200,
    )

    parser.add_argument(
        "--request-interval",
        type=float,
        default=10,
    )

    parser.add_argument(
        "--timeout",
        type=float,
        default=15,
    )

    parser.add_argument(
        "--base-url",
        default="http://localhost:8000",
    )

    parser.add_argument(
        "--output-dir",
        default="artifacts/m4/e3",
    )

    args = parser.parse_args()

    if args.users != 200:
        parser.error(
            "Formal E3 requires exactly 200 virtual users"
        )

    if (
        args.duration <= 0
        or args.request_interval <= 0
        or args.timeout <= 0
    ):
        parser.error(
            "Duration, request interval and timeout "
            "must be positive"
        )

    if not E1_SCRIPT.is_file():
        parser.error(
            f"Existing E1 coordinator not found: {E1_SCRIPT}"
        )

    run_id = "E3-" + uuid4().hex[:12]

    root = Path(args.output_dir)

    if not root.is_absolute():
        root = PROJECT / root

    root = root / run_id
    root.mkdir(parents=True, exist_ok=False)

    requests_path = root / "dashboard_requests.jsonl"
    e1_console_path = root / "e1_console.txt"
    summary_path = root / "e3_summary.json"
    configuration_path = root / "configuration.json"

    summary_users = 140
    facility_users = 60

    write_json(
        configuration_path,
        {
            "run_id": run_id,
            "duration_seconds": args.duration,
            "users": args.users,
            "summary_users": summary_users,
            "facility_users": facility_users,
            "request_interval_seconds": args.request_interval,
            "request_timeout_seconds": args.timeout,
            "summary_endpoint": SUMMARY_PATH,
            "facility_endpoint": FACILITY_PATH,
            "vaccination_rate_records_per_second": 30.55,
            "sensor_rate_readings_per_second": 2.65,
            "scale_divisor": 20,
            "created_at": utc_now(),
        },
    )

    print()
    print("NIDH E3 CONCURRENT DASHBOARD EXPERIMENT")
    print("=" * 55)
    print("Run:", run_id)
    print("Virtual users:", args.users)
    print("Summary users:", summary_users)
    print("Facility users:", facility_users)
    print("Duration:", args.duration, "seconds")
    print("Request interval:", args.request_interval, "seconds")
    print("Simultaneous E1 ingestion: ENABLED")
    print("Evidence:", root)
    print()

    # Readiness checks: no writes and no load generation.
    for path in (SUMMARY_PATH, FACILITY_PATH):
        result = request_dashboard(
            args.base_url.rstrip("/") + path,
            args.timeout,
        )

        if not result["successful"]:
            raise RuntimeError(
                f"Dashboard readiness failed for {path}: "
                f"{result}"
            )

    print("Dashboard endpoints verified.")

    e1_command = [
        sys.executable,
        str(E1_SCRIPT),
        "--duration",
        str(args.duration),
        "--vaccination-rate",
        "30.55",
        "--sensor-rate",
        "2.65",
        "--vaccination-batch-size",
        "10",
        "--sensor-batch-size",
        "5",
        "--monitor-interval",
        "5",
        "--queue-monitor-interval",
        "10",
    ]

    records = []
    record_lock = threading.Lock()
    start_gate = threading.Event()
    stop_gate = threading.Event()

    started_at = utc_now()
    e1_process = None
    e1_exit_code = None

    def virtual_user(
        user_id,
        kind,
        requests_file,
        start_clock,
        deadline,
    ):
        path = (
            SUMMARY_PATH
            if kind == "summary"
            else FACILITY_PATH
        )

        url = args.base_url.rstrip("/") + path

        start_gate.wait()
        next_due = start_clock

        while not stop_gate.is_set():
            now = time.monotonic()

            if now >= deadline:
                break

            if now < next_due:
                if stop_gate.wait(
                    min(next_due - now, deadline - now)
                ):
                    break

                continue

            # Do not overlap requests from one virtual user.
            result = request_dashboard(
                url,
                args.timeout,
            )

            event = {
                "timestamp": utc_now(),
                "run_id": run_id,
                "user_id": user_id,
                "query_type": kind,
                "endpoint": path,
                "elapsed_seconds": round(
                    time.monotonic() - start_clock, 3
                ),
                **result,
            }

            with record_lock:
                records.append(event)

                requests_file.write(
                    json.dumps(
                        event,
                        separators=(",", ":"),
                    ) + "\n"
                )
                requests_file.flush()

            # Maintain the intended per-user request cadence.
            # If a request takes longer than the interval,
            # the user does not create concurrent requests.
            next_due = max(
                next_due + args.request_interval,
                time.monotonic(),
            )

    users = [
        (
            index + 1,
            "summary" if index < summary_users else "facility",
        )
        for index in range(args.users)
    ]

    # Launch the existing E1 coordinator as a child process.
    # It retains its own monitoring and reconciliation evidence.
    with (
        e1_console_path.open(
            "w",
            encoding="utf-8",
        ) as e1_console,
        requests_path.open(
            "a",
            encoding="utf-8",
        ) as requests_file,
        ThreadPoolExecutor(
            max_workers=args.users
        ) as executor,
    ):
        try:
            e1_process = subprocess.Popen(
                e1_command,
                cwd=PROJECT,
                stdout=e1_console,
                stderr=subprocess.STDOUT,
            )

            print(
                "E1 ingestion coordinator started.",
                "PID:",
                e1_process.pid,
            )

            # Start all 200 user tasks before opening the gate.
            start_clock = time.monotonic()
            deadline = start_clock + args.duration

            futures = [
                executor.submit(
                    virtual_user,
                    user_id,
                    kind,
                    requests_file,
                    start_clock,
                    deadline,
                )
                for user_id, kind in users
            ]

            start_gate.set()

            print(
                "200 dashboard virtual users started."
            )
            print(
                "Collecting concurrent dashboard "
                "and ingestion evidence..."
            )

            while time.monotonic() < deadline:
                if e1_process.poll() is not None:
                    print(
                        "WARNING: E1 coordinator exited "
                        "before the dashboard window ended."
                    )
                    break

                time.sleep(2)

        finally:
            stop_gate.set()
            start_gate.set()

            for future in futures if "futures" in locals() else []:
                future.result()

            if e1_process is not None:
                print(
                    "Waiting for E1 coordinator to finish "
                    "its in-flight requests..."
                )
                e1_exit_code = e1_process.wait()

    finished_at = utc_now()

    results = {}

    for kind in ("summary", "facility"):
        subset = [
            item
            for item in records
            if item["query_type"] == kind
        ]

        successes = [
            item
            for item in subset
            if item["successful"]
        ]

        latencies = [
            item["latency_ms"]
            for item in subset
        ]

        results[kind] = {
            "requests": len(subset),
            "successful_requests": len(successes),
            "failed_requests": len(subset) - len(successes),
            "success_rate_percent": round(
                100 * len(successes) / len(subset), 3
            ) if subset else None,
            "latency_mean_ms": (
                round(mean(latencies), 3)
                if latencies else None
            ),
            "latency_p50_ms": percentile(latencies, 50),
            "latency_p95_ms": percentile(latencies, 95),
            "latency_p99_ms": percentile(latencies, 99),
            "http_status_distribution": dict(
                Counter(
                    str(item["http_status"])
                    for item in subset
                )
            ),
        }

    total_requests = len(records)
    successful_requests = sum(
        item["successful"]
        for item in records
    )

    summary = {
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_seconds": args.duration,
        "concurrent_virtual_users_configured": args.users,
        "virtual_users_summary": summary_users,
        "virtual_users_facility": facility_users,
        "total_dashboard_requests": total_requests,
        "successful_dashboard_requests": successful_requests,
        "failed_dashboard_requests": (
            total_requests - successful_requests
        ),
        "dashboard_requests_per_second": round(
            total_requests / args.duration, 3
        ),
        "actual_summary_query_fraction": (
            round(
                results["summary"]["requests"]
                / total_requests,
                4,
            ) if total_requests else None
        ),
        "actual_facility_query_fraction": (
            round(
                results["facility"]["requests"]
                / total_requests,
                4,
            ) if total_requests else None
        ),
        "queries": results,
        "e1_coordinator_exit_code": e1_exit_code,
        "e1_console_path": str(e1_console_path),
        "dashboard_requests_log": str(requests_path),
        "limitations": [
            "200 configured virtual users do not imply "
            "200 simultaneously active TCP requests.",
            "Each user has at most one request in flight.",
            "The expected 70/30 request mix is based on "
            "140 summary users and 60 facility users; "
            "actual request counts may differ.",
            "All facility queries target F0001.",
            "Client think time is 10 seconds.",
            "HTTP request latency excludes user think time.",
            "E1 coordinator provides separate ingestion, "
            "RabbitMQ and Docker resource evidence.",
            "Acknowledged ingestion records must be "
            "reconciled after all queues drain.",
        ],
    }

    write_json(summary_path, summary)

    print()
    print("=" * 55)
    print("E3 RESULTS")
    print("=" * 55)

    print("E1 coordinator exit code:", e1_exit_code)
    print("Dashboard requests:", total_requests)
    print("Successful requests:", successful_requests)
    print(
        "Failed requests:",
        total_requests - successful_requests,
    )
    print(
        "Dashboard request rate:",
        summary["dashboard_requests_per_second"],
        "requests/s",
    )

    for kind, metrics in results.items():
        print()
        print(kind.upper())
        print("Requests:", metrics["requests"])
        print(
            "Successful:",
            metrics["successful_requests"],
        )
        print("Failed:", metrics["failed_requests"])
        print(
            "p95 HTTP latency:",
            metrics["latency_p95_ms"],
            "ms",
        )

    print()
    print("Summary:", summary_path)
    print("E1 console:", e1_console_path)
    print(
        "Database reconciliation:",
        "NOT YET PERFORMED",
    )


if __name__ == "__main__":
    main()
