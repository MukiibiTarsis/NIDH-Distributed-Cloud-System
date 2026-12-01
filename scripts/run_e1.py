
"""NIDH Milestone 4 - E1 combined baseline coordinator.

Runs vaccination and sensor load generators concurrently.
Collects timestamped Docker resource statistics and RabbitMQ
queue-backlog statistics.

The coordinator does not modify the database or automatically
perform record-level reconciliation.

Important:
- HTTP acknowledgements are not database commits.
- RabbitMQ queue depth is not message-processing latency.
- Formal E1 requires three separate 10-minute runs.
"""

import argparse
import json
import os
import subprocess
import sys
import time

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4


PROJECT_DIR = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = Path(__file__).resolve().parent

EXPECTED_QUEUES = (
    "vaccination.q0",
    "vaccination.q1",
    "vaccination.q2",
    "sensor.readings.q",
)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def save_json(path, data):
    path.write_text(
        json.dumps(data, indent=2),
        encoding="utf-8",
    )


def append_jsonl(file, event):
    file.write(
        json.dumps(event, separators=(",", ":")) + "\n"
    )
    file.flush()
    os.fsync(file.fileno())


def find_child_summary(output_dir):
    matches = list(output_dir.glob("*/summary.json"))

    if len(matches) != 1:
        return None

    try:
        return json.loads(
            matches[0].read_text(encoding="utf-8")
        )
    except (OSError, json.JSONDecodeError):
        return None


def run_command(command, timeout):
    started = time.perf_counter()

    result = subprocess.run(
        command,
        cwd=PROJECT_DIR,
        capture_output=True,
        text=True,
        timeout=timeout,
    )

    elapsed = time.perf_counter() - started

    if result.returncode != 0:
        raise RuntimeError(
            result.stderr.strip()
            or result.stdout.strip()
            or f"Command exited with {result.returncode}"
        )

    return result.stdout, elapsed


def sample_docker_stats():
    output, query_duration = run_command(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{json .}}",
        ],
        timeout=20,
    )

    containers = []

    for line in output.splitlines():
        if line.strip():
            containers.append(json.loads(line))

    return {
        "timestamp": utc_now(),
        "query_duration_seconds": round(
            query_duration, 3
        ),
        "containers": containers,
    }


def sample_rabbitmq_queues():
    output, query_duration = run_command(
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

    for line in output.splitlines():
        fields = line.split()

        if len(fields) != 4:
            continue

        name, ready, unacked, total = fields

        if name not in EXPECTED_QUEUES:
            continue

        try:
            ready_count = int(ready)
            unacked_count = int(unacked)
            total_count = int(total)
        except ValueError:
            continue

        queues[name] = {
            "messages_ready": ready_count,
            "messages_unacknowledged": unacked_count,
            "messages": total_count,
        }

    missing = [
        name
        for name in EXPECTED_QUEUES
        if name not in queues
    ]

    vaccination_names = [
        name
        for name in EXPECTED_QUEUES
        if name.startswith("vaccination.")
    ]

    sensor_names = ["sensor.readings.q"]

    def queue_total(names, field):
        return sum(
            queues.get(name, {}).get(field, 0)
            for name in names
        )

    return {
        "timestamp": utc_now(),
        "query_duration_seconds": round(
            query_duration, 3
        ),
        "queues": queues,
        "missing_expected_queues": missing,
        "complete_queue_snapshot": len(missing) == 0,
        "vaccination": {
            "messages_ready": queue_total(
                vaccination_names,
                "messages_ready",
            ),
            "messages_unacknowledged": queue_total(
                vaccination_names,
                "messages_unacknowledged",
            ),
            "messages": queue_total(
                vaccination_names,
                "messages",
            ),
        },
        "sensor": {
            "messages_ready": queue_total(
                sensor_names,
                "messages_ready",
            ),
            "messages_unacknowledged": queue_total(
                sensor_names,
                "messages_unacknowledged",
            ),
            "messages": queue_total(
                sensor_names,
                "messages",
            ),
        },
        "all_ingestion_queues": {
            "messages_ready": queue_total(
                EXPECTED_QUEUES,
                "messages_ready",
            ),
            "messages_unacknowledged": queue_total(
                EXPECTED_QUEUES,
                "messages_unacknowledged",
            ),
            "messages": queue_total(
                EXPECTED_QUEUES,
                "messages",
            ),
        },
    }


def stop_process(process):
    if process is None:
        return

    if process.poll() is not None:
        return

    process.terminate()

    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def main():
    parser = argparse.ArgumentParser(
        description="NIDH E1 combined baseline test."
    )

    parser.add_argument(
        "--duration",
        type=float,
        default=20,
        help="Load scheduling duration in seconds.",
    )

    parser.add_argument(
        "--vaccination-rate",
        type=float,
        default=30.55,
    )

    parser.add_argument(
        "--sensor-rate",
        type=float,
        default=2.65,
    )

    parser.add_argument(
        "--vaccination-batch-size",
        type=int,
        default=10,
    )

    parser.add_argument(
        "--sensor-batch-size",
        type=int,
        default=5,
    )

    parser.add_argument(
        "--vaccination-workers",
        type=int,
        default=8,
    )

    parser.add_argument(
        "--sensor-workers",
        type=int,
        default=8,
    )

    parser.add_argument(
        "--monitor-interval",
        type=float,
        default=5,
        help="Docker statistics sampling interval.",
    )

    parser.add_argument(
        "--queue-monitor-interval",
        type=float,
        default=10,
        help="RabbitMQ queue sampling interval.",
    )

    parser.add_argument(
        "--output-dir",
        default="artifacts/m4/e1",
    )

    args = parser.parse_args()

    if (
        args.duration <= 0
        or args.vaccination_rate <= 0
        or args.sensor_rate <= 0
        or args.monitor_interval <= 0
        or args.queue_monitor_interval <= 0
    ):
        parser.error(
            "Duration, rates and monitoring intervals "
            "must be positive."
        )

    if not 1 <= args.vaccination_batch_size <= 500:
        parser.error(
            "Vaccination batch size must be 1 to 500."
        )

    if not 1 <= args.sensor_batch_size <= 500:
        parser.error(
            "Sensor batch size must be 1 to 500."
        )

    if (
        args.vaccination_workers < 1
        or args.sensor_workers < 1
    ):
        parser.error(
            "Worker counts must be positive."
        )

    run_id = "E1-" + uuid4().hex[:12]

    root = Path(args.output_dir)

    if not root.is_absolute():
        root = PROJECT_DIR / root

    run_dir = root / run_id

    run_dir.mkdir(
        parents=True,
        exist_ok=False,
    )

    vaccination_dir = run_dir / "vaccination"
    sensor_dir = run_dir / "sensor"

    vaccination_dir.mkdir()
    sensor_dir.mkdir()

    docker_stats_path = (
        run_dir / "docker_stats.jsonl"
    )

    queue_stats_path = (
        run_dir / "rabbitmq_queue_stats.jsonl"
    )

    vaccination_log = (
        run_dir / "vaccination_console.log"
    )

    sensor_log = (
        run_dir / "sensor_console.log"
    )

    summary_path = run_dir / "e1_summary.json"

    config = {
        "run_id": run_id,
        "created_at": utc_now(),
        "scale_divisor": 20,
        "duration_seconds": args.duration,
        "vaccination_rate_records_per_second": (
            args.vaccination_rate
        ),
        "sensor_rate_readings_per_second": (
            args.sensor_rate
        ),
        "vaccination_batch_size": (
            args.vaccination_batch_size
        ),
        "sensor_batch_size": (
            args.sensor_batch_size
        ),
        "vaccination_workers": (
            args.vaccination_workers
        ),
        "sensor_workers": (
            args.sensor_workers
        ),
        "docker_monitor_interval_seconds": (
            args.monitor_interval
        ),
        "queue_monitor_interval_seconds": (
            args.queue_monitor_interval
        ),
        "expected_queues": list(EXPECTED_QUEUES),
        "environment": {
            "python_version": sys.version,
            "project_directory": str(PROJECT_DIR),
        },
    }

    save_json(
        run_dir / "configuration.json",
        config,
    )

    vaccination_command = [
        sys.executable,
        str(SCRIPTS_DIR / "load_test.py"),
        "--rate",
        str(args.vaccination_rate),
        "--duration",
        str(args.duration),
        "--batch-size",
        str(args.vaccination_batch_size),
        "--workers",
        str(args.vaccination_workers),
        "--max-pending",
        str(max(32, args.vaccination_workers)),
        "--output-dir",
        str(vaccination_dir),
    ]

    sensor_command = [
        sys.executable,
        str(SCRIPTS_DIR / "sensor_load_test.py"),
        "--rate",
        str(args.sensor_rate),
        "--duration",
        str(args.duration),
        "--batch-size",
        str(args.sensor_batch_size),
        "--workers",
        str(args.sensor_workers),
        "--max-pending",
        str(max(32, args.sensor_workers)),
        "--output-dir",
        str(sensor_dir),
    ]

    print()
    print("NIDH E1 COMBINED BASELINE")
    print("=" * 48)
    print(f"Run ID: {run_id}")
    print(f"Duration: {args.duration:.1f} seconds")

    print(
        "Vaccination rate: "
        f"{args.vaccination_rate:.2f} records/s"
    )

    print(
        "Sensor rate: "
        f"{args.sensor_rate:.2f} readings/s"
    )

    print(
        "Docker sampling interval: "
        f"{args.monitor_interval:.1f} seconds"
    )

    print(
        "RabbitMQ sampling interval: "
        f"{args.queue_monitor_interval:.1f} seconds"
    )

    print(f"Evidence directory: {run_dir}")
    print()

    vaccination_process = None
    sensor_process = None

    docker_sample_count = 0
    queue_sample_count = 0

    monitoring_errors = []

    max_queue_messages = 0
    max_vaccination_queue_messages = 0
    max_sensor_queue_messages = 0

    incomplete_queue_snapshots = 0

    started_at = utc_now()
    started = time.monotonic()

    with (
        vaccination_log.open(
            "w",
            encoding="utf-8",
        ) as vaccination_output,
        sensor_log.open(
            "w",
            encoding="utf-8",
        ) as sensor_output,
        docker_stats_path.open(
            "a",
            encoding="utf-8",
        ) as docker_file,
        queue_stats_path.open(
            "a",
            encoding="utf-8",
        ) as queue_file,
    ):

        try:
            vaccination_process = subprocess.Popen(
                vaccination_command,
                cwd=PROJECT_DIR,
                stdout=vaccination_output,
                stderr=subprocess.STDOUT,
            )

            sensor_process = subprocess.Popen(
                sensor_command,
                cwd=PROJECT_DIR,
                stdout=sensor_output,
                stderr=subprocess.STDOUT,
            )

            print(
                "Vaccination and sensor generators started."
            )
            print(
                "Collecting Docker and RabbitMQ statistics..."
            )

            next_docker_sample = time.monotonic()
            next_queue_sample = time.monotonic()

            while True:
                vaccination_running = (
                    vaccination_process.poll() is None
                )

                sensor_running = (
                    sensor_process.poll() is None
                )

                if (
                    not vaccination_running
                    and not sensor_running
                ):
                    break

                now = time.monotonic()

                if now >= next_docker_sample:
                    try:
                        sample = sample_docker_stats()

                        sample["elapsed_seconds"] = round(
                            time.monotonic() - started,
                            3,
                        )

                        append_jsonl(
                            docker_file,
                            sample,
                        )

                        docker_sample_count += 1

                    except Exception as exc:
                        error = {
                            "timestamp": utc_now(),
                            "monitor": "docker",
                            "error": repr(exc),
                        }

                        monitoring_errors.append(error)

                        append_jsonl(
                            docker_file,
                            error,
                        )

                    next_docker_sample = (
                        time.monotonic()
                        + args.monitor_interval
                    )

                if (
                    time.monotonic()
                    >= next_queue_sample
                ):
                    try:
                        sample = sample_rabbitmq_queues()

                        sample["elapsed_seconds"] = round(
                            time.monotonic() - started,
                            3,
                        )

                        append_jsonl(
                            queue_file,
                            sample,
                        )

                        queue_sample_count += 1

                        if not sample[
                            "complete_queue_snapshot"
                        ]:
                            incomplete_queue_snapshots += 1

                        else:
                            max_queue_messages = max(
                                max_queue_messages,
                                sample[
                                    "all_ingestion_queues"
                                ]["messages"],
                            )

                            max_vaccination_queue_messages = max(
                                max_vaccination_queue_messages,
                                sample[
                                    "vaccination"
                                ]["messages"],
                            )

                            max_sensor_queue_messages = max(
                                max_sensor_queue_messages,
                                sample[
                                    "sensor"
                                ]["messages"],
                            )

                    except Exception as exc:
                        error = {
                            "timestamp": utc_now(),
                            "monitor": "rabbitmq",
                            "error": repr(exc),
                        }

                        monitoring_errors.append(error)

                        append_jsonl(
                            queue_file,
                            error,
                        )

                    next_queue_sample = (
                        time.monotonic()
                        + args.queue_monitor_interval
                    )

                time.sleep(0.2)

        except KeyboardInterrupt:
            print()
            print(
                "Interrupted. Stopping test generators..."
            )

            stop_process(vaccination_process)
            stop_process(sensor_process)

            print(
                "Partial experiment logs have been retained."
            )

            raise SystemExit(130)

        finally:
            stop_process(vaccination_process)
            stop_process(sensor_process)

    finished_at = utc_now()
    elapsed = time.monotonic() - started

    vaccination_summary = find_child_summary(
        vaccination_dir
    )

    sensor_summary = find_child_summary(
        sensor_dir
    )

    vaccination_exit = (
        vaccination_process.returncode
        if vaccination_process is not None
        else None
    )

    sensor_exit = (
        sensor_process.returncode
        if sensor_process is not None
        else None
    )

    successful_execution = (
        vaccination_exit == 0
        and sensor_exit == 0
        and vaccination_summary is not None
        and sensor_summary is not None
    )

    monitoring_successful = (
        docker_sample_count > 0
        and queue_sample_count > 0
        and not monitoring_errors
        and incomplete_queue_snapshots == 0
    )

    summary = {
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": finished_at,
        "total_coordinator_elapsed_seconds": round(
            elapsed, 3
        ),
        "configured_duration_seconds": (
            args.duration
        ),
        "configured_scale_divisor": 20,
        "execution_successful": successful_execution,
        "monitoring_successful": monitoring_successful,
        "vaccination_exit_code": vaccination_exit,
        "sensor_exit_code": sensor_exit,
        "docker_stats_samples": docker_sample_count,
        "rabbitmq_queue_samples": queue_sample_count,
        "incomplete_queue_snapshots": (
            incomplete_queue_snapshots
        ),
        "monitoring_errors": monitoring_errors,
        "max_observed_total_queue_messages": (
            max_queue_messages
            if queue_sample_count > incomplete_queue_snapshots
            else None
        ),
        "max_observed_vaccination_queue_messages": (
            max_vaccination_queue_messages
            if queue_sample_count > incomplete_queue_snapshots
            else None
        ),
        "max_observed_sensor_queue_messages": (
            max_sensor_queue_messages
            if queue_sample_count > incomplete_queue_snapshots
            else None
        ),
        "vaccination": vaccination_summary,
        "sensor": sensor_summary,
        "limitations": [
            "Generators start in separate processes, "
            "so exact start times can differ.",
            "Monitoring samples are snapshots; "
            "short-lived queue peaks may be missed.",
            "Docker and RabbitMQ monitoring commands "
            "introduce measurement overhead.",
            "RabbitMQ message counts represent queue "
            "backlog, not end-to-end processing latency.",
            "Queue counts are message counts, not "
            "necessarily individual record counts.",
            "HTTP acknowledgement does not imply "
            "the database has committed a record.",
            "Database reconciliation must occur "
            "after queues drain.",
            "Global phantom detection requires "
            "complete database provenance.",
            "Formal E1 requires three separate "
            "10-minute runs and variability analysis.",
        ],
    }

    save_json(summary_path, summary)

    print()
    print("=" * 48)
    print("E1 COORDINATOR RESULTS")
    print("=" * 48)

    print(
        "Execution successful: "
        f"{successful_execution}"
    )

    print(
        "Monitoring successful: "
        f"{monitoring_successful}"
    )

    print(
        "Vaccination generator exit code: "
        f"{vaccination_exit}"
    )

    print(
        "Sensor generator exit code: "
        f"{sensor_exit}"
    )

    print(
        "Docker resource samples: "
        f"{docker_sample_count}"
    )

    print(
        "RabbitMQ queue samples: "
        f"{queue_sample_count}"
    )

    print(
        "Incomplete queue snapshots: "
        f"{incomplete_queue_snapshots}"
    )

    print(
        "Monitoring errors: "
        f"{len(monitoring_errors)}"
    )

    print(
        "Maximum observed total queue messages: "
        f"{summary['max_observed_total_queue_messages']}"
    )

    if vaccination_summary is not None:
        print()
        print("VACCINATIONS")

        print(
            "Attempted: "
            f"{vaccination_summary.get('attempted_records')}"
        )

        print(
            "Acknowledged: "
            f"{vaccination_summary.get('acknowledged_records')}"
        )

        print(
            "p95 HTTP latency (ms): "
            f"{vaccination_summary.get('latency_p95_ms')}"
        )

        print(
            "HTTP error batches: "
            f"{vaccination_summary.get('http_error_batches')}"
        )

    if sensor_summary is not None:
        print()
        print("SENSORS")

        print(
            "Attempted: "
            f"{sensor_summary.get('attempted_readings')}"
        )

        print(
            "Acknowledged: "
            f"{sensor_summary.get('acknowledged_readings')}"
        )

        print(
            "p95 HTTP latency (ms): "
            f"{sensor_summary.get('latency_p95_ms')}"
        )

        print(
            "HTTP error batches: "
            f"{sensor_summary.get('http_error_batches')}"
        )

    print()
    print(f"Combined summary: {summary_path}")
    print(f"Docker statistics: {docker_stats_path}")
    print(f"RabbitMQ statistics: {queue_stats_path}")
    print(
        "Database reconciliation: NOT YET PERFORMED"
    )


if __name__ == "__main__":
    main()
