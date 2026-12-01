
"""NIDH Milestone 4 - E4 controlled fault-injection experiments.

Scenarios:
    f3 - kill vaccination worker
    f1 - hard-stop YugabyteDB node yb2
    f2 - hard-stop RabbitMQ broker rabbit2

Each experiment:
    300 seconds baseline
    120 seconds fault
    300 seconds recovery observation

Runs the existing E1 ingestion coordinator throughout.
Preserves timestamped fault, queue and health evidence.

IMPORTANT:
    Execute one scenario at a time.
    Drain and reconcile the ingestion queues after each run.
"""

import argparse
import json
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4


PROJECT = Path(__file__).resolve().parent.parent
E1_SCRIPT = PROJECT / "scripts" / "run_e1.py"

BASELINE = 300
FAULT_DURATION = 120
RECOVERY = 300
TOTAL_DURATION = BASELINE + FAULT_DURATION + RECOVERY

SERVICES = {
    "f3": "worker",
    "f1": "yb2",
    "f2": "rabbit2",
}


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def save_json(path, value):
    path.write_text(
        json.dumps(value, indent=2),
        encoding="utf-8",
    )


def command(args, timeout=90):
    started = time.monotonic()

    result = subprocess.run(
        args,
        cwd=PROJECT,
        capture_output=True,
        text=True,
        timeout=timeout,
    )

    return {
        "command": args,
        "returncode": result.returncode,
        "stdout": result.stdout.strip(),
        "stderr": result.stderr.strip(),
        "duration_seconds": round(
            time.monotonic() - started, 3
        ),
    }


def queue_sample():
    result = command(
        [
            "docker", "compose", "exec", "-T",
            "rabbit1", "rabbitmqctl",
            "list_queues", "-p", "/",
            "name", "messages",
        ],
        timeout=90,
    )

    if result["returncode"] != 0:
        raise RuntimeError(
            result["stderr"] or result["stdout"]
        )

    queues = {}

    for line in result["stdout"].splitlines():
        parts = line.split()

        if len(parts) != 2:
            continue

        name, count = parts

        if (
            name.startswith("vaccination.q")
            or name == "sensor.readings.q"
        ):
            queues[name] = int(count)

    if len(queues) != 4:
        raise RuntimeError(
            f"Expected four queues, found {queues}"
        )

    return {
        "queues": queues,
        "total_messages": sum(queues.values()),
    }


def api_health():
    started = time.monotonic()

    try:
        with urllib.request.urlopen(
            "http://localhost:8000/health",
            timeout=5,
        ) as response:
            status = response.status
            response.read()

        error = None

    except Exception as exc:
        status = None
        error = repr(exc)

    return {
        "http_status": status,
        "available": status == 200,
        "error": error,
        "latency_ms": round(
            (time.monotonic() - started) * 1000, 3
        ),
    }


def append_event(file, event):
    file.write(
        json.dumps(event, separators=(",", ":")) + "\n"
    )
    file.flush()


def phase_at(elapsed):
    if elapsed < BASELINE:
        return "baseline"

    if elapsed < BASELINE + FAULT_DURATION:
        return "fault"

    return "recovery"


def main():
    parser = argparse.ArgumentParser(
        description="NIDH E4 controlled fault injection"
    )

    parser.add_argument(
        "--scenario",
        choices=tuple(SERVICES),
        default="f3",
    )

    parser.add_argument(
        "--output-dir",
        default="artifacts/m4/e4",
    )

    args = parser.parse_args()

    if not E1_SCRIPT.is_file():
        parser.error("Existing E1 coordinator is missing")

    service = SERVICES[args.scenario]

    root = Path(args.output_dir)

    if not root.is_absolute():
        root = PROJECT / root

    run_id = (
        "E4-"
        + args.scenario.upper()
        + "-"
        + uuid4().hex[:12]
    )

    root = root / run_id
    root.mkdir(parents=True, exist_ok=False)

    events_path = root / "events.jsonl"
    e1_log_path = root / "e1_console.txt"
    summary_path = root / "e4_summary.json"

    save_json(
        root / "configuration.json",
        {
            "run_id": run_id,
            "scenario": args.scenario,
            "service": service,
            "baseline_seconds": BASELINE,
            "fault_seconds": FAULT_DURATION,
            "recovery_seconds": RECOVERY,
            "total_seconds": TOTAL_DURATION,
            "scale_divisor": 20,
            "vaccination_rate": 30.55,
            "sensor_rate": 2.65,
            "created_at": timestamp(),
        },
    )

    print()
    print("NIDH E4 FAULT-INJECTION TEST")
    print("=" * 48)
    print("Run:", run_id)
    print("Scenario:", args.scenario)
    print("Affected service:", service)
    print("Baseline:", BASELINE, "seconds")
    print("Fault:", FAULT_DURATION, "seconds")
    print("Recovery observation:", RECOVERY, "seconds")
    print("Evidence:", root)

    # Require a clear starting point.
    initial = queue_sample()

    if initial["total_messages"] != 0:
        raise RuntimeError(
            "Ingestion queues are not empty. "
            "Drain previous workloads before E4."
        )

    health = api_health()

    if not health["available"]:
        raise RuntimeError(
            "API health check failed before the experiment"
        )

    running = command(
        [
            "docker", "compose", "ps",
            "--status", "running",
            "--services",
        ]
    )

    if (
        running["returncode"] != 0
        or service not in running["stdout"].splitlines()
    ):
        raise RuntimeError(
            f"Service {service} is not running"
        )

    print("Readiness checks passed.")

    e1_cmd = [
        sys.executable,
        str(E1_SCRIPT),
        "--duration", str(TOTAL_DURATION),
        "--vaccination-rate", "30.55",
        "--sensor-rate", "2.65",
        "--vaccination-batch-size", "10",
        "--sensor-batch-size", "5",
        "--monitor-interval", "5",
        "--queue-monitor-interval", "10",
    ]

    fault_cmd = [
        "docker", "compose",
        "kill", "-s", "SIGKILL", service,
    ]

    restore_cmd = [
        "docker", "compose",
        "up", "-d", "--no-build",
        "--no-deps", service,
    ]

    started_at = timestamp()
    e1_process = None

    fault_started = False
    restoration_attempted = False

    fault_result = None
    restore_result = None

    monitor_errors = 0
    samples = 0
    max_backlog = 0
    e1_exit_code = None
    experiment_error = None

    with (
        events_path.open(
            "a", encoding="utf-8"
        ) as events,
        e1_log_path.open(
            "w", encoding="utf-8"
        ) as e1_log,
    ):
        def log(event_type, **values):
            append_event(
                events,
                {
                    "timestamp": timestamp(),
                    "event": event_type,
                    **values,
                },
            )

        try:
            e1_process = subprocess.Popen(
                e1_cmd,
                cwd=PROJECT,
                stdout=e1_log,
                stderr=subprocess.STDOUT,
            )

            start = time.monotonic()
            next_sample = start

            log(
                "experiment_started",
                e1_pid=e1_process.pid,
            )

            print("E1 ingestion started.")
            print("Baseline monitoring in progress.")

            while True:
                elapsed = time.monotonic() - start

                if elapsed >= TOTAL_DURATION:
                    break

                if (
                    e1_process.poll() is not None
                    and elapsed < TOTAL_DURATION - 10
                ):
                    raise RuntimeError(
                        "E1 ingestion coordinator exited early"
                    )

                if (
                    elapsed >= BASELINE
                    and not fault_started
                ):
                    print()
                    print(
                        "Injecting fault:",
                        args.scenario,
                        service,
                    )

                    log(
                        "fault_command_started",
                        elapsed_seconds=round(elapsed, 3),
                    )

                    fault_started = True
                    fault_result = command(
                        fault_cmd, timeout=90
                    )

                    log(
                        "fault_command_completed",
                        result=fault_result,
                    )

                    if fault_result["returncode"] != 0:
                        raise RuntimeError(
                            "Fault command failed: "
                            + fault_result["stderr"]
                        )

                    print("Fault injected.")

                elapsed = time.monotonic() - start

                if (
                    elapsed >= BASELINE + FAULT_DURATION
                    and fault_started
                    and not restoration_attempted
                ):
                    print()
                    print(
                        "Restoring service:",
                        service,
                    )

                    log(
                        "restore_command_started",
                        elapsed_seconds=round(elapsed, 3),
                    )

                    restoration_attempted = True
                    restore_result = command(
                        restore_cmd, timeout=180
                    )

                    log(
                        "restore_command_completed",
                        result=restore_result,
                    )

                    if restore_result["returncode"] != 0:
                        raise RuntimeError(
                            "Service restoration failed: "
                            + restore_result["stderr"]
                        )

                    print(
                        "Restoration command completed."
                    )
                    print(
                        "Monitoring post-fault recovery."
                    )

                if time.monotonic() >= next_sample:
                    elapsed = time.monotonic() - start

                    record = {
                        "elapsed_seconds": round(
                            elapsed, 3
                        ),
                        "phase": phase_at(elapsed),
                        "api_health": api_health(),
                        "rabbitmq": None,
                    }

                    try:
                        record["rabbitmq"] = queue_sample()

                        max_backlog = max(
                            max_backlog,
                            record["rabbitmq"][
                                "total_messages"
                            ],
                        )

                    except Exception as exc:
                        monitor_errors += 1
                        record["monitor_error"] = repr(exc)

                    log("monitor_sample", **record)
                    samples += 1

                    next_sample = (
                        time.monotonic() + 10
                    )

                time.sleep(0.2)

            print()
            print(
                "Observation window complete."
            )
            print(
                "Waiting for E1 coordinator..."
            )

            e1_exit_code = e1_process.wait()

            log(
                "e1_finished",
                exit_code=e1_exit_code,
            )

        except BaseException as exc:
            experiment_error = repr(exc)

            log(
                "experiment_error",
                error=experiment_error,
            )

            print(
                "Experiment interrupted:",
                experiment_error,
            )

        finally:
            # Never knowingly leave the injected service stopped.
            if (
                fault_started
                and (
                    not restoration_attempted
                    or restore_result is None
                    or restore_result["returncode"] != 0
                )
            ):
                print(
                    "Safety restoration:",
                    service,
                )

                restore_result = command(
                    restore_cmd, timeout=180
                )

                restoration_attempted = True

                log(
                    "safety_restoration",
                    result=restore_result,
                )

            if (
                e1_process is not None
                and e1_process.poll() is None
            ):
                e1_process.terminate()

                try:
                    e1_process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    e1_process.kill()
                    e1_process.wait()

                log(
                    "e1_terminated_after_error",
                    exit_code=e1_process.returncode,
                )

    summary = {
        "run_id": run_id,
        "scenario": args.scenario,
        "affected_service": service,
        "started_at": started_at,
        "finished_at": timestamp(),
        "baseline_seconds": BASELINE,
        "fault_duration_seconds": FAULT_DURATION,
        "post_recovery_seconds": RECOVERY,
        "fault_command_result": fault_result,
        "restore_command_result": restore_result,
        "fault_injected": fault_started,
        "restoration_attempted": restoration_attempted,
        "monitor_samples": samples,
        "monitor_errors": monitor_errors,
        "max_observed_queue_messages": max_backlog,
        "e1_exit_code": e1_exit_code,
        "experiment_error": experiment_error,
        "events_file": str(events_path),
        "e1_console_file": str(e1_log_path),
        "database_reconciliation": "PENDING",
        "limitations": [
            "The health probe checks API availability, "
            "not committed database transactions.",
            "Queue samples are not exact peak backlog.",
            "A successful Docker restart command does "
            "not independently prove service recovery.",
            "Detection and recovery are inferred from "
            "sampled measurements and must be analysed.",
            "Final database integrity requires queue "
            "drainage and record-level reconciliation.",
        ],
    }

    save_json(summary_path, summary)

    print()
    print("=" * 48)
    print("E4 RESULTS")
    print("=" * 48)
    print("Scenario:", args.scenario)
    print("Fault injected:", fault_started)
    print(
        "Restoration attempted:",
        restoration_attempted,
    )
    print("E1 exit code:", e1_exit_code)
    print("Monitor samples:", samples)
    print("Monitor errors:", monitor_errors)
    print(
        "Maximum sampled queue backlog:",
        max_backlog,
    )
    print("Experiment error:", experiment_error)
    print("Summary:", summary_path)
    print(
        "Reconciliation: NOT YET PERFORMED"
    )

    if experiment_error:
        sys.exit(1)

    if e1_exit_code != 0:
        sys.exit(2)

    if (
        restore_result is None
        or restore_result["returncode"] != 0
    ):
        sys.exit(3)


if __name__ == "__main__":
    main()
