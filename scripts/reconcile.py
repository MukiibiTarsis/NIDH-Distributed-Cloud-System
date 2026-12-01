
"""NIDH Milestone 4 - record-level reconciliation.

Compares generator sent/ACK logs with YugabyteDB data.

Usage:
    python scripts/reconcile.py --run-dir artifacts/m4/RUN_ID

Requires:
    Docker Desktop running
    NIDH Compose project available
    Existing worker and sensor_worker containers

This script performs read-only database queries.
It does not delete or modify database records.
"""

import argparse
import json
import subprocess
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parent.parent


DATABASE_QUERY = r"""
import json
import sys
from datetime import timezone
from app.db import connect

request = json.load(sys.stdin)
kind = request["kind"]
ids = request["ids"]

result = {
    "kind": kind,
    "rows": [],
    "outcomes": [],
    "duplicate_record_id_groups": 0,
    "duplicate_logical_groups": 0,
}

with connect() as db:
    with db.cursor() as cur:

        if kind == "vaccination":
            cur.execute(
                '''
                SELECT record_id::text, child_id,
                       vaccine_code, dose_no
                FROM vaccinations
                WHERE record_id = ANY(%s::uuid[])
                ''',
                (ids,),
            )
            result["rows"] = [
                {
                    "record_id": row[0],
                    "child_id": row[1],
                    "vaccine_code": row[2],
                    "dose_no": row[3],
                }
                for row in cur.fetchall()
            ]

            cur.execute(
                '''
                SELECT record_id::text, batch_id,
                       status, reason_code
                FROM ingestion_outcomes
                WHERE record_id = ANY(%s::uuid[])
                ''',
                (ids,),
            )
            result["outcomes"] = [
                {
                    "record_id": row[0],
                    "batch_id": row[1],
                    "status": row[2],
                    "reason_code": row[3],
                }
                for row in cur.fetchall()
            ]

            cur.execute(
                '''
                SELECT COUNT(*) FROM (
                    SELECT record_id
                    FROM vaccinations
                    GROUP BY record_id
                    HAVING COUNT(*) > 1
                ) AS duplicates
                '''
            )
            result["duplicate_record_id_groups"] = (
                cur.fetchone()[0]
            )

            cur.execute(
                '''
                SELECT COUNT(*) FROM (
                    SELECT child_id, vaccine_code, dose_no
                    FROM vaccinations
                    GROUP BY child_id, vaccine_code, dose_no
                    HAVING COUNT(*) > 1
                ) AS duplicates
                '''
            )
            result["duplicate_logical_groups"] = (
                cur.fetchone()[0]
            )

        else:
            # Each ID has the form SENSOR_ID|ISO_TIMESTAMP.
            # The timestamp is compared as a real timestamptz.
            pairs = [
                item.split("|", 1)
                for item in ids
            ]

            if pairs:
                sensor_ids = list({
                    pair[0] for pair in pairs
                })

                cur.execute(
                    '''
                    SELECT sensor_id, reading_ts, facility_id,
                           temp_c
                    FROM sensor_readings
                    WHERE sensor_id = ANY(%s::text[])
                    ''',
                    (sensor_ids,),
                )

                result["rows"] = [
                    {
                        "observation_id": (
                            row[0] + "|" +
                            row[1].astimezone(
                                timezone.utc
                            ).isoformat()
                        ),
                        "facility_id": row[2],
                        "temp_c": row[3],
                    }
                    for row in cur.fetchall()
                ]

            cur.execute(
                '''
                SELECT COUNT(*) FROM (
                    SELECT sensor_id, reading_ts
                    FROM sensor_readings
                    GROUP BY sensor_id, reading_ts
                    HAVING COUNT(*) > 1
                ) AS duplicates
                '''
            )
            result["duplicate_logical_groups"] = (
                cur.fetchone()[0]
            )

print(json.dumps(result, default=str))
"""


def read_jsonl(path):
    """Read one JSON object per line."""

    if not path.is_file():
        raise FileNotFoundError(
            f"Missing required log: {path}"
        )

    events = []

    with path.open(encoding="utf-8") as file:
        for number, line in enumerate(file, 1):
            if not line.strip():
                continue

            try:
                events.append(json.loads(line))
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"Invalid JSON at {path}:{number}"
                ) from exc

    return events


def normalize_timestamp(value):
    """Convert timestamps to comparable UTC strings."""

    parsed = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if parsed.tzinfo is None:
        raise ValueError(
            f"Timestamp has no timezone: {value}"
        )

    return parsed.astimezone(
        timezone.utc
    ).isoformat()


def sensor_id(reading):
    """Stable identity for one sensor observation."""

    return (
        reading["sensor_id"]
        + "|"
        + normalize_timestamp(reading["ts"])
    )


def determine_kind(run_dir, requested):
    if requested != "auto":
        return requested

    if run_dir.name.startswith("SENSOR-"):
        return "sensor"

    if run_dir.name.startswith("M4-"):
        return "vaccination"

    raise ValueError(
        "Cannot infer run type. Use --kind vaccination "
        "or --kind sensor."
    )


def collect_sent(events, kind):
    """Get all sent record IDs and batch membership."""

    ids = []
    batches = {}

    for event in events:
        batch_id = event["batch_id"]

        if batch_id in batches:
            raise ValueError(
                f"Duplicate batch entry in sent log: {batch_id}"
            )

        if kind == "vaccination":
            record_ids = event.get("record_ids")

            if record_ids is None:
                record_ids = [
                    r["record_id"]
                    for r in event["payload"]["records"]
                ]

        else:
            record_ids = [
                sensor_id(r)
                for r in event["readings"]
            ]

        batches[batch_id] = record_ids
        ids.extend(record_ids)

    return ids, batches


def collect_acknowledged(events, batches):
    """Associate successful ACKs with their original records."""

    acknowledged_ids = []
    acknowledged_batches = set()
    unmatched_acks = []
    repeated_acks = []

    for event in events:
        if not event.get("acknowledged", False):
            continue

        batch_id = event["batch_id"]

        if batch_id not in batches:
            unmatched_acks.append(batch_id)
            continue

        if batch_id in acknowledged_batches:
            repeated_acks.append(batch_id)
            continue

        acknowledged_batches.add(batch_id)
        acknowledged_ids.extend(
            batches[batch_id]
        )

    return (
        acknowledged_ids,
        acknowledged_batches,
        unmatched_acks,
        repeated_acks,
    )


def query_database(kind, ids):
    """Query YugabyteDB through an existing Docker worker."""

    service = (
        "worker"
        if kind == "vaccination"
        else "sensor_worker"
    )

    command = [
        "docker",
        "compose",
        "-f",
        str(PROJECT_DIR / "compose.yaml"),
        "exec",
        "-T",
        service,
        "python",
        "-c",
        DATABASE_QUERY,
    ]

    completed = subprocess.run(
        command,
        input=json.dumps({
            "kind": kind,
            "ids": ids,
        }),
        text=True,
        capture_output=True,
        cwd=PROJECT_DIR,
        timeout=180,
    )

    if completed.returncode != 0:
        raise RuntimeError(
            "Database query failed:\n"
            + completed.stderr
        )

    return json.loads(
        completed.stdout.strip()
    )


def main():
    parser = argparse.ArgumentParser(
        description="Reconcile one NIDH load-test run."
    )

    parser.add_argument(
        "--run-dir",
        type=Path,
        required=True,
        help="Directory containing sent.jsonl and ack.jsonl",
    )

    parser.add_argument(
        "--kind",
        choices=[
            "auto",
            "vaccination",
            "sensor",
        ],
        default="auto",
    )

    args = parser.parse_args()

    run_dir = args.run_dir.resolve()

    kind = determine_kind(
        run_dir,
        args.kind,
    )

    sent_events = read_jsonl(
        run_dir / "sent.jsonl"
    )

    ack_events = read_jsonl(
        run_dir / "ack.jsonl"
    )

    sent_ids, batches = collect_sent(
        sent_events,
        kind,
    )

    (
        ack_ids,
        acknowledged_batches,
        unmatched_acks,
        repeated_acks,
    ) = collect_acknowledged(
        ack_events,
        batches,
    )

    sent_set = set(sent_ids)
    acknowledged_set = set(ack_ids)

    # Query all submitted IDs, including ones without
    # a successful HTTP acknowledgement.
    db_result = query_database(
        kind,
        sorted(sent_set),
    )

    if kind == "vaccination":
        stored_set = {
            row["record_id"]
            for row in db_result["rows"]
        }

        outcomes = {
            row["record_id"]: row
            for row in db_result["outcomes"]
        }

        outcome_counts = Counter(
            row["status"]
            for row in db_result["outcomes"]
        )

        missing_outcomes = sorted(
            acknowledged_set - set(outcomes)
        )

        stored_outcome_ids = {
            rid
            for rid, outcome in outcomes.items()
            if outcome["status"] == "STORED"
        }

        inconsistent_stored = sorted(
            stored_outcome_ids - stored_set
        )

        ack_not_in_vaccinations = sorted(
            acknowledged_set - stored_set
        )

        # REJECTED and DUPLICATE outcomes are reported
        # separately from genuinely missing outcomes.
        report = {
            "run_id": run_dir.name,
            "kind": kind,
            "sent_records": len(sent_ids),
            "unique_sent_ids": len(sent_set),
            "acknowledged_records": len(ack_ids),
            "unique_acknowledged_ids": len(
                acknowledged_set
            ),
            "stored_vaccination_ids_from_run": len(
                sent_set & stored_set
            ),
            "processing_outcomes": dict(
                outcome_counts
            ),
            "acknowledged_missing_outcome_count": len(
                missing_outcomes
            ),
            "acknowledged_missing_outcome_ids": (
                missing_outcomes
            ),
            "stored_outcome_missing_row_count": len(
                inconsistent_stored
            ),
            "stored_outcome_missing_row_ids": (
                inconsistent_stored
            ),
            "acknowledged_without_vaccination_row_count": len(
                ack_not_in_vaccinations
            ),
            "acknowledged_without_vaccination_row_ids": (
                ack_not_in_vaccinations
            ),
            "duplicate_sent_ids": [
                rid
                for rid, count in Counter(sent_ids).items()
                if count > 1
            ],
            "database_duplicate_record_id_groups": (
                db_result["duplicate_record_id_groups"]
            ),
            "database_duplicate_logical_dose_groups": (
                db_result["duplicate_logical_groups"]
            ),
        }

    else:
        stored_set = {
            row["observation_id"]
            for row in db_result["rows"]
        }

        missing = sorted(
            acknowledged_set - stored_set
        )

        report = {
            "run_id": run_dir.name,
            "kind": kind,
            "sent_readings": len(sent_ids),
            "unique_sent_observations": len(
                sent_set
            ),
            "acknowledged_readings": len(
                ack_ids
            ),
            "unique_acknowledged_observations": len(
                acknowledged_set
            ),
            "stored_observations_from_run": len(
                sent_set & stored_set
            ),
            "acknowledged_missing_storage_count": len(
                missing
            ),
            "acknowledged_missing_storage_ids": (
                missing
            ),
            "duplicate_sent_observations": [
                rid
                for rid, count in Counter(sent_ids).items()
                if count > 1
            ],
            "database_duplicate_observation_groups": (
                db_result["duplicate_logical_groups"]
            ),
        }

    report["sent_batches"] = len(batches)
    report["acknowledged_batches"] = len(
        acknowledged_batches
    )
    report["unmatched_ack_batches"] = unmatched_acks
    report["repeated_ack_batches"] = repeated_acks

    report["limitations"] = [
        "Reconciliation is scoped to submitted IDs "
        "from this run.",
        "Historical database records are not classified "
        "as phantoms.",
        "A global phantom test requires complete sent-log "
        "provenance or an isolated baseline snapshot.",
        "A successful broker acknowledgement does not "
        "guarantee a new vaccination row if a record "
        "is rejected or deduplicated.",
        "Reconciliation should run after queues drain.",
    ]

    output_path = (
        run_dir / "reconciliation.json"
    )

    output_path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    print()
    print("NIDH RECONCILIATION")
    print("=" * 46)
    print(f"Run: {run_dir.name}")
    print(f"Type: {kind}")
    print(f"Sent IDs: {len(sent_ids)}")
    print(f"Acknowledged IDs: {len(ack_ids)}")

    if kind == "vaccination":
        print(
            "Stored vaccination IDs: "
            f"{len(sent_set & stored_set)}"
        )
        print(
            "Processing outcomes: "
            f"{dict(outcome_counts)}"
        )
        print(
            "Acknowledged without outcome: "
            f"{len(missing_outcomes)}"
        )
        print(
            "STORED outcomes missing DB row: "
            f"{len(inconsistent_stored)}"
        )
        print(
            "Acknowledged without vaccination row: "
            f"{len(ack_not_in_vaccinations)}"
        )
    else:
        print(
            "Stored observation IDs: "
            f"{len(sent_set & stored_set)}"
        )
        print(
            "Acknowledged missing storage: "
            f"{len(missing)}"
        )

    print(
        "Duplicate IDs in sent log: "
        f"{len(report.get('duplicate_sent_ids', report.get('duplicate_sent_observations', [])))}"
    )
    print(
        f"Unmatched ACK batches: {len(unmatched_acks)}"
    )
    print(
        f"Repeated ACK entries: {len(repeated_acks)}"
    )
    print(f"Report: {output_path}")

    print()
    print(
        "NOTE: Global phantom detection requires "
        "complete database provenance."
    )


if __name__ == "__main__":
    main()
