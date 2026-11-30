
"""NIDH vaccination worker.

Consumes three RabbitMQ quorum queues, validates vaccination records,
stores outcomes in YugabyteDB, and logs basic processing metrics.
"""

import json
import logging
import time
from uuid import UUID

import psycopg

from .broker import connect as broker_connect, declare_queues, QUEUE_NAMES
from .db import connect as db_connect, init_schema
from .models import VACCINES
from .monitoring import record_success, record_failure


logging.basicConfig(level=logging.INFO)
log = logging.getLogger("nidh.worker")


def process_record(batch_id, record):
    """Store one vaccination or rejection with replay-safe outcomes."""

    rid = UUID(record["record_id"])

    for attempt in range(5):
        try:
            with db_connect() as db:
                with db.cursor() as cur:
                    cur.execute(
                        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"
                    )

                    # Skip records already processed.
                    cur.execute(
                        "SELECT status FROM ingestion_outcomes WHERE record_id=%s",
                        (rid,),
                    )

                    if cur.fetchone():
                        return

                    vaccine = record["vaccine_code"]
                    dose = record["dose_no"]

                    reason = None

                    if vaccine not in VACCINES:
                        reason = "INVALID_VACCINE"
                    elif not 1 <= dose <= 3:
                        reason = "INVALID_DOSE"

                    if reason is None:
                        cur.execute(
                            """
                            INSERT INTO vaccinations
                            (
                                record_id,
                                child_id,
                                vaccine_code,
                                dose_no,
                                district_id,
                                facility_id,
                                administered_at
                            )
                            VALUES (%s, %s, %s, %s, %s, %s, %s)
                            ON CONFLICT DO NOTHING
                            RETURNING record_id
                            """,
                            (
                                rid,
                                record["child_id"],
                                vaccine,
                                dose,
                                record["district_id"],
                                record["facility_id"],
                                record["administered_at"],
                            ),
                        )

                        status = (
                            "STORED" if cur.fetchone() else "DUPLICATE"
                        )

                        # Only new vaccinations create projection events.
                        if status == "STORED":
                            cur.execute(
                                """
                                INSERT INTO read_projection_outbox
                                (
                                    event_id,
                                    record_id,
                                    district_id,
                                    facility_id,
                                    vaccine_code,
                                    event_type
                                )
                                VALUES (%s, %s, %s, %s, %s, 'VACCINATION_STORED')
                                ON CONFLICT (event_id) DO NOTHING
                                """,
                                (
                                    rid,
                                    rid,
                                    record["district_id"],
                                    record["facility_id"],
                                    vaccine,
                                ),
                            )

                    else:
                        status = "REJECTED"

                    # Store outcome for batch status and replay protection.
                    cur.execute(
                        """
                        INSERT INTO ingestion_outcomes
                        (
                            record_id,
                            batch_id,
                            child_id,
                            vaccine_code,
                            dose_no,
                            status,
                            reason_code
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT DO NOTHING
                        """,
                        (
                            rid,
                            batch_id,
                            record["child_id"],
                            vaccine,
                            dose,
                            status,
                            reason,
                        ),
                    )

            return

        except (
            psycopg.errors.SerializationFailure,
            psycopg.errors.DeadlockDetected,
        ):
            if attempt == 4:
                raise

            time.sleep(0.05 * (2 ** attempt))


def process_batch(batch):
    """Process a batch and record its expected size."""

    records = batch["records"]

    # Reject envelopes with duplicate IDs inside the same batch.
    record_ids = [record["record_id"] for record in records]

    if len(set(record_ids)) != len(record_ids):
        raise ValueError(
            "Duplicate record_id values inside submitted batch"
        )

    # Register the batch receipt.
    with db_connect() as db:
        with db.cursor() as cur:
            cur.execute(
                """
                INSERT INTO batch_receipts
                (
                    batch_id,
                    expected_count,
                    facility_id
                )
                VALUES (%s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (
                    batch["batch_id"],
                    len(records),
                    records[0]["facility_id"],
                ),
            )

    # Process each record with transactional protection.
    for record in records:
        process_record(batch["batch_id"], record)


def main():
    """Connect to RabbitMQ and consume vaccination queues."""

    init_schema()

    while True:
        try:
            con = broker_connect()
            ch = con.channel()

            declare_queues(ch)

            # One unacknowledged batch at a time per consumer.
            ch.basic_qos(prefetch_count=1)

            def handler(channel, method, properties, body):
                start_time = time.monotonic()

                try:
                    batch = json.loads(body)

                    # Perform all database processing first.
                    process_batch(batch)

                    elapsed = time.monotonic() - start_time

                    # Acknowledge only after successful processing.
                    channel.basic_ack(
                        delivery_tag=method.delivery_tag
                    )

                    # Record batch throughput and processing latency.
                    record_success(
                        len(batch["records"]),
                        elapsed,
                    )

                except Exception:
                    record_failure()

                    log.exception(
                        "Processing failed; requeueing message"
                    )

                    channel.basic_nack(
                        delivery_tag=method.delivery_tag,
                        requeue=True,
                    )

                    time.sleep(1)

            # Subscribe to all three logical queue partitions.
            for queue in QUEUE_NAMES:
                ch.basic_consume(
                    queue=queue,
                    on_message_callback=handler,
                    auto_ack=False,
                )

            log.info("Consuming vaccination shards")

            ch.start_consuming()

        except Exception:
            log.exception("Worker reconnecting")
            time.sleep(3)


if __name__ == "__main__":
    main()
