
"""NIDH synthetic temperature sensor worker.

Consumes the dedicated RabbitMQ sensor quorum queue.
Stores sensor observations and temperature alerts in YugabyteDB.
Acknowledges messages only after successful database processing.
"""

import json
import logging
import time

import psycopg
from pydantic import ValidationError

from .broker import connect as broker_connect
from .db import connect as db_connect
from .sensor_broker import (
    SENSOR_QUEUE,
    declare_sensor_queue,
)
from .sensor_db import init_sensor_schema
from .sensor_models import SensorBatch


logging.basicConfig(level=logging.INFO)
log = logging.getLogger("nidh.sensor_worker")

# Assumed safe range for the synthetic prototype.
MIN_SAFE_TEMP_C = 2.0
MAX_SAFE_TEMP_C = 8.0


def process_sensor_batch(batch):
    """Store validated readings and alerts transactionally."""

    validated = SensorBatch.model_validate(batch)

    for attempt in range(5):
        try:
            stored = 0
            duplicates = 0
            alerts = 0

            with db_connect() as db:
                with db.cursor() as cur:
                    cur.execute(
                        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"
                    )

                    for reading in validated.readings:
                        cur.execute(
                            """
                            INSERT INTO sensor_readings
                            (
                                sensor_id,
                                facility_id,
                                reading_ts,
                                temp_c
                            )
                            VALUES (%s, %s, %s, %s)
                            ON CONFLICT DO NOTHING
                            RETURNING sensor_id
                            """,
                            (
                                reading.sensor_id,
                                reading.facility_id,
                                reading.ts,
                                reading.temp_c,
                            ),
                        )

                        inserted = cur.fetchone() is not None

                        if not inserted:
                            duplicates += 1
                            continue

                        stored += 1

                        alert_type = None

                        if reading.temp_c < MIN_SAFE_TEMP_C:
                            alert_type = "LOW_TEMPERATURE"

                        elif reading.temp_c > MAX_SAFE_TEMP_C:
                            alert_type = "HIGH_TEMPERATURE"

                        if alert_type is not None:
                            cur.execute(
                                """
                                INSERT INTO temperature_alerts
                                (
                                    sensor_id,
                                    reading_ts,
                                    facility_id,
                                    temp_c,
                                    alert_type
                                )
                                VALUES (%s, %s, %s, %s, %s)
                                ON CONFLICT DO NOTHING
                                """,
                                (
                                    reading.sensor_id,
                                    reading.ts,
                                    reading.facility_id,
                                    reading.temp_c,
                                    alert_type,
                                ),
                            )

                            alerts += 1

            return {
                "stored": stored,
                "duplicates": duplicates,
                "alerts": alerts,
            }

        except (
            psycopg.errors.SerializationFailure,
            psycopg.errors.DeadlockDetected,
        ):
            if attempt == 4:
                raise

            time.sleep(0.05 * (2 ** attempt))


def main():
    """Consume sensor batches independently of vaccinations."""

    init_sensor_schema()

    while True:
        connection = None

        try:
            connection = broker_connect()
            channel = connection.channel()

            declare_sensor_queue(channel)

            # Process only one unacknowledged batch at a time.
            channel.basic_qos(prefetch_count=1)

            def handler(ch, method, properties, body):
                try:
                    batch = json.loads(body)

                    result = process_sensor_batch(batch)

                    # RabbitMQ ACK follows the database commit.
                    ch.basic_ack(
                        delivery_tag=method.delivery_tag
                    )

                    log.info(
                        "Sensor batch processed: "
                        "stored=%s duplicates=%s alerts=%s",
                        result["stored"],
                        result["duplicates"],
                        result["alerts"],
                    )

                except (json.JSONDecodeError, ValidationError):
                    # Invalid messages must not cause an
                    # endless requeue loop.
                    log.exception(
                        "Invalid sensor message rejected"
                    )

                    ch.basic_reject(
                        delivery_tag=method.delivery_tag,
                        requeue=False,
                    )

                except Exception:
                    log.exception(
                        "Sensor processing failed; requeueing"
                    )

                    ch.basic_nack(
                        delivery_tag=method.delivery_tag,
                        requeue=True,
                    )

                    time.sleep(1)

            channel.basic_consume(
                queue=SENSOR_QUEUE,
                on_message_callback=handler,
                auto_ack=False,
            )

            log.info(
                "Consuming dedicated sensor queue: %s",
                SENSOR_QUEUE,
            )

            channel.start_consuming()

        except Exception:
            log.exception("Sensor worker reconnecting")
            time.sleep(3)

        finally:
            if connection is not None and connection.is_open:
                connection.close()


if __name__ == "__main__":
    main()
