
"""RabbitMQ publisher for synthetic temperature sensor readings.

Sensor traffic uses a separate durable quorum queue.
A successful publisher confirmation means the broker accepted
the message, not that YugabyteDB has stored its readings.
"""

import json
from uuid import uuid4

import pika

from .broker import connect


SENSOR_QUEUE = "sensor.readings.q"


def declare_sensor_queue(channel):
    """Declare an independent durable sensor quorum queue."""

    channel.queue_declare(
        queue=SENSOR_QUEUE,
        durable=True,
        arguments={
            "x-queue-type": "quorum"
        },
    )


def publish_sensor_batch(batch):
    """Publish one sensor batch with broker confirmation."""

    message_id = str(uuid4())

    connection = connect()

    try:
        channel = connection.channel()

        declare_sensor_queue(channel)

        # Require RabbitMQ publisher confirmation.
        channel.confirm_delivery()

        body = json.dumps(
            batch,
            separators=(",", ":"),
        ).encode("utf-8")

        channel.basic_publish(
            exchange="",
            routing_key=SENSOR_QUEUE,
            body=body,
            mandatory=True,
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json",
                message_id=message_id,
            ),
        )

        return message_id

    finally:
        if connection.is_open:
            connection.close()
