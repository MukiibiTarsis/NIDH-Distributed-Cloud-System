"""Publish *one* batch envelope durably. Not a distributed DB transaction."""
import hashlib
import json
import os
import time
import pika

QUEUE_NAMES = [f"vaccination.q{i}" for i in range(3)]


def connect(max_attempts=12):
    hosts = os.getenv("RABBITMQ_HOSTS", "rabbit1,rabbit2,rabbit3").split(",")
    last = None
    for attempt in range(max_attempts):
        for host in hosts:
            try:
                params = pika.ConnectionParameters(host=host.strip(), port=5672,
                    credentials=pika.PlainCredentials(os.getenv("RABBITMQ_USER", "nidh"),
                        os.getenv("RABBITMQ_PASS", "nidh_dev_only")),
                    heartbeat=60, blocked_connection_timeout=10, socket_timeout=4)
                return pika.BlockingConnection(params)
            except pika.exceptions.AMQPError as exc:
                last = exc
        time.sleep(min(1 + attempt, 5))
    raise RuntimeError(f"No RabbitMQ broker reachable: {last}")


def declare_queues(channel):
    for q in QUEUE_NAMES:
        channel.queue_declare(
            queue=q,
            durable=True,
            arguments={"x-queue-type": "quorum"}
        )


def route(batch_id):
    digest = hashlib.sha256(batch_id.encode()).digest()
    return QUEUE_NAMES[int.from_bytes(digest[:4], "big") % len(QUEUE_NAMES)]



def publish_batch(batch):
    con = connect()
    try:
        ch = con.channel()
        declare_queues(ch)
        ch.confirm_delivery()

        body = json.dumps(batch, separators=(",", ":")).encode()

        ch.basic_publish(
            exchange="",
            routing_key=route(batch["batch_id"]),
            body=body,
            mandatory=True,
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json",
                message_id=batch["batch_id"]
            )
        )

        return True

    finally:
        if con.is_open:
            con.close()
