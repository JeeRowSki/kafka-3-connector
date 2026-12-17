
import json
import logging
import os
import signal
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)

GROUP_ID = os.getenv(
    "KAFKA_GROUP_ID", "cdc-consumer-group"
)

TOPICS = [
    "cdc.public.users",
    "cdc.public.orders"
]

OPERATIONS = {
    "c": "INSERT",
    "u": "UPDATE",
    "d": "DELETE",
    "r": "SNAPSHOT",
    "t": "TRUNCATE"
}

running = True


def stop_consumer(signum, frame):
    global running
    running = False


def decode_json(value):
    if value is None:
        return None

    return json.loads(value.decode("utf-8"))


def format_timestamp(timestamp):
    if timestamp is None:
        return None

    return datetime.fromtimestamp(
        timestamp / 1000,
        tz=timezone.utc
    ).isoformat()


def process_message(message):
    key = decode_json(message.key())
    value = decode_json(message.value())

    if value is None:
        event = {
            "operation": "TOMBSTONE",
            "topic": message.topic(),
            "partition": message.partition(),
            "offset": message.offset(),
            "key": key
        }
    else:
        data = value.get("payload", value)
        source = data.get("source") or {}
        operation = data.get("op")

        event = {
            "operation": OPERATIONS.get(
                operation, operation
            ),
            "topic": message.topic(),
            "partition": message.partition(),
            "offset": message.offset(),
            "database": source.get("db"),
            "schema": source.get("schema"),
            "table": source.get("table"),
            "key": key,
            "before": data.get("before"),
            "after": data.get("after"),
            "lsn": source.get("lsn"),
            "event_time": format_timestamp(
                source.get("ts_ms")
            )
        }

    print("=" * 70, flush=True)

    print(
        json.dumps(
            event,
            indent=4,
            ensure_ascii=False
        ),
        flush=True
    )


def main():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "allow.auto.create.topics": False
    })

    signal.signal(signal.SIGTERM, stop_consumer)
    signal.signal(signal.SIGINT, stop_consumer)

    consumer.subscribe(TOPICS)

    logging.info("Kafka Consumer started")
    logging.info("Bootstrap servers: %s", BOOTSTRAP_SERVERS)
    logging.info("Consumer group: %s", GROUP_ID)
    logging.info("Subscribed topics: %s", TOPICS)

    try:
        while running:
            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                logging.warning(
                    "Kafka: %s", message.error()
                )
                continue

            process_message(message)

            consumer.commit(
                message=message,
                asynchronous=False
            )

    except KafkaException:
        logging.exception("Kafka Consumer error")
        raise

    finally:
        consumer.close()
        logging.info("Kafka Consumer stopped")


if __name__ == "__main__":
    main()

