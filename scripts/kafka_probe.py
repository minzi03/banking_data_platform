"""Worker-side probes for the isolated seven-topic Kafka exercise."""

import json
import sys
import time

from scripts.kafka_ha import BOOTSTRAP, TOPICS
from scripts.qr_payment_producer import build_qr_event


def publish(ids, rate, bootstrap=BOOTSTRAP):
    from kafka import KafkaProducer

    producer = KafkaProducer(bootstrap_servers=bootstrap.split(","), acks="all", enable_idempotence=True, linger_ms=10)
    try:
        futures = []
        for index, txn_id in enumerate(ids):
            payload = build_qr_event(txn_id, 1 + index % 20)
            futures.append(
                producer.send("qr.payment.events", key=str(txn_id).encode(), value=json.dumps(payload).encode())
            )
            if rate:
                time.sleep(1 / rate)
        for future in futures:
            future.get(timeout=120)
    finally:
        producer.close(timeout=10)


def audit(starts, expected, bootstrap=BOOTSTRAP):
    from kafka import KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap.split(","), enable_auto_commit=False, group_id=None, auto_offset_reset="none"
    )
    try:
        parts = [TopicPartition(topic, 0) for topic in TOPICS]
        consumer.assign(parts)
        ends = consumer.end_offsets(parts)
        for p in parts:
            if ends[p] - starts[p.topic] != len(expected[p.topic]):
                raise ValueError("Unexpected offset window: " + p.topic)
            consumer.seek(p, starts[p.topic])
        seen = {k: [] for k in TOPICS}
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            for part, records in consumer.poll(timeout_ms=1000).items():
                for msg in records:
                    payload = json.loads(msg.value)["payload"]
                    seen[part.topic].append(int(payload[TOPICS[part.topic]]))
            if all(len(v) >= len(expected[k]) for k, v in seen.items()):
                break
        for topic, keys in seen.items():
            verify_keys(keys, expected[topic])
        print("Verified keys", sum(map(len, seen.values())), flush=True)
    finally:
        consumer.close()


def verify_keys(keys, expected):
    if not expected or len(keys) != len(expected) or len(set(keys)) != len(keys) or set(keys) != set(expected):
        raise ValueError("Missing, duplicate or unexpected event keys")


def metadata():
    from kafka.admin import KafkaAdminClient
    from kafka.errors import KafkaConnectionError, KafkaTimeoutError

    # During controller election the bootstrap response can still list the dead leader.
    deadline = time.monotonic() + 25
    while True:
        try:
            client = KafkaAdminClient(bootstrap_servers=["kafka2:9092", "kafka3:9092"], request_timeout_ms=5000)
            try:
                return client.describe_topics()
            finally:
                client.close()
        except (KafkaConnectionError, KafkaTimeoutError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.4)


if __name__ == "__main__":
    if sys.argv[1] == "metadata":
        print(json.dumps(metadata()))
    else:
        params = json.load(sys.stdin)
        {"audit": audit, "publish": publish}[sys.argv[1]](**params)
