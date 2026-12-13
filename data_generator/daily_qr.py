"""Deterministic QR events for the demo, sent by the worker with kafka-python."""

import json
import random
import sys
from datetime import date, datetime, time, timezone

from scripts.qr_payment_producer import build_qr_event


def events(day):
    # 12:00 ICT. Replays use exactly the same keys, timestamps and payload.
    epoch = int(datetime.combine(day, time(5), timezone.utc).timestamp())
    for i in range(100):
        key = 9_000_000_000 + day.toordinal() * 100 + i
        yield key, build_qr_event(key, i + 1, rng=random.Random(key), event_ts_ms=(epoch + i) * 1000)


def publish(day):
    from kafka import KafkaProducer

    producer = KafkaProducer(bootstrap_servers="kafka:9092", acks="all")
    try:
        sends = [
            producer.send("qr.payment.events", key=str(key).encode(), value=json.dumps(value).encode())
            for key, value in events(day)
        ]
        for future in sends:
            future.get(timeout=30)
    finally:
        producer.close(timeout=15)


if __name__ == "__main__":
    publish(date.fromisoformat(sys.argv[1]))
