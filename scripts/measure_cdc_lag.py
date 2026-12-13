"""Measure Kafka backlog against completed Spark checkpoint batches, not prefetched offsets."""

import argparse
import json
import time
from pathlib import Path
from urllib.parse import urlparse

import yaml


def committed_offsets(s3, location, topic):
    """Read the offset log for the highest *committed* single-source batch."""
    uri = urlparse(location)
    root = uri.path.strip("/")
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=uri.netloc, Prefix=f"{root}/commits/")
    ids = (obj["Key"].rsplit("/", 1)[-1] for page in pages for obj in page.get("Contents", []))
    latest = max((int(key) for key in ids if key.isdecimal()), default=None)
    if latest is None:
        return None, {}
    body = s3.get_object(Bucket=uri.netloc, Key=f"{root}/offsets/{latest}")["Body"]
    lines = body.read().decode().splitlines()
    if len(lines) != 3 or lines[0] != "v1":
        raise ValueError(f"Unexpected checkpoint format for {topic}")
    return latest, json.loads(lines[2])[topic]


def partition_lag(start, end, committed, earliest):
    if committed is None:
        if not earliest:
            return None
        committed = start
    if not start <= committed <= end:
        raise ValueError(f"Offset {committed} outside retained range [{start}, {end}]")
    return end - committed


def sample(consumer, s3, configs):
    from kafka import TopicPartition

    topics = {}
    for cfg in configs:
        topic = cfg["topic"]
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            raise RuntimeError(f"No partitions for {topic}")
        topics[topic] = [TopicPartition(topic, p) for p in sorted(partitions)]
    offsets = {cfg["topic"]: committed_offsets(s3, cfg["checkpoint_location"], cfg["topic"]) for cfg in configs}
    parts = [p for group in topics.values() for p in group]
    starts = consumer.beginning_offsets(parts)
    ends = consumer.end_offsets(parts)
    rows = {}
    for cfg in configs:
        topic = cfg["topic"]
        batch, committed = offsets[topic]
        lag = []
        for p in topics[topic]:
            pos = committed.get(str(p.partition))
            lag.append(partition_lag(starts[p], ends[p], pos, cfg.get("starting_offsets") == "earliest"))
        rows[topic] = {
            "batch": batch,
            "end": sum(ends[p] for p in topics[topic]),
            "lag": None if None in lag else sum(lag),
        }
    return rows


def readiness_errors(rows, minimum_ends, require_drained):
    """A quiet broker can precede a delayed connector. Check ingress separately."""
    errors = []
    for topic, minimum in minimum_ends.items():
        if topic not in rows or rows[topic]["end"] < minimum:
            errors.append(f"{topic}: expected end offset sum >= {minimum}")
    if require_drained:
        errors.extend(f"{name}: lag={row['lag']}" for name, row in rows.items() if row["lag"] != 0)
    return errors


def main():
    import boto3
    from kafka import KafkaConsumer

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--endpoint", default="http://minio:9000")
    parser.add_argument("--interval", type=float, default=0, help="Seconds between samples, zero for one sample")
    parser.add_argument("--configs", type=Path, default=Path("code_etl/cdc/config"))
    parser.add_argument(
        "--min-end",
        action="append",
        default=[],
        metavar="TOPIC=OFFSET",
        help="Require a minimum Kafka end offset sum, repeat for multiple topics",
    )
    parser.add_argument("--require-drained", action="store_true", help="Reject unknown or nonzero checkpoint lag")
    parser.add_argument("--timeout", type=float, default=0, help="Seconds to wait for the requested conditions")
    args = parser.parse_args()
    targets = {}
    for entry in args.min_end:
        name, _, value = entry.rpartition("=")
        if not name or not value.isdecimal() or name in targets:
            parser.error("Expected distinct TOPIC=OFFSET values with nonnegative offsets")
        targets[name] = int(value)
    gated = bool(targets or args.require_drained)
    if args.timeout < 0 or (args.timeout and not gated) or args.interval < 0:
        parser.error("Use nonnegative intervals and specify a condition for --timeout")
    configs = [yaml.safe_load(p.read_text(encoding="utf-8"))["kafka"] for p in sorted(args.configs.glob("cdc_*.yml"))]
    if not configs or len(configs) != len({cfg["topic"] for cfg in configs}):
        parser.error("Expected a nonempty set of distinct CDC topics")
    if targets.keys() - {cfg["topic"] for cfg in configs}:
        parser.error("Requested topic is not configured")
    s3 = boto3.client("s3", endpoint_url=args.endpoint)
    consumer = KafkaConsumer(bootstrap_servers=args.bootstrap, enable_auto_commit=False, group_id=None)
    try:
        deadline = time.monotonic() + args.timeout
        while True:
            rows = sample(consumer, s3, configs)
            print(json.dumps({"time": round(time.time(), 3), "streams": rows}), flush=True)
            if gated:
                errors = readiness_errors(rows, targets, args.require_drained)
                if not errors:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise SystemExit("; ".join(errors))
                time.sleep(min(args.interval or 5, remaining))
            elif args.interval:
                time.sleep(args.interval)
            else:
                break
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
