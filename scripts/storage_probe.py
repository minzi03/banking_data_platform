"""Worker-side S3 verification for the isolated MinIO drill."""

import hashlib
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor

BUCKET = "lakehouse"


def client(host="minio", attempts=4):
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url="http://" + host + ":9000",
        config=Config(
            max_pool_connections=20,
            connect_timeout=3,
            read_timeout=90 if attempts == 1 else 30,
            retries={"total_max_attempts": attempts},
        ),
    )


def objects(s):
    return {
        obj["Key"]: obj["Size"]
        for page in s.get_paginator("list_objects_v2").paginate(Bucket=BUCKET)
        for obj in page.get("Contents", [])
    }


def read(s, key):
    return s.get_object(Bucket=BUCKET, Key=key)["Body"].read()


def verify():
    source, target = client("seed"), client()
    a, b = objects(source), objects(target)
    print("inventory", len(a), len(b), len(set(a) - set(b)), len(set(b) - set(a)), flush=True)
    if not a or a != b:
        raise ValueError("Object inventory mismatch")

    def compare(key):
        digest = hashlib.sha256(read(source, key)).digest()
        if hashlib.sha256(read(target, key)).digest() != digest:
            raise ValueError("SHA256 mismatch " + key)
        return digest

    with ThreadPoolExecutor(max_workers=12) as pool:
        hashes = pool.map(compare, sorted(a))
        fingerprint = hashlib.sha256(b"".join(hashes)).hexdigest()
    return dict(objects=len(a), size=sum(a.values()), fingerprint=fingerprint)


def throughput(label, host):
    s = client(host)
    payload = os.urandom(4 * 1024 * 1024)
    keys = [f"ha-drill/{label}/{i}" for i in range(16)]

    def put(k):
        s.put_object(Bucket=BUCKET, Key=k, Body=payload)

    def get(k):
        if read(s, k) != payload:
            raise ValueError("Readback mismatch")

    with ThreadPoolExecutor(max_workers=4) as pool:
        started = time.monotonic()
        list(pool.map(put, keys))
        middle = time.monotonic()
        list(pool.map(get, keys))
        end = time.monotonic()
    return dict(write=64 / (middle - started), read=64 / (end - middle), digest=hashlib.sha256(payload).hexdigest())


def no_quorum(digest):
    from botocore.exceptions import ClientError

    s = client("store1", 1)
    if hashlib.sha256(read(s, "ha-drill/degraded/0")).hexdigest() != digest:
        raise ValueError("Read quorum failed")
    try:
        s.put_object(Bucket=BUCKET, Key="ha-drill/must-not-exist", Body=b"rejected")
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        if (
            code not in ("XMinioWriteQuorum", "SlowDownWrite")
            or exc.response["ResponseMetadata"]["HTTPStatusCode"] != 503
        ):
            raise
        return dict(error=code)
    raise ValueError("Unexpected write success")


def check(digest, host="minio"):
    s = client(host)
    if s.list_objects_v2(Bucket=BUCKET, Prefix="ha-drill/must-not-exist")["KeyCount"]:
        raise ValueError("Unexpected partial write")
    for i in range(16):
        # Admin health can turn green before the rejoining node sees every key.
        deadline = time.monotonic() + 45
        while True:
            try:
                body = read(s, f"ha-drill/degraded/{i}")
                break
            except s.exceptions.NoSuchKey:
                if host != "store4" or time.monotonic() >= deadline:
                    raise
                time.sleep(1)
        if hashlib.sha256(body).hexdigest() != digest:
            raise ValueError("Recovered data mismatch")
    return dict(verified=16)


if __name__ == "__main__":
    handlers = {"verify": verify, "throughput": throughput, "no_quorum": no_quorum, "check": check}
    print(json.dumps(handlers[sys.argv[1]](*sys.argv[2:])))
