"""Bounded local status for CDC queries. Never serialize raw source options or rows."""

import json
import os
import time
from pathlib import Path
from uuid import uuid4

# A stream has one writer. Counters reset on driver restart.
_invalid = {}


def record_invalid(topic, count):
    name = "cdc_" + topic.replace(".", "_")
    _invalid[name] = _invalid.get(name, 0) + count


def summarize(query):
    progress = query.lastProgress or {}
    sources = progress.get("sources", [])
    metrics = sources[0].get("metrics", {}) if sources else {}
    return {
        "name": query.name,
        "active": query.isActive,
        "dead_letter_rows": _invalid.get(query.name, 0),
        "run_id": str(query.runId),
        "batch": progress.get("batchId"),
        "timestamp": progress.get("timestamp"),
        "rows": progress.get("numInputRows", 0),
        "duration_ms": progress.get("durationMs", {}).get("triggerExecution", 0),
        "rows_per_second": progress.get("processedRowsPerSecond", 0),
        "offsets_behind": metrics.get("maxOffsetsBehindLatest"),
        "state_bytes": sum(s.get("memoryUsedBytes", 0) for s in progress.get("stateOperators", [])),
    }


def publish(directory, queries):
    root = Path(directory)
    root.mkdir(parents=True, exist_ok=True)
    tmp = root / f".status-{uuid4().hex}.tmp"
    try:
        tmp.write_text(json.dumps({"time": time.time(), "queries": [summarize(q) for q in queries]}), encoding="utf8")
        os.replace(tmp, root / "status.json")
    finally:
        tmp.unlink(missing_ok=True)
