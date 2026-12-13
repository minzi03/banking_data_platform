"""Runtime contracts for CDC recovery and observability."""

import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

from code_etl.cdc.base_job.checkpoint_guard import validate_logs
from code_etl.cdc.base_job.stream_progress import publish, record_invalid
from scripts import cdc_exporter as exporter


def test_recovery_validates_latest_topic_and_offsets():
    metadata = json.dumps({"id": str(uuid4())})
    commit = 'v1\n{"nextBatchWatermarkMs":0}'
    prefix = "v1\n{}\n"
    validate_logs(metadata, commit, prefix + '{"test":{"0":0,"1":10}}', "test")
    for body in ('{"other":{"0":10}}', '{"test":{"0":-1}}', '{"test":{}}', "{}", ""):
        with pytest.raises(ValueError):
            validate_logs(metadata, commit, prefix + body, "test")
    with pytest.raises(ValueError):
        validate_logs(metadata, "v2", prefix + '{"test":{"0":0}}', "test")


def test_progress_is_bounded_and_expires(tmp_path):
    query = SimpleNamespace(
        name="cdc_test_a",
        runId=uuid4(),
        isActive=True,
        lastProgress={"sources": [{"description": "private"}], "stateOperators": [{"memoryUsedBytes": 19}]},
    )
    record_invalid("test.a", 2)
    publish(tmp_path / "test", [query])
    content = (tmp_path / "test/status.json").read_text()
    assert "private" not in content
    now = json.loads(content)["time"]
    metrics = exporter.progress_metrics(tmp_path, ["test.a", "test.b"], now)
    assert 'cdc_dead_letter_rows_total{query="cdc_test_a"} 2' in metrics
    assert 'spark_streaming_state_bytes{query="cdc_test_a"} 19.0' in metrics
    assert 'spark_streaming_query_active{query="cdc_test_b"} 0' in metrics
    assert 'spark_streaming_query_active{query="cdc_test_a"} 1' in metrics
    assert 'spark_streaming_query_active{query="cdc_test_a"} 0' in exporter.progress_metrics(
        tmp_path, ["test.a"], now + 121
    )


def test_missing_headroom_is_not_zero():
    metrics = exporter.slot_metrics(
        [
            ("old", False, "lost", None, None, None),
            ("cdc_a", True, "extended", 400, 10, 50),
            ("cdc_b", False, "lost", None, None, None),
        ],
        "cdc_",
    )
    assert "cdc_slot_count 2" in metrics
    assert 'cdc_slot_healthy{slot="cdc_b"} 0' in metrics
    assert 'cdc_slot_healthy{slot="cdc_a"} 1' in metrics
    assert 'cdc_slot_safe_bytes{slot="cdc_a"} 50' in metrics
    assert not any('safe_bytes{slot="cdc_b"}' in line for line in metrics)


def test_collector_failure_is_not_zero_lag(tmp_path, monkeypatch):
    def unavailable(configs):
        raise TimeoutError

    monkeypatch.setattr(exporter, "kafka_metrics", unavailable)
    monkeypatch.setattr(exporter, "wal_metrics", lambda: ["cdc_slot_count 3"])
    metrics = exporter.collect([{"topic": "test.a"}], tmp_path).decode()
    assert 'cdc_collector_up{source="kafka"} 0' in metrics
    assert 'cdc_collector_up{source="postgres"} 1' in metrics
    assert "offsets_behind_latest" not in metrics
