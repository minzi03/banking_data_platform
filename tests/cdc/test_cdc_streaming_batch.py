"""A stateful Kafka frame must be materialized once and released on all paths."""

import importlib.util
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest


@pytest.fixture
def job():
    path = Path(__file__).resolve().parents[2] / "code_etl/cdc/base_job/cdc_streaming.py"
    spec = importlib.util.spec_from_file_location("cdc_streaming", path)
    job = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"pyspark": MagicMock(), "pyspark.sql": MagicMock()}):
        spec.loader.exec_module(job)
    return job


@pytest.mark.parametrize("fail", [False, True])
def test_batch_cache_lifetime(job, fail):
    frame = MagicMock()

    def write(*args):
        frame.persist.assert_called_once_with()
        frame.unpersist.assert_not_called()
        if fail:
            raise RuntimeError("sink unavailable")

    decoder = MagicMock()
    decoder.parse_events.return_value = frame
    with patch.dict(sys.modules, {"cdc_dlq": decoder}), patch.object(job, "_write_batch", side_effect=write) as sink:
        if fail:
            with pytest.raises(RuntimeError, match="sink unavailable"):
                job.process_cdc_batch(frame, 7, "target", {}, None)
        else:
            job.process_cdc_batch(frame, 7, "target", {}, None)
        sink.assert_called_once_with(frame, 7, "target", {}, None)
        frame.unpersist.assert_called_once_with()


@pytest.mark.parametrize("duplicate", [True, False])
def test_shared_driver_guards_checkpoints_and_stops_siblings(job, monkeypatch, duplicate):
    configs = [{"kafka": {"checkpoint_location": loc}} for loc in ("a", "a" if duplicate else "b")]
    monkeypatch.setattr(sys, "argv", ["job", "--config", "one", "--config", "two", "--trigger", "5 seconds"])
    session = MagicMock()
    session.streams.awaitAnyTermination.side_effect = RuntimeError("query failed")
    queries = [MagicMock(), MagicMock()]
    with (
        patch.dict(sys.modules, {"cdc_dlq": MagicMock()}),
        patch.object(job, "load_config", side_effect=configs),
        patch.object(job, "create_spark_session", return_value=session) as create,
        patch.object(job, "start_query", side_effect=queries) as start,
    ):
        if duplicate:
            with pytest.raises(SystemExit):
                job.main()
            create.assert_not_called()
            return
        with pytest.raises(RuntimeError, match="query failed"):
            job.main()
        assert [call.args[1] for call in start.call_args_list] == configs
        assert all(cfg["kafka"]["trigger_interval"] == "5 seconds" for cfg in configs)
        for query in queries:
            query.stop.assert_called_once_with()
        session.stop.assert_called_once_with()


def test_available_now_waits_for_every_source(job, monkeypatch):
    monkeypatch.setattr(sys, "argv", ["job", "--config", "a", "--config", "b", "--available-now"])
    session = MagicMock()
    queries = [MagicMock(), MagicMock()]
    with (
        patch.dict(sys.modules, {"cdc_dlq": MagicMock()}),
        patch.object(job, "load_config", side_effect=lambda path: {"kafka": {"checkpoint_location": path}}),
        patch.object(job, "create_spark_session", return_value=session),
        patch.object(job, "start_query", side_effect=queries) as start,
    ):
        job.main()
        assert all(call.kwargs["available_now"] for call in start.call_args_list)
        for query in queries:
            query.awaitTermination.assert_called_once_with()
        session.streams.awaitAnyTermination.assert_not_called()
        session.stop.assert_called_once_with()
