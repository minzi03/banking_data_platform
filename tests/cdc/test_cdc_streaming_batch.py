"""A stateful Kafka frame must be materialized once and released on all paths."""

import importlib.util
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest


@pytest.mark.parametrize("fail", [False, True])
def test_batch_cache_lifetime(fail):
    path = Path(__file__).resolve().parents[2] / "code_etl/cdc/base_job/cdc_streaming.py"
    spec = importlib.util.spec_from_file_location("cdc_streaming", path)
    job = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"pyspark": MagicMock(), "pyspark.sql": MagicMock()}):
        spec.loader.exec_module(job)

    frame = MagicMock()

    def write(*args):
        frame.persist.assert_called_once_with()
        frame.unpersist.assert_not_called()
        if fail:
            raise RuntimeError("sink unavailable")

    with patch.object(job, "_write_batch", side_effect=write) as sink:
        if fail:
            with pytest.raises(RuntimeError, match="sink unavailable"):
                job.process_cdc_batch(frame, 7, "target", {}, None)
        else:
            job.process_cdc_batch(frame, 7, "target", {}, None)
        sink.assert_called_once_with(frame, 7, "target", {}, None)
        frame.unpersist.assert_called_once_with()
