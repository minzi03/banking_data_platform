"""Check Kafka backlog accounting without a broker or a live S3 bucket."""

from io import BytesIO
from unittest.mock import MagicMock

import pytest

from scripts.measure_cdc_lag import committed_offsets, partition_lag, readiness_errors


def test_checkpoint_reads_last_commit_not_latest_planned_offset():
    s3 = MagicMock()
    s3.get_paginator.return_value.paginate.return_value = [
        {"Contents": [{"Key": "test/commits/10"}]},
        {"Contents": [{"Key": "test/commits/9"}, {"Key": "test/commits/.11.tmp"}]},
    ]
    s3.get_object.return_value = {"Body": BytesIO(b'v1\n{}\n{"topic":{"0":17,"1":22}}')}
    assert committed_offsets(s3, "s3a://bucket/test/", "topic") == (10, {"0": 17, "1": 22})
    s3.get_object.assert_called_once_with(Bucket="bucket", Key="test/offsets/10")


def test_no_commit_does_not_claim_latest_has_caught_up():
    assert committed_offsets(MagicMock(), "s3a://bucket/test", "topic") == (None, {})
    assert partition_lag(7, 20, None, earliest=False) is None
    assert partition_lag(7, 20, None, earliest=True) == 13


def test_partition_lag_is_next_offset_distance():
    assert partition_lag(1, 90, 70, earliest=True) == 20
    assert partition_lag(1, 90, 90, earliest=False) == 0


@pytest.mark.parametrize("position", [2, 100])
def test_outside_retention_is_not_reported_as_zero(position):
    with pytest.raises(ValueError, match="outside retained range"):
        partition_lag(5, 90, position, earliest=True)


def test_zero_lag_before_connector_publishes_is_not_ready():
    rows = {"a": {"end": 12, "lag": 0}}
    assert readiness_errors(rows, {"a": 13}, True)
    assert readiness_errors(rows, {"missing": 13}, False)
    rows["a"].update(end=13, lag=1)
    assert not readiness_errors(rows, {"a": 13}, False)
    assert readiness_errors(rows, {"a": 13}, True)
    rows["a"]["lag"] = None
    assert readiness_errors(rows, {}, True)
    rows["a"]["lag"] = 0
    assert not readiness_errors(rows, {"a": 13}, True)
