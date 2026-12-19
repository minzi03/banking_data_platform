"""Checks for the isolated Parquet row group comparison."""

from unittest.mock import MagicMock

import pytest

from scripts.benchmark.parquet_groups import PROPERTY, check_files, group_size


@pytest.mark.parametrize("old", [None, "67108864"])
def test_restores_property_on_failure(old):
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = [] if old is None else [(PROPERTY, old)]
    with pytest.raises(RuntimeError), group_size(spark, "lab", 16):
        raise RuntimeError("interrupted write")
    calls = [c.args[0] for c in spark.sql.call_args_list]
    assert calls[1] == f"ALTER TABLE lab SET TBLPROPERTIES ('{PROPERTY}'='16')"
    if old is None:
        assert calls[2] == f"ALTER TABLE lab UNSET TBLPROPERTIES IF EXISTS ('{PROPERTY}')"
    else:
        assert calls[2] == f"ALTER TABLE lab SET TBLPROPERTIES ('{PROPERTY}'='{old}')"


def test_must_verify_each_file():
    start = [(10, 1, 89), (11, 1, 91)]
    check_files(start, [(10, 4, 92), (11, 5, 94)])
    for result in [start, [(10, 2, 87), (11, 1, 90)], [(9, 2, 72), (12, 2, 94)], [(21, 4, 180)]]:
        with pytest.raises(ValueError):
            check_files(start, result)
