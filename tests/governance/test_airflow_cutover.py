"""Exercise the daily schedule boundary without requiring an Airflow installation."""

import runpy
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2]


def test_daily_start_date(monkeypatch):
    monkeypatch.setitem(sys.modules, "pendulum", SimpleNamespace(datetime=lambda *args, tz: (*args, tz)))
    start = runpy.run_path(str(ROOT / "airflow/plugins/cob_dt.py"))["daily_start_date"]
    monkeypatch.delenv("BANKING_FIRST_COB_DT", raising=False)
    assert start() == (2025, 1, 1, "Asia/Ho_Chi_Minh")
    monkeypatch.setenv("BANKING_FIRST_COB_DT", "2026-12-13")
    assert start() == (2026, 12, 13, "Asia/Ho_Chi_Minh")
    monkeypatch.setenv("BANKING_FIRST_COB_DT", "2026-02-30")
    with pytest.raises(ValueError):
        start()
