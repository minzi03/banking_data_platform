from datetime import date, datetime
from unittest.mock import MagicMock, patch

import pytest

from data_generator import daily, daily_qr

DAY = date(2026, 12, 14)


def test_ict_day_and_transaction_mix():
    assert daily.bounds(DAY) == (datetime(2026, 12, 13, 17), datetime(2026, 12, 14, 17))
    assert daily.split_rows(23000) == (12000, 6000, 5000)
    for total in (10000, 20103, 30000):
        assert sum(daily.split_rows(total)) == total
    for total in (9999, 30001):
        with pytest.raises(ValueError):
            daily.split_rows(total)


def connection(*rows):
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchone.side_effect = rows
    return conn, cur


def test_committed_day_is_a_noop_and_cannot_be_resized():
    conn, cur = connection((23000,), (23000,))
    assert daily.generate(conn, DAY) is False
    with pytest.raises(ValueError, match="different"):
        daily.generate(conn, DAY, 12000)
    assert all("INSERT INTO" not in call.args[0] for call in cur.execute.call_args_list)


@pytest.mark.parametrize("latest", [None, datetime(2026, 12, 12, 16, 59), datetime(2026, 12, 13, 17)])
def test_refuse_missing_seed_gap_or_existing_day(latest):
    conn, _ = connection(None, (latest, 100000))
    with pytest.raises(ValueError, match="preceding"):
        daily.generate(conn, DAY)
    assert conn.__exit__.call_args.args[0] is ValueError


def test_pending_qr_only_marked_after_worker_success():
    conn, cur = connection((False,), (False,), (True,))
    with patch.object(daily.subprocess, "run", side_effect=[TimeoutError, None]) as run:
        with pytest.raises(TimeoutError):
            daily.publish_pending(conn, DAY, "worker")
        assert "FOR UPDATE" in cur.execute.call_args.args[0]
        daily.publish_pending(conn, DAY, "worker")
        assert "SET qr_sent=true" in cur.execute.call_args.args[0]
        daily.publish_pending(conn, DAY, "worker")
        assert run.call_count == 2
        assert run.call_args.kwargs["check"]


def test_qr_retries_are_stable_and_days_do_not_overlap():
    first = dict(daily_qr.events(DAY))
    assert len(first) == 100
    assert first == dict(daily_qr.events(DAY))
    assert first.keys().isdisjoint(dict(daily_qr.events(date(2026, 12, 15))))
    for key, value in first.items():
        assert value["payload"]["transaction_id"] == key
        assert value["payload"]["payment_channel"] == "QR"
