"""Regression tests for daily operation deadlines and atomic demo delivery."""

import json
from datetime import date, datetime, timedelta
from io import BytesIO
from unittest.mock import MagicMock

import pytest

from data_generator.settlement import publish, render
from scripts import daily_metrics as metrics
from scripts.cdc_exporter import Handler

DAY = date(2026, 12, 13)


@pytest.mark.parametrize("hour", [2, 11, 25])
def test_ict_deadline_rollover(hour):
    deadline = datetime(2026, 12, 14) + timedelta(hours=hour)
    assert metrics.due_day(deadline, hour) == DAY
    assert metrics.due_day(deadline - timedelta(seconds=1), hour) == DAY - timedelta(days=1)


def test_later_success_cannot_hide_missed_interval(monkeypatch):
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    name = "silver_all_dag"
    cur.fetchone.side_effect = [(datetime(2026, 12, 14, 8),), None, (0,), (1,), (123,)]
    cur.fetchall.side_effect = [[(name, "success", DAY + timedelta(days=1))], [(name, DAY + timedelta(days=1))]]
    monkeypatch.setattr(metrics, "connect", lambda _: conn)
    monkeypatch.setenv("BANKING_FIRST_COB_DT", DAY.isoformat())
    result = metrics.airflow_metrics()
    assert 'bank_daily_overdue{dag_id="silver_all_dag"} 1' in result
    assert 'bank_daily_overdue{dag_id="ops_serving_sync_dag"} 0' in result
    assert not any("daily_demo_source" in line for line in result)


def test_empty_settlement_rejected():
    conn = MagicMock()
    with pytest.raises(ValueError, match="No QR/POS"):
        render(conn, DAY)
    args = conn.cursor.return_value.__enter__.return_value.mogrify.call_args.args[1]
    assert args[:2] == (datetime(2026, 12, 12, 17), datetime(2026, 12, 13, 17))


def test_settlement_replay_and_conflict():
    client = MagicMock()
    client.open.side_effect = [BytesIO(b"same"), BytesIO(b"other")]
    assert not publish(client, DAY, b"same")
    with pytest.raises(ValueError, match="conflict"):
        publish(client, DAY, b"same")
    client.putfo.assert_not_called()
    client.rename.assert_not_called()


def test_sftp_partial_upload_never_reaches_final_name():
    client = MagicMock()
    client.open.side_effect = FileNotFoundError
    client.putfo.side_effect = [OSError("interrupted"), None]
    with pytest.raises(OSError, match="interrupted"):
        publish(client, DAY, b"data")
    client.rename.assert_not_called()
    temp = client.putfo.call_args.args[1]
    assert temp.endswith(".part")
    client.remove.assert_called_once_with(temp)
    assert publish(client, DAY, b"data")
    client.rename.assert_called_once_with(client.putfo.call_args.args[1], "/upload/pos_settlement_20261213.csv")


def test_alert_receiver_logs_rule_names_only(capsys):
    handler = MagicMock(path="/alerts")

    def send(name):
        body = json.dumps(
            {
                "status": "firing",
                "alerts": [{"labels": {"alertname": name}, "annotations": {"summary": "private detail"}}],
            }
        ).encode()
        handler.headers = {"Content-Length": str(len(body))}
        handler.rfile = BytesIO(body)
        Handler.do_POST(handler)

    send("DailyPipelineLate")
    handler.send_response.assert_called_once_with(204)
    assert capsys.readouterr().out.strip() == "Alertmanager firing count=1 rules=DailyPipelineLate"
    send("invalid name")
    handler.send_error.assert_called_once_with(400)
    assert not capsys.readouterr().out
