"""Keep CLI rows compatible with the authenticated Trino client."""

from subprocess import CompletedProcess
from unittest.mock import patch

from tests.integration.trino_client import run_trino_query


def test_cli_unquotes_each_column(monkeypatch):
    monkeypatch.setenv("BANKING_TEST_STACK", "ci")
    result = CompletedProcess([], 0, stdout='"100","100"\n"1","200"\n')
    with patch("tests.integration.trino_client.subprocess.run", return_value=result):
        assert run_trino_query("SELECT 100, 100 UNION ALL SELECT 1, 200") == ["100,100", "1,200"]
