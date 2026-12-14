"""Exercise archive framing without a real Windows user or Docker daemon."""

import io
import json
import os
import runpy
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml
from cryptography import x509
from cryptography.exceptions import InvalidTag

from scripts import encrypted_export as archive
from scripts.cdc_exporter import compliance_metrics
from scripts.reporting_tls import identity

ROOT = Path(__file__).resolve().parents[2]


def encoded(data):
    buffer = io.BytesIO()
    keys = []

    def wrap(key):
        keys.append(key)
        return b"wrapped"

    stats = archive.seal(io.BytesIO(data), buffer, "transactions", wrap)
    return buffer.getvalue(), keys[0], stats


@pytest.mark.parametrize("data", [b"", b"customer\n" * 12, b"record\n" * 180000], ids=["empty", "small", "multi_chunk"])
def test_readback_and_rotation(data):
    blob, key, stats = encoded(data)
    assert key != encoded(data)[1]
    assert key not in blob and b"customer" not in blob
    actual, header = archive.verify(io.BytesIO(blob), lambda _: key)
    assert stats == actual
    assert stats[:2] == (data.count(b"\n"), len(data))
    assert header["kind"] == "transactions"


@pytest.mark.parametrize("change", ["wrong_key", "cut", "extra", "flip", "metadata", "swap"])
def test_reject_damage(change, monkeypatch):
    monkeypatch.setattr(archive, "CHUNK", 8)
    data, key, _ = encoded(b"12345678abcdefgh")
    if change == "wrong_key":
        key = os.urandom(32)
    elif change == "cut":
        data = data[:-20]
    elif change == "extra":
        data += b"x"
    elif change == "flip":
        data = data[:-1] + bytes([data[-1] ^ 1])
    elif change == "metadata":
        data = data.replace(b"transactions", b"TransactionS")
    else:
        first = 8 + int.from_bytes(data[4:8], "big")
        data = data[:first] + data[first + 28 : first + 56] + data[first : first + 28] + data[first + 56 :]
    with pytest.raises((InvalidTag, ValueError)):
        archive.verify(io.BytesIO(data), lambda _: key)


def test_retention_review_never_deletes(tmp_path):
    for name in ("transactions-a.bdp", "audit-a.bdp", "unrelated.bdp"):
        path = tmp_path / name
        path.touch()
        os.utime(path, (100, 100))
    assert archive.retention(tmp_path, 100 + 7 * 86400) == {"transactions": 1, "audit": 0}
    assert archive.retention(tmp_path, 100 + 30 * 86400) == {"transactions": 1, "audit": 1}
    assert len(list(tmp_path.iterdir())) == 3


def test_tls_identity():
    pair = identity()
    cert = x509.load_pem_x509_certificate(pair["server.crt"])
    names = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    assert "postgres" in names.get_values_for_type(x509.DNSName)
    assert (cert.not_valid_after_utc - datetime.now(timezone.utc)).days in (89, 90)
    assert not cert.extensions.get_extension_for_class(x509.BasicConstraints).value.ca
    assert "PGSSLMODE=verify-full" in archive.command(True)[-2]
    assert "FETCH_COUNT=1024" in archive.command(True)[-2]


def test_failing_measurement_never_emits_stale_values(tmp_path):
    (tmp_path / "docker-encryption.json").write_text(json.dumps(dict(ok=0, finished=42, rows=2300000)))
    assert compliance_metrics(tmp_path) == ["bank_encryption_ok 0.0", "bank_encryption_finished 42.0"]


def test_tls_overlay():
    services = yaml.safe_load((ROOT / "docker/docker-compose.pg-tls.yml").read_text(encoding="utf-8"))["services"]
    for name in ("airflow-webserver", "airflow-scheduler", "superset"):
        assert services[name]["environment"]["PGSSLMODE"] == "verify-full"
        assert services[name]["volumes"][0].endswith(":ro")
    assert "sslmode=verify-full" in services["iceberg-rest"]["environment"]["CATALOG_URI"]


def test_cdc_preview(monkeypatch, capsys):
    monkeypatch.setenv("BANK_PG_TLS", "1")
    monkeypatch.setenv("CDC_DB_PASSWORD", "test-only-marker")
    monkeypatch.setattr(sys, "argv", ["register_connectors.py", "--dry-run"])
    runpy.run_path(str(ROOT / "code_etl/cdc/register_connectors.py"))["main"]()
    preview = capsys.readouterr().out
    assert "test-only-marker" not in preview
    assert preview.count('"database.sslmode": "verify-full"') == 3


def test_expiry_protects_latest_and_holds(tmp_path, monkeypatch):
    monkeypatch.setattr(archive, "verify", lambda stream: ((1, 1, None), {"created": 10, "kind": "audit"}))
    files = []
    for i in range(3):
        path = tmp_path / f"audit-{i:032x}.bdp"
        path.touch()
        os.utime(path, (100 + i, 100 + i))
        files.append(path)
    files[0].with_suffix(".hold").touch()
    assert archive.expiry_plan(tmp_path, 40 * 86400) == [files[1]]
    assert all(path.exists() for path in files)
