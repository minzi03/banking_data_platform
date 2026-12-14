"""Authenticated streaming exports. Each file has an independent key wrapped by Windows user DPAPI."""

import base64
import hashlib
import json
import os
import re
import struct
import subprocess
import time
from pathlib import Path
from uuid import uuid4

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from scripts.governed_reporting import TLS_ENV, check

CHUNK = 1024 * 1024
MAGIC = b"BDP1"
SQL = {
    "transactions": """SELECT json_build_array('account',a) FROM core_banking.txn_account a
    UNION ALL SELECT json_build_array('card',c) FROM card_crm.card_txn c
    UNION ALL SELECT json_build_array('online',o) FROM digital_banking.online_transaction o""",
    "audit": "SELECT row_to_json(a) FROM governed.access_event a ORDER BY event_id",
}
RETENTION = {"transactions": 7, "audit": 30}


def vault():
    return Path.home() / ".banking-data-platform" / "archives"


def dpapi(data, *, unwrap=False):
    # The key only crosses anonymous pipes. No command-line values or environment variables.
    operation = "Unprotect" if unwrap else "Protect"
    code = r"""
    $ErrorActionPreference='Stop'
    Add-Type -AssemblyName System.Security
    $data=[Convert]::FromBase64String([Console]::In.ReadToEnd())
    $result=[Security.Cryptography.ProtectedData]::OPERATION($data,[Text.Encoding]::UTF8.GetBytes('banking-export-v1'),[Security.Cryptography.DataProtectionScope]::CurrentUser)
    [Console]::Write([Convert]::ToBase64String($result))
    """.replace("OPERATION", operation)
    result = subprocess.run(
        [
            str(Path(os.environ["SYSTEMROOT"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"),
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            code,
        ],
        input=base64.b64encode(data),
        capture_output=True,
        check=False,
    )
    check(result.returncode == 0, "DPAPI operation failed. Use the original Windows account and machine.")
    return base64.b64decode(result.stdout, validate=True)


def exact(stream, n):
    data = stream.read(n)
    check(len(data) == n, "Truncated archive")
    return data


def seal(stream, out, kind, protect=dpapi):
    key = AESGCM.generate_key(bit_length=256)
    cipher = AESGCM(key)
    header = json.dumps(
        {
            "kind": kind,
            "created": int(time.time()),
            "days": RETENTION[kind],
            "wrapped": base64.b64encode(protect(key)).decode("ascii"),
        },
        sort_keys=True,
    ).encode()
    out.write(MAGIC + struct.pack(">I", len(header)) + header)
    digest = hashlib.sha256()
    rows = size = index = 0
    while True:
        data = stream.read(CHUNK)
        # A fresh key per file, monotonically increasing 96-bit nonce, authenticated EOF.
        block = cipher.encrypt(index.to_bytes(12, "big"), data, header)
        out.write(struct.pack(">I", len(block)) + block)
        if not data:
            return rows, size, digest.digest()
        index += 1
        rows += data.count(b"\n")
        size += len(data)
        digest.update(data)


def verify(stream, unprotect=None):
    check(exact(stream, 4) == MAGIC, "Archive format")
    length = struct.unpack(">I", exact(stream, 4))[0]
    check(0 < length <= 8192, "Invalid header")
    header = exact(stream, length)
    info = json.loads(header)
    blob = base64.b64decode(info["wrapped"], validate=True)
    cipher = AESGCM(unprotect(blob) if unprotect else dpapi(blob, unwrap=True))
    digest = hashlib.sha256()
    rows = size = index = 0
    while True:
        length = struct.unpack(">I", exact(stream, 4))[0]
        check(16 <= length <= CHUNK + 16, "Invalid frame")
        data = cipher.decrypt(index.to_bytes(12, "big"), exact(stream, length), header)
        if not data:
            check(not stream.read(1), "Trailing data")
            return (rows, size, digest.digest()), info
        rows += data.count(b"\n")
        size += len(data)
        digest.update(data)
        index += 1


def command(tls):
    return [
        "docker",
        "exec",
        "banking-postgres",
        "sh",
        "-ec",
        (TLS_ENV if tls else "")
        + 'exec psql -XqAt -v FETCH_COUNT=1024 -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d banking_db -c "$1"',
        "export",
    ]


def export(kind, *, baseline=False):
    folder = vault()
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / (kind + "-" + uuid4().hex + ".bdp")
    temp = target.with_suffix(".partial")
    started = time.perf_counter()
    try:
        with temp.open("xb") as out, subprocess.Popen([*command(True), SQL[kind]], stdout=subprocess.PIPE) as proc:
            try:
                stats = seal(proc.stdout, out, kind)
            finally:
                proc.stdout.close()
            check(proc.wait() == 0, "Source export failed")
            out.flush()
            os.fsync(out.fileno())
        sealed = time.perf_counter()
        with temp.open("rb") as stream:
            actual, info = verify(stream)
        check(stats == actual and info["kind"] == kind, "Authenticated readback")
        rows, size, _ = stats
        check(rows > 0, "Empty export")
        report = dict(rows=rows, size=size, encrypt=sealed - started, verify=time.perf_counter() - sealed)
        if baseline:
            check(rows == 2300000, "Expected 2.3M transactions")
            # Same TLS query and hash without file output. Compare logical counts, not unordered row hashes.
            began = time.perf_counter()
            count = total = 0
            checksum = hashlib.sha256()
            with subprocess.Popen([*command(True), SQL[kind]], stdout=subprocess.PIPE) as proc:
                while block := proc.stdout.read(CHUNK):
                    count += block.count(b"\n")
                    total += len(block)
                    checksum.update(block)
                check(proc.wait() == 0 and (count, total) == (rows, size), "Baseline export mismatch")
            report["baseline"] = time.perf_counter() - began
        temp.replace(target)
        return report
    finally:
        temp.unlink(missing_ok=True)


def retention(folder, now):
    """Conservative review queue only. Never delete a backup or source record."""
    counts = {kind: 0 for kind in RETENTION}
    for kind, days in RETENTION.items():
        for path in folder.glob(kind + "-*.bdp"):
            if path.is_file() and path.stat().st_mtime <= now - days * 86400:
                counts[kind] += 1
    return counts


def expiry_plan(folder, now):
    """Only previously verified managed archives. Always retain the latest of each type."""
    root = folder.resolve(strict=True)
    expired = []
    for kind, days in RETENTION.items():
        files = []
        for path in root.glob(kind + "-*.bdp"):
            if not re.fullmatch(kind + r"-[a-f0-9]{32}\.bdp", path.name):
                continue
            check(path.is_file() and not path.is_symlink() and path.resolve().parent == root, "Unexpected archive path")
            with path.open("rb") as stream:
                (rows, _, _), meta = verify(stream)
            check(rows > 0 and meta["kind"] == kind, "Unexpected archive")
            files.append((max(meta["created"], path.stat().st_mtime), path))
        for created, path in sorted(files)[:-1]:
            if created <= now - days * 86400 and not path.with_suffix(".hold").exists():
                expired.append(path)
    return expired
