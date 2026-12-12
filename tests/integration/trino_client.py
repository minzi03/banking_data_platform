"""Run the same assertions on the CI fixture or the authenticated local stack."""

import csv
import io
import os
import subprocess
from pathlib import Path


def run_trino_query(query: str, catalog: str = "iceberg", schema: str = "bronze") -> list[str]:
    target = os.environ.get("BANKING_TEST_STACK", "ci")
    if target == "full":
        import trino

        secrets = Path(__file__).resolve().parents[2] / "docker/secrets/trino"
        password = next(
            line.partition("=")[2]
            for line in (secrets / "passwords.env").read_text(encoding="utf-8").splitlines()
            if line.startswith("TRINO_PASSWORD_MANIFEST_COLLECTOR=")
        )
        user = "manifest_collector"
        with trino.dbapi.connect(
            host="localhost",
            port=8453,
            http_scheme="https",
            verify=str(secrets / "trino.pem"),
            user=user,
            auth=trino.auth.BasicAuthentication(user, password),
            catalog=catalog,
            schema=schema,
            request_timeout=60,
        ) as conn:
            rows = conn.cursor().execute(query).fetchall()
        return [",".join("" if field is None else str(field) for field in row) for row in rows]
    if target != "ci":
        raise ValueError("BANKING_TEST_STACK must be ci or full")

    cmd = ["docker", "exec", "ci-trino", "trino", f"--catalog={catalog}", f"--schema={schema}", f"--execute={query}"]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=60, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"Trino query failed: {result.stderr}")
    # CLI emits one quoted CSV field per column. Match the Python client's row format.
    return [",".join(row) for row in csv.reader(io.StringIO(result.stdout)) if row]
