"""Local audit poller, encrypted archives and status for the reporting stack."""

import argparse
import hashlib
import subprocess
import time

from cryptography import x509

from scripts.disaster_recovery import ROOT, record
from scripts.encrypted_export import expiry_plan, export, retention, vault, verify
from scripts.governed_reporting import audit, check, pg
from scripts.reporting_tls import probe


def policy_changes():
    # Persist only a fingerprint of the current grants, never credentials or SQL text.
    grants = {
        "postgres": pg(
            """SELECT r.rolname,m.rolname FROM pg_auth_members am JOIN pg_roles r ON r.oid=am.roleid
            JOIN pg_roles m ON m.oid=am.member ORDER BY 1,2""",
            tls=True,
        ),
        "superset": pg("""SELECT role_id,user_id FROM ab_user_role ORDER BY role_id,user_id""", "superset", tls=True),
        "trino": (ROOT / "docker/init_trino/rules.json").read_text(encoding="utf-8"),
    }
    for engine, grant in grants.items():
        digest = hashlib.sha256(grant.encode()).hexdigest()
        pg(
            f"""INSERT INTO governed.access_event(engine,actor,principal,resource,outcome)
            SELECT '{engine}','collector','audit','policy_digest','{digest}'
            WHERE (SELECT outcome FROM governed.access_event WHERE engine='{engine}' AND resource='policy_digest'
            ORDER BY event_id DESC LIMIT 1) IS DISTINCT FROM '{digest}'""",
            tls=True,
        )


def collect():
    version = probe()
    check(version in {"TLSv1.2", "TLSv1.3"}, "Expected TLS")
    pem = subprocess.check_output(
        ["docker", "exec", "-u", "postgres", "banking-postgres", "sh", "-ec", 'cat "$PGDATA/banking-tls/server.crt"']
    )
    cert = x509.load_pem_x509_certificate(pem)
    policy_changes()
    events = audit()
    folder = vault()
    now = time.time()
    latest = max((p.stat().st_mtime for p in folder.glob("audit-*.bdp")), default=0)
    if now - latest >= 86400:
        export("audit")
        latest = time.time()
    due = retention(folder, now)
    clear = int(
        pg(
            """SELECT count(*) FROM pg_stat_ssl s JOIN pg_stat_activity a USING(pid)
        WHERE NOT s.ssl AND a.client_addr IS NOT NULL""",
            tls=True,
        )
    )
    return dict(
        tls=int(version.replace("TLSv", "").replace(".", "")),
        expires=cert.not_valid_after_utc.timestamp(),
        events=events,
        clear=clear,
        audit_time=latest,
        audit_due=due["audit"],
        transaction_due=due["transactions"],
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("collect", "benchmark", "snapshot", "verify", "review", "prune"))
    args = parser.parse_args()
    start = time.time()
    if args.action in {"review", "prune"}:
        for path in expiry_plan(vault(), start):
            if args.action == "prune":
                path.unlink()
            print(args.action, path.name)
        return
    if args.action == "verify":
        for path in sorted(vault().glob("*.bdp")):
            with path.open("rb") as stream:
                (rows, size, _), meta = verify(stream)
            print(path.name, meta["kind"], rows, size)
        return
    if args.action == "snapshot":
        print(export("audit"))
        return
    action = "compliance" if args.action == "collect" else "encryption"
    try:
        result = collect() if args.action == "collect" else export("transactions", baseline=True)
        record(action, "docker", start, True, **result)
        print(result)
    except Exception:
        record(action, "docker", start, False)
        raise


if __name__ == "__main__":
    main()
