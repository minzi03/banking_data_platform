"""Provision TLS for the local PostgreSQL reporting endpoint without restarting the database."""

import argparse
import io
import subprocess
import tarfile
import time
from datetime import datetime, timedelta, timezone

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from scripts.governed_reporting import ROOT, check, pg

PUBLIC = ROOT / "docker/secrets/reporting/postgres.crt"


def identity():
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "banking-postgres")])
    now = datetime.now(timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .issuer_name(name)
        .subject_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=90))
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName(n) for n in ("localhost", "postgres", "banking-postgres")]),
            critical=False,
        )
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .sign(key, hashes.SHA256())
    )
    return {
        "server.key": key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        ),
        "server.crt": cert.public_bytes(serialization.Encoding.PEM),
    }


def stage(renew=False):
    # PGDATA is a Docker volume. Never create an unprotected host-side PEM file.
    pair = identity()
    payload = io.BytesIO()
    with tarfile.open(fileobj=payload, mode="w") as archive:
        for filename, data in pair.items():
            item = tarfile.TarInfo(filename)
            item.mtime = int(time.time())
            item.mode = 0o600
            item.size = len(data)
            archive.addfile(item, io.BytesIO(data))
    subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            "-u",
            "postgres",
            "banking-postgres",
            "sh",
            "-ec",
            'umask 077; cd "$PGDATA"; mkdir "$1"; cd "$1"; tar xf -',
            "tls",
            "banking-next" if renew else "banking-tls",
        ],
        input=payload.getvalue(),
        check=True,
    )
    return pair["server.crt"]


def publish(cert):
    PUBLIC.parent.mkdir(exist_ok=True, parents=True)
    temp = PUBLIC.with_suffix(".tmp")
    temp.write_bytes(cert)
    temp.replace(PUBLIC)


def renew_certificate(old):
    # Distribute both trust anchors before switching the live identity.
    new = stage(renew=True)
    publish(old + new)

    def switch(source, target):
        subprocess.run(
            [
                "docker",
                "exec",
                "-u",
                "postgres",
                "banking-postgres",
                "sh",
                "-ec",
                'cd "$PGDATA"; test ! -e "$2"; mv "$1" "$2"',
                "tls",
                source,
                target,
            ],
            check=True,
        )

    switch("banking-tls", "banking-previous")
    try:
        switch("banking-next", "banking-tls")
    except Exception:
        switch("banking-previous", "banking-tls")
        publish(old)
        raise
    try:
        pg("SELECT pg_reload_conf()", tls=False)
        time.sleep(2)
        check(probe() in {"TLSv1.2", "TLSv1.3"}, "New certificate not loaded")
    except Exception:
        switch("banking-tls", "banking-failed")
        switch("banking-previous", "banking-tls")
        pg("SELECT pg_reload_conf()", tls=False)
        publish(old)
        raise
    publish(new)
    for name in ("server.key", "server.crt"):
        subprocess.run(
            [
                "docker",
                "exec",
                "-u",
                "postgres",
                "banking-postgres",
                "sh",
                "-ec",
                'cd "$PGDATA/banking-previous"; unlink "$1"',
                "tls",
                name,
            ],
            check=True,
        )
    subprocess.run(
        ["docker", "exec", "-u", "postgres", "banking-postgres", "sh", "-ec", 'cd "$PGDATA"; rmdir banking-previous'],
        check=True,
    )


def probe():
    return pg("SELECT version FROM pg_stat_ssl WHERE pid=pg_backend_pid() AND ssl", tls=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--renew", action="store_true")
    args = parser.parse_args()
    settings = pg("show ssl;show ssl_cert_file;show ssl_key_file", tls=False).splitlines()
    if settings == ["off", "server.crt", "server.key"]:
        check(not args.renew, "Run setup first")
        stage()
        pg(
            """ALTER SYSTEM SET ssl_cert_file = 'banking-tls/server.crt';
              ALTER SYSTEM SET ssl_key_file = 'banking-tls/server.key';
              ALTER SYSTEM SET ssl = 'on';
              SELECT pg_reload_conf();""",
            tls=False,
        )
    else:
        check(settings == ["on", "banking-tls/server.crt", "banking-tls/server.key"], "Unmanaged server settings")
    for _ in range(10):
        if pg("show ssl", tls=False) == "on":
            break
        time.sleep(1)
    cert = subprocess.check_output(
        ["docker", "exec", "-u", "postgres", "banking-postgres", "sh", "-ec", 'cat "$PGDATA/banking-tls/server.crt"']
    )
    x509.load_pem_x509_certificate(cert)
    if args.renew:
        renew_certificate(cert)
    else:
        publish(cert)
    version = probe()
    check(version in {"TLSv1.2", "TLSv1.3"}, "TLS negotiation")
    print("Verified PostgreSQL", version)


if __name__ == "__main__":
    main()
