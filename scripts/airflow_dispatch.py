#!/usr/bin/env python3
"""Private Unix socket adapter for Spark and dbt tasks in the isolated Airflow lab."""

import json
import os
import shlex
import signal
import socket
import socketserver
import subprocess
import sys
from pathlib import Path

SPARK = "banking-spark-worker-1"
DBT = "banking-dbt"


def endpoint(name):
    if name not in (SPARK, DBT):
        raise ValueError("Unexpected lab target")
    return "/dispatch/" + name


def parse(args):
    if args[0] != "exec":
        raise ValueError("Only exec supported")
    args = args[1:]
    env = {}
    while args[0] in ("-e", "-w"):
        flag, item, *args = args
        if flag == "-e" and item in (
            "DB_PASSWORD",
            "PII_HASH_SALT",
            "SFTP_HOST",
            "SFTP_PORT",
            "SFTP_USER",
            "SFTP_PASSWORD",
        ):
            env[item] = os.environ[item]
        elif (flag, item) != ("-w", "/opt/project"):
            raise ValueError("Unsupported flag")
    if args[0] == SPARK and args[1] == "/opt/spark/bin/spark-submit":
        cores = "6" if any(item.endswith("/e2e_reconciliation.py") for item in args) else "2"
        args[2:2] = ["--conf", "spark.cores.max=" + cores]
    return args[0], args[1:], env


def command(name, argv):
    if name == SPARK and argv[0] == "/opt/spark/bin/spark-submit":
        return argv
    if name == DBT and argv[:2] == ["sh", "-lc"] and len(argv) == 3:
        parts = shlex.split(argv[2])
        if (
            len(parts) < 5
            or parts[:4] != ["cd", "/usr/src/dbt", "&&", "dbt"]
            or parts[4] not in {"deps", "test", "build", "docs"}
        ):
            raise ValueError("Unexpected dbt command")
        if parts[4] == "deps":
            # Resolve pinned packages locally on the internal Docker network.
            return ["dbt", "deps"]
        return parts[3:]
    raise ValueError("Unexpected application")


def failure_point(argv):
    # Only the isolated lab adapter serves these commands. Arm one process at a time.
    for path, event in (("/jdbc_batch.py", b"JDBC_JOB {"), ("/sync_postgres.py", b"IO_COMMIT ")):
        if any(arg.endswith(path) for arg in argv):
            marker = Path("/dispatch/fail-" + Path(path).stem)
            try:
                marker.unlink()
            except FileNotFoundError:
                return None
            return event
    return None


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        argv, env = json.loads(self.rfile.readline(65536))
        if set(env) - {"DB_PASSWORD", "PII_HASH_SALT", "SFTP_HOST", "SFTP_PORT", "SFTP_USER", "SFTP_PASSWORD"}:
            raise ValueError("Unexpected environment")
        name = self.server.name
        fault = failure_point(argv) if name == SPARK else None
        with subprocess.Popen(
            command(name, argv),
            cwd="/opt/project" if name == SPARK else "/usr/src/dbt",
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            env={**os.environ, **env},
            start_new_session=True,
        ) as proc:
            for output in proc.stdout:
                line = output
                if fault and fault in line:
                    os.killpg(proc.pid, signal.SIGKILL)
                    line = b"IO_FAULT after " + fault + b"\n"
                    fault = None
                try:
                    self.wfile.write(json.dumps({"line": line.decode(errors="replace")}).encode() + b"\n")
                except OSError:
                    # An interrupted Airflow worker must not block the application pipe.
                    for _ in proc.stdout:
                        pass
                    return
            self.wfile.write(json.dumps({"exit": proc.wait()}).encode() + b"\n")


def serve(name):
    path = Path(endpoint(name))
    if path.is_socket():
        path.unlink()
    with socketserver.ThreadingUnixStreamServer(str(path), Handler) as server:
        server.name = name
        path.chmod(0o666)
        server.serve_forever()


def submit(args):
    name, argv, env = parse(args)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.connect(endpoint(name))
        sock.sendall(json.dumps([argv, env]).encode() + b"\n")
        for raw in sock.makefile("rb"):
            item = json.loads(raw)
            if "exit" in item:
                return item["exit"]
            print(item["line"], end="", flush=True)
    raise RuntimeError("Lost lab dispatcher")


if __name__ == "__main__":
    if sys.argv[1] == "serve":
        serve(sys.argv[2])
    else:
        sys.exit(submit(sys.argv[1:]))
