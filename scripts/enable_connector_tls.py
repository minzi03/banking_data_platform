"""Run inside airflow-scheduler on the main TLS stack after Debezium is ready."""

import os
import time

import requests

CONNECTORS = ("banking-core-banking", "banking-card-crm", "banking-digital-banking")
TLS = {"database.sslmode": "verify-full", "database.sslrootcert": "/etc/banking-ca/postgres.crt"}


def wait(url):
    for _ in range(45):
        result = requests.get(url + "/status", timeout=5)
        if result.ok:
            info = result.json()
            tasks = info.get("tasks", [])
            if info["connector"]["state"] == "RUNNING" and len(tasks) == 1 and tasks[0]["state"] == "RUNNING":
                return
        time.sleep(2)
    raise RuntimeError("Connector did not return to RUNNING")


def main():
    if os.getenv("BANK_PG_TLS") != "1":
        raise RuntimeError("Use the pg-tls overlay first")
    for name in CONNECTORS:
        url = "http://debezium:8083/connectors/" + name
        response = requests.get(url + "/config", timeout=10)
        response.raise_for_status()
        config = response.json()
        if config["database.hostname"] != "postgres" or config["database.dbname"] != "banking_db":
            raise ValueError("Unexpected target")
        if any(config.get(k) != v for k, v in TLS.items()):
            # Keep slot, publication, transformations and offsets. Use the configured service credential.
            config["database.password"] = os.environ["CDC_DB_PASSWORD"]
            result = requests.put(url + "/config", json={**config, **TLS}, timeout=30)
            result.raise_for_status()
            time.sleep(4)
        wait(url)
        print(name, "RUNNING", flush=True)


if __name__ == "__main__":
    main()
