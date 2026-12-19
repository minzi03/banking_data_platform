"""Two schedulers and two Celery workers on an isolated, restored Airflow metadata database."""

import argparse
import copy
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date

from scripts.disaster_recovery import METRICS, ROOT, atomic, docker, inventory, record, wait_ready
from scripts.dr_stack import start
from scripts.dr_validate import require, sql, validate_data

DAY = "2026-12-13"
BRONZE = ("bronze_core_banking_dag", "bronze_card_crm_dag", "bronze_digital_banking_dag", "bronze_sftp_files_dag")
STAGES = [BRONZE, ("silver_all_dag",), ("gold_all_dag",), ("dbt_serving_publish",), ("ops_serving_sync_dag",)]
APPS = ["sched1", "sched2", "worker1", "worker2", "web1", "web2"]


def project(name):
    if not re.fullmatch(r"bankdrair[a-z0-9]{2,12}", name):
        raise ValueError("Use a dedicated bankdrair... restore")
    return name


def bind(source, target):
    return dict(type="bind", source=(ROOT / source).as_posix(), target=target, read_only=True)


def configure(
    cfg, *, batched=False, io_batched=False, compact=False, serving_tuned=False, gold_tuned=False, summary_cache=False
):
    services = cfg["services"]
    p = project(services["postgres"]["container_name"].removesuffix("-postgres"))
    if compact:
        worker = services["spark-worker-1"]
        worker.update(mem_limit=6144 * 1024**2, memswap_limit=6144 * 1024**2)
        worker["environment"].update(SPARK_WORKER_MEMORY="4g", SPARK_WORKER_CORES="4")
    cfg["volumes"]["dispatch"] = {}
    shared = dict(type="volume", source="dispatch", target="/dispatch")

    def add(name, s):
        s.update(container_name=p + "-" + name, hostname=name, networks={"isolated": {"aliases": [name]}})
        services[name] = s

    add(
        "redis",
        dict(
            image="public.ecr.aws/docker/library/redis:7.4-alpine",
            command=["redis-server", "--appendonly", "yes", "--appendfsync", "everysec"],
            healthcheck={"test": ["CMD", "redis-cli", "ping"], "interval": "3s", "retries": 10},
        ),
    )
    add("gateway", dict(image="nginx:1.28-alpine", volumes=[bind("docker/airflow-ha.conf", "/etc/nginx/nginx.conf")]))
    for name in ("spark-worker-1", "dbt"):
        s = services[name]
        s["volumes"].extend([shared, bind("scripts/airflow_dispatch.py", "/adapter.py")])
        if name == "dbt":
            next(m for m in s["volumes"] if m["target"] == "/usr/src/dbt")["target"] = "/source"
            s["command"] = [
                "sh",
                "-ec",
                "cp -r /source/models /source/tests /source/macros /source/profiles.yml /source/dbt_project.yml .; mkdir -p /tmp/deps; cp -r /source/dbt_packages/* /tmp/deps/; printf 'packages: []' > /tmp/deps/codegen/packages.yml; printf 'packages:\\n  - local: /tmp/deps/dbt_utils\\n  - local: /tmp/deps/codegen\\n  - local: /tmp/deps/dbt_date\\n' > packages.yml; exec python /adapter.py serve banking-dbt",
            ]
    for name in APPS:
        s = copy.deepcopy(services["airflow-webserver" if name.startswith("web") else "airflow-scheduler"])
        env = s["environment"]
        env["BANK_SPARK_GOLD_SUMMARIES"] = "1" if summary_cache else "0"
        env["BANK_SPARK_GOLD_TUNED"] = "1" if gold_tuned else "0"
        env["BANK_SPARK_SERVING_TUNED"] = "1" if serving_tuned else "0"
        env["BANK_SPARK_COMPACT"] = "1" if compact else "0"
        env["BANK_IO_BATCHED"] = "1" if io_batched else "0"
        env["BANK_ETL_BATCHED"] = "1" if batched else "0"
        env.update(
            AIRFLOW__CORE__EXECUTOR="CeleryExecutor",
            AIRFLOW__CELERY__BROKER_URL="redis://redis:6379/0",
            AIRFLOW__CELERY__RESULT_BACKEND="db+" + env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"].replace("+psycopg2", ""),
            AIRFLOW__CELERY__WORKER_CONCURRENCY="2",
            AIRFLOW__CELERY__WORKER_PREFETCH_MULTIPLIER="1",
            AIRFLOW__SCHEDULER__USE_JOB_SCHEDULE="false",
            AIRFLOW__CORE__PARALLELISM="4",
            AIRFLOW__LOGGING__REMOTE_LOGGING="false",
            AIRFLOW__LOGGING__DELETE_LOCAL_LOGS="false",
            AIRFLOW__SCHEDULER__SCHEDULER_ZOMBIE_TASK_THRESHOLD="35",
            AIRFLOW__SCHEDULER__ZOMBIE_DETECTION_INTERVAL="5",
            AIRFLOW__SCHEDULER__ORPHANED_TASKS_CHECK_INTERVAL="10",
            AIRFLOW__SCHEDULER__SCHEDULER_HEALTH_CHECK_THRESHOLD="25",
            AIRFLOW__SCHEDULER__TASK_QUEUED_TIMEOUT="90",
            AIRFLOW__SCHEDULER__TASK_QUEUED_TIMEOUT_CHECK_INTERVAL="10",
            AIRFLOW__SCHEDULER__MIN_FILE_PROCESS_INTERVAL="90",
            AIRFLOW__CELERY_BROKER_TRANSPORT_OPTIONS__VISIBILITY_TIMEOUT="3600",
            AIRFLOW__CORE__HOSTNAME_CALLABLE="socket.gethostname",
        )
        s["volumes"].append(bind("scripts/airflow_probe.py", "/opt/airflow/dags/airflow_lab_probe.py"))
        env["AIRFLOW__CORE__DAGS_FOLDER"] = "/opt/airflow/dags"
        s["volumes"].append(bind("code_etl", "/opt/code_etl"))
        for folder in ("bronze", "silver", "gold", "ops", "cdc", "dbt", "data_quality"):
            s["volumes"].append(bind("airflow/dags/" + folder, "/opt/airflow/dags/" + folder))
        if name.startswith("worker"):
            s.pop("healthcheck", None)
            s["command"] = ["airflow", "celery", "worker", "--queues", "default," + name]
            s["mem_limit"] = 2000000000
            s["volumes"].extend([shared, bind("scripts/airflow_dispatch.py", "/usr/bin/docker")])
        if name.startswith("sched"):
            s["healthcheck"]["test"] = ["CMD-SHELL", "airflow jobs check --job-type SchedulerJob --hostname " + name]
        add(name, s)


def setup(p, *, batched=False, io_batched=False, compact=False):
    project(p)
    require(
        not inventory(p)
        and not any((METRICS / f"{p}-{part}.json").exists() for part in ("outages", "probes", "airflowha")),
        "fresh restore",
    )
    for package in ("dbt_utils", "codegen", "dbt_date"):
        require((ROOT / "dbt/dbt_packages" / package / "dbt_project.yml").is_file(), "local package " + package)
    restore_ids = {
        docker("volume", "inspect", "-f", '{{index .Labels "bankdr.restore"}}', p + "_" + v)
        for v in ["postgres-data", "minio-data", "airflow-logs", "sftp-upload"]
    }
    require(len(restore_ids) == 1 and bool(re.fullmatch("[a-f0-9]{32}", restore_ids.pop())), "matched backup volumes")
    start(p, ["postgres", "minio", "spark-master", "sftp", "iceberg-rest", "trino"])
    services(p, batched=batched, io_batched=io_batched, compact=compact)


def services(
    p,
    *,
    batched=False,
    io_batched=False,
    compact=False,
    accounts=1200000,
    serving_tuned=False,
    gold_tuned=False,
    summary_cache=False,
):
    project(p)
    require(
        sql(p, "airflow", "select count(*) from dag_run where state in ('queued','running')") == "0", "idle metadata"
    )
    require(
        sql(p, "banking_db", "select count(*) from core_banking.txn_account") == str(accounts),
        "restored account transactions",
    )
    sql(p, "airflow", "update dag set is_paused=true; update slot_pool set slots=4 where pool='default_pool';")
    if summary_cache:
        require(gold_tuned, "summary cache requires tuned Gold")
    if gold_tuned:
        require(serving_tuned and compact, "tuned Gold requires the compact Serving profile")
    if serving_tuned:
        require(compact, "tuned Serving requires compact mode")
    if compact:
        require(batched and io_batched, "compact grouped DAGs")
        sql(
            p,
            "airflow",
            """insert into slot_pool(pool,slots,description,include_deferred)
            values ('bank_spark_batch',2,'Shared Spark worker memory budget',false)
            on conflict (pool) do update set slots=excluded.slots""",
        )
    start(p, ["spark-worker-1", "dbt", "redis"], configure=lambda cfg: configure(cfg, compact=compact))
    docker("exec", "-d", p + "-spark-worker-1", "python3", "/adapter.py", "serve", "banking-spark-worker-1")
    start(
        p,
        APPS,
        configure=lambda cfg: configure(
            cfg,
            batched=batched,
            io_batched=io_batched,
            compact=compact,
            serving_tuned=serving_tuned,
            gold_tuned=gold_tuned,
            summary_cache=summary_cache,
        ),
    )
    start(p, ["gateway"], configure=configure)
    until(lambda: heartbeat(p) and health(p), "HA processes ready")
    until(lambda: metadata(p, "select count(*) from import_error") == "0", "DAG imports")
    for name in ("worker1", "worker2"):
        docker(
            "exec",
            p + "-" + name,
            "sh",
            "-ec",
            "test -x /usr/bin/docker && test -S /dispatch/banking-dbt && test -S /dispatch/banking-spark-worker-1",
        )


def metadata(p, q):
    return sql(project(p), "airflow", q)


def trigger(p, dags, run, *, day=DAY, backfill=None, full_sync=False):
    if not re.fullmatch(r"ha_[a-z0-9_]+", run) or not set(dags).issubset(
        {d for group in STAGES for d in group} | {"air_ha_probe", "cdc_consolidation_pipeline"}
    ):
        raise ValueError("Unexpected trigger")
    conf = {"cob_dt": date.fromisoformat(day).isoformat(), "full_reconciliation": True}
    if full_sync:
        conf["full_sync"] = True
    if backfill:
        conf["backfill_from"] = date.fromisoformat(backfill).isoformat()
    names = ",".join("'" + d + "'" for d in dags)
    metadata(p, f"UPDATE dag SET is_paused=false WHERE dag_id IN ({names})")
    code = f"""from airflow.api.common.trigger_dag import trigger_dag
for dag in {list(dags)!r}:
    trigger_dag(dag,run_id='{run}',conf={conf!r})
"""
    docker("exec", p + "-web2", "python", "-c", code)


def stage(p, dags, run, timeout=3600):
    started = time.monotonic()
    print("Trigger", run, dags, flush=True)
    if not re.fullmatch(r"ha_[a-z0-9_]+", run):
        raise ValueError("Invalid run")
    existing = metadata(p, f"select dag_id from dag_run where run_id='{run}'").splitlines()
    pending = [d for d in dags if d not in existing]
    if pending:
        trigger(p, pending, run)
    while time.monotonic() - started < timeout:
        rows = metadata(p, f"select dag_id,state from dag_run where run_id='{run}'").splitlines()
        states = dict(row.split("|") for row in rows)
        if any(states.get(d) == "failed" for d in dags):
            raise ValueError(str(states))
        if all(states.get(d) == "success" for d in dags):
            elapsed = time.monotonic() - started
            print("Completed", dags, elapsed, flush=True)
            return elapsed
        time.sleep(5)
    raise TimeoutError(dags)


def chain(p, run, first=0):
    for group in STAGES[first:]:
        if run == "ha_fault" and group == BRONZE and not (METRICS / (p + "-outages.json")).exists():
            with ThreadPoolExecutor(max_workers=1) as pool:
                probe = pool.submit(during_bronze, p, run)
                stage(p, group, run)
                probe.result()
        else:
            stage(p, group, run)


TARGETS = {"sched1", "sched2", "worker1", "redis", "web1"}


def target(p, service):
    project(p)
    if service not in TARGETS:
        raise ValueError("Not a fault target")
    cid, _ = inventory(p)[service]
    info = json.loads(docker("inspect", cid))[0]
    verify_target(p, service, info)
    return info["Id"]


def verify_target(p, service, info):
    labels = info["Config"]["Labels"]
    if not (
        service in TARGETS
        and info["Name"] == "/" + project(p) + "-" + service
        and labels["com.docker.compose.project"] == p
        and labels["com.docker.compose.service"] == service
        and info["State"]["Running"]
        and set(info["NetworkSettings"]["Networks"]) == {p + "_isolated"}
        and all(m["Destination"] != "/var/run/docker.sock" for m in info["Mounts"])
    ):
        raise ValueError("Refusing non-lab target")


def until(test, label, timeout=240):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = test()
        if value:
            return value
        time.sleep(2)
    raise TimeoutError(label)


def heartbeat(p):
    return (
        metadata(
            p,
            """select count(distinct hostname) from job where job_type='SchedulerJob'
      and hostname in ('sched1','sched2') and state='running' and latest_heartbeat>now()-interval '20 seconds'""",
        )
        == "2"
    )


def health(p):
    url = "http://gateway:8080/health"
    data = json.loads(docker("exec", project(p) + "-web2", "curl", "--max-time", "8", "-fsS", url))
    return all(data[part]["status"] == "healthy" for part in ("scheduler", "metadatabase"))


def interrupt(p, service, observe):
    cid = target(p, service)
    start_at = time.monotonic()
    try:
        docker("kill", cid)
        require(docker("inspect", "-f", "{{.State.Status}}", cid) == "exited", service + " stopped")
        observe()
        elapsed = time.monotonic() - start_at
    finally:
        if docker("inspect", "-f", "{{.State.Status}}", cid) == "exited":
            docker("start", cid)
        wait_ready([cid])
    print(service, "outage", elapsed, flush=True)
    return elapsed


def active_task(p, run, task):
    return metadata(
        p,
        f"""select hostname from task_instance where run_id='{run}' and task_id='{task}'
        and state='running'""",
    )


def probes(p):
    require(heartbeat(p) and health(p), "both schedulers and gateway healthy")
    require(
        metadata(p, "select count(*) from dag_run where state in ('running','queued')") == "0", "exclusive probe window"
    )
    path = METRICS / (p + "-probes.json")
    result = json.loads(path.read_text()) if path.exists() else {}
    for case in ("normal", "worker1", "redis"):
        if case in result:
            continue
        previous = int(
            metadata(p, f"select count(*) from dag_run where dag_id='air_ha_probe' and run_id like 'ha_test_{case}%'")
        )
        run = "ha_test_" + case + (f"_{previous + 1}" if previous else "")
        trigger(p, ["air_ha_probe"], run)
        until(lambda run=run: active_task(p, run, "barrier") == "worker1", "probe starts on worker1")
        started = time.monotonic()
        if case != "normal":
            interrupt(p, case, lambda case=case: time.sleep(5 if case == "worker1" else 14))

        def completed(run=run):
            state = metadata(p, f"select state from dag_run where run_id='{run}'")
            if state == "failed":
                raise RuntimeError(f"Probe {run} failed")
            return state == "success"

        until(completed, "receipt " + case, 360)
        result[case] = time.monotonic() - started
        attempts = metadata(p, f"select try_number from task_instance where run_id='{run}' and task_id='barrier'")
        if case == "worker1":
            require(int(attempts) > 1, "interrupted worker task retried")
        print(case, result[case], "seconds to receipt, attempts", attempts, flush=True)
        atomic(METRICS / (p + "-probes.json"), result)
    return result


def during_bronze(p, run):
    # Remove the exact scheduler that dispatched a running ingestion.
    def issuer():
        return metadata(
            p,
            f"""select j.hostname from task_instance t join job j on j.id=t.queued_by_job_id
           where t.run_id='{run}' and t.state='running' and t.task_id like 'ingest_all.%'
           and j.hostname in ('sched1','sched2') order by t.start_date limit 1""",
        )

    victim = until(issuer, "running ingestion")
    peer = "sched2" if victim == "sched1" else "sched1"

    def count():
        return int(
            metadata(
                p,
                f"""select count(*) from task_instance t join job j on j.id=t.queued_by_job_id
           where t.run_id='{run}' and j.hostname='{peer}' and t.queued_dttm is not null""",
            )
        )

    def progress():
        before = count()
        until(lambda: count() > before, "new task dispatched by survivor")

    scheduler = interrupt(p, victim, progress)
    until(lambda: heartbeat(p), "scheduler rejoined")

    def web():
        for _ in range(5):
            require(health(p), "gateway healthy with one webserver")

    website = interrupt(p, "web1", web)
    require(health(p), "gateway restored")
    atomic(METRICS / (p + "-outages.json"), dict(scheduler=scheduler, web=website))


def timings(p, run):
    if run not in ("ha_base", "ha_fault"):
        raise ValueError("Unknown benchmark")
    # Start each measurement at the first Bronze trigger and end at the last completed DAG.
    values = metadata(
        p,
        f"""select count(*),count(*) filter (where state='success'),
        extract(epoch from max(end_date)-min(start_date)),
        extract(epoch from max(end_date)-min(start_date) filter (where dag_id='silver_all_dag'))
        from dag_run where run_id='{run}'""",
    ).split("|")
    expected = sum(len(g) for g in STAGES)
    require(int(values[0]) == int(values[1]) == expected, "all DAG runs completed")
    tasks = metadata(
        p,
        f"""select count(*) filter (where state='success'),
        count(*) filter (where state is distinct from 'success' and not
            (state='skipped' and task_id='audit_pipeline_failed')),
        count(distinct hostname) filter(where state='success' and hostname in ('worker1','worker2'))
        from task_instance where run_id='{run}'""",
    ).split("|")
    require(tasks[1] == "0" and tasks[2] == "2", "no failed tasks and both workers used")
    return dict(seconds=float(values[2]), downstream=float(values[3]), tasks=int(tasks[0]), dags=expected)


def postcheck(p):
    require(heartbeat(p) and health(p), "dual heartbeat and gateway")
    wait_ready([p + "-" + n for n in [*APPS, "redis", "gateway"]])
    for case in ("normal", "worker1", "redis"):
        state = metadata(
            p,
            f"""select state from dag_run where dag_id='air_ha_probe'
            and run_id like 'ha_test_{case}%' order by id desc limit 1""",
        )
        require(state == "success", case + " receipt confirmed")
    require(metadata(p, "select count(*) from import_error") == "0", "all DAGs import")
    checks = validate_data(p, DAY, "2025-10-10", 2300000)
    for engine, table, key in [
        ("core_banking", "txn_account", "txn_id"),
        ("card_crm", "card_txn", "txn_id"),
        ("digital_banking", "online_transaction", "transaction_id"),
    ]:
        require(
            sql(p, "banking_db", f"select count(*)-count(distinct {key}) from {engine}.{table}") == "0",
            table + " source keys",
        )
    return checks


def finish(p):
    base = timings(p, "ha_base")
    fault = timings(p, "ha_fault")
    require(base["tasks"] == fault["tasks"], "same number of successful tasks")
    probes_data = json.loads((METRICS / (p + "-probes.json")).read_text())
    outages = json.loads((METRICS / (p + "-outages.json")).read_text())
    require(
        set(probes_data) == {"normal", "redis", "worker1"} and set(outages) == {"scheduler", "web"},
        "complete timing evidence",
    )
    checks = postcheck(p)
    result = dict(
        **checks,
        **outages,
        **probes_data,
        base=base["downstream"],
        downstream=fault["downstream"],
        elapsed=fault["seconds"],
        tasks=fault["tasks"],
        dags=fault["dags"],
        schedulers=2,
        workers=2,
    )
    print("HA verified", result, flush=True)
    return result


def stop(p):
    nodes = inventory(project(p))
    if nodes.get("postgres", ("", ""))[1] == "running":
        require(metadata(p, "select count(*) from dag_run where state in ('queued','running')") == "0", "no live run")
    for group in (
        APPS + ["gateway"],
        ["dbt", "redis", "spark-worker-1", "trino"],
        ["spark-master", "iceberg-rest", "sftp"],
        ["minio", "postgres"],
    ):
        ids = [nodes[n][0] for n in group if n in nodes and nodes[n][1] == "running"]
        if ids:
            docker("stop", "-t", "45", *ids)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=project)
    parser.add_argument("action", choices=("setup", "base", "probes", "fault", "validate", "run", "stop"))
    args = parser.parse_args()
    p = args.project
    if args.action == "stop":
        stop(p)
        return
    started = time.time()
    try:
        for phase in ("setup", "base", "probes", "fault", "validate") if args.action == "run" else (args.action,):
            print("Phase", phase, flush=True)
            if phase == "setup":
                setup(p)
            elif phase == "probes":
                probes(p)
            elif phase == "validate":
                result = finish(p)
                record("airflowha", p, started, True, **result)
            else:
                chain(p, "ha_" + phase)
    except Exception:
        record("airflowha", p, started, False)
        raise


if __name__ == "__main__":
    main()
