"""Phase 7.1: compare independent restores of the same full Airflow workload."""

import argparse
import json
import time

from scripts import airflow_ha as ha
from scripts.disaster_recovery import docker, record
from scripts.dr_validate import require, validate_data

LAYERS = "('silver_all_dag','gold_all_dag')"


def ready(p, tuned):
    # Restored serialized DAGs can still describe the old task graph.
    pattern = "%.batch_%" if tuned else "%.run_%"
    count = ha.metadata(
        p,
        f"""select count(*) from serialized_dag d, jsonb_array_elements(d.data::jsonb->'dag'->'tasks') t
        where d.dag_id in {LAYERS} and t->'__var'->>'task_id' like '{pattern}'""",
    )
    return int(count) == (7 if tuned else 37)


def application_count(jobs):
    """Local Spark IDs use millisecond timestamps and can collide across tasks."""
    attempts = {}
    identities = set()
    for job in jobs:
        app = job["application"]
        attempt = job.get("attempt")
        if attempt and attempts.setdefault(attempt, app) != app:
            raise ValueError("Expected one Spark application per attempt")
        if app.startswith("local-"):
            if not attempt:
                raise ValueError("Missing local Spark task identity")
            identities.add((app, attempt))
        else:
            identities.add((app, None))
    return len(identities)


def members(p):
    code = """
import glob, json
jobs = []
for path in glob.glob('/opt/airflow/logs/dag_id=*/run_id=ha_base/task_id=*.batch_*/attempt=*.log'):
    with open(path) as lines:
        for line in lines:
            if 'BATCH_JOB {' in line:
                job = json.JSONDecoder().raw_decode(line.split('BATCH_JOB ',1)[1])[0]
                job['attempt'] = path.split('/logs/', 1)[1]
                jobs.append(job)
print(json.dumps(jobs))
"""
    jobs = json.loads(docker("exec", p + "-worker1", "python", "-c", code))
    require(len(jobs) == len({j["target"] for j in jobs}) == 37, "37 distinct completed jobs")
    require(application_count(jobs) == 7, "seven Spark applications")
    return jobs


def measure(p, tuned):
    result = ha.timings(p, "ha_base")
    rows = ha.metadata(
        p,
        """select dag_id,extract(epoch from end_date-start_date) from dag_run where run_id='ha_base'""",
    )
    durations = {name: float(value) for name, value in (row.split("|") for row in rows.splitlines())}
    for stage, group in zip(("bronze", "silver", "gold", "dbt", "serving"), ha.STAGES, strict=True):
        result[stage] = max(durations[name] for name in group)
    pattern = "%.batch_%" if tuned else "%.run_%"
    count = ha.metadata(
        p,
        f"""select count(*) from task_instance where run_id='ha_base' and dag_id in {LAYERS}
        and task_id like '{pattern}' and state='success' and try_number=1""",
    )
    require(int(count) == (7 if tuned else 37), "first-attempt Silver and Gold tasks")
    if tuned:
        result["members"] = members(p)
    result.update(applications=int(count), jobs=37, day=ha.DAY)
    result.update(validate_data(p, ha.DAY, "2025-10-10", 2300000))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=ha.project)
    parser.add_argument("mode", choices=["base", "tuned"])
    parser.add_argument("--resume", action="store_true", help="Reuse this project's ha_base runs")
    args = parser.parse_args()
    p = args.project
    tuned = args.mode == "tuned"
    started = time.time()
    try:
        if not args.resume:
            ha.setup(p, batched=tuned)
        ha.until(lambda: ready(p, tuned), "serialized task inventory")
        ha.chain(p, "ha_base")
        result = measure(p, tuned)
    except Exception:
        record("etl" + args.mode, p, started, False)
        raise
    record("etl" + args.mode, p, started, True, **result)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
