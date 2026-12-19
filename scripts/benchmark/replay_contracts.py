"""Evaluate historical fixtures at 09:00 ICT on the next business morning."""

import sys
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path


def reference(day):
    return datetime.combine(day + timedelta(days=1), time(9), tzinfo=timezone(timedelta(hours=7)))


if __name__ == "__main__":
    if not Path("/dispatch/banking-spark-worker-1").is_socket():
        raise RuntimeError("Expected the isolated Airflow lab")
    sys.path.insert(0, "/opt/project/code_etl/shared")
    from ops.contract_validation import main, parse_args

    instant = reference(date.fromisoformat(parse_args().cob_dt))
    print("Historical SLA reference:", instant.isoformat(), flush=True)
    sys.exit(main(reference_time=instant))
