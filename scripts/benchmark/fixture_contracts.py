"""Only for the isolated seven-day stress fixture with a simulated ICT clock."""

import os
import re
import sys
from datetime import date

if __name__ == "__main__":
    if not re.fullmatch("bankdrair[a-z0-9]{2,12}", os.getenv("BANK_FIXTURE_PROJECT", "")):
        raise RuntimeError("Expected an isolated fixture worker")
    sys.path.insert(0, "/opt/project/code_etl/shared")
    from ops.contract_validation import main

    sys.exit(main(as_of=date(2026, 12, 18)))
