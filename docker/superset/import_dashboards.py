#!/usr/bin/env python3
"""Import dashboard JSON files into Apache Superset."""

import glob
import json
import logging
import os
import time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def import_dashboards():
    from superset.app import create_app

    app = create_app()
    with app.app_context():
        from superset.commands.dashboard.importers.dispatcher import ImportDashboardsCommand

        dash_dir = "/app/dashboards"
        contents = {}
        for path in glob.glob(os.path.join(dash_dir, "*.json")):
            try:
                with open(path, encoding="utf-8") as dashboard_file:
                    dashboard = json.load(dashboard_file)
                contents[os.path.basename(path)] = json.dumps(dashboard)
                logger.info("Queued dashboard import: %s", dashboard.get("dashboard_title", path))
            except (OSError, json.JSONDecodeError) as exc:
                logger.error("Failed to read dashboard %s: %s", path, exc)

        if not contents:
            logger.warning("No dashboard JSON files found in %s", dash_dir)
            return

        incomplete = [name for name, raw in contents.items() if "datasources" not in json.loads(raw)]
        if incomplete:
            names = ", ".join(sorted(incomplete))
            raise ValueError(
                "Dashboard JSON files are layout mockups, not Superset export bundles "
                f"(missing datasources): {names}. Import is deferred until chart/dataset bundles are provided."
            )

        ImportDashboardsCommand(contents).run()
        logger.info("Dashboard import completed: %s file(s)", len(contents))


if __name__ == "__main__":
    time.sleep(10)
    import_dashboards()
