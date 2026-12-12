"""Static contracts connecting Compose builds, Dockerfiles, and runtime imports."""

from __future__ import annotations

import ast
import importlib.util
import json
import re
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
COMPOSE_PATH = REPO_ROOT / "docker" / "docker-compose.yml"


def _build_spec(service: dict) -> tuple[Path, Path] | None:
    build = service.get("build")
    if not isinstance(build, dict):
        return None
    context = (COMPOSE_PATH.parent / build["context"]).resolve()
    dockerfile = (context / build.get("dockerfile", "Dockerfile")).resolve()
    return context, dockerfile


def _copy_sources(dockerfile: Path) -> list[Path]:
    sources = []
    for line in dockerfile.read_text(encoding="utf-8").splitlines():
        match = re.match(r"\s*COPY\s+(?:--from=\S+\s+)?([^\s]+)\s+", line)
        if match and not match.group(1).startswith("--"):
            source = match.group(1)
            if source.startswith("["):
                continue
            sources.append(source)
    return sources


def _python_imports(paths: list[Path]) -> set[str]:
    imported = set()
    for path in paths:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".", 1)[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".", 1)[0])
    return imported


def _requirements(path: Path) -> set[str]:
    if not path.exists():
        return set()
    packages = set()
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = re.split(r"#", raw_line, maxsplit=1)[0].strip()
        if line and not line.startswith(("-", "http:", "https:")):
            packages.add(re.split(r"[<=>~!\[]", line, maxsplit=1)[0].lower().replace("_", "-"))
    return packages


def test_compose_build_contexts_contain_dockerfiles_and_copied_sources():
    compose = yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))
    services = compose["services"]
    checked = 0
    for name, service in services.items():
        build_spec = _build_spec(service)
        if build_spec is None:
            continue
        context, dockerfile = build_spec
        assert dockerfile.is_file(), f"{name}: Dockerfile missing at {dockerfile}"
        for source in _copy_sources(dockerfile):
            if source.startswith("/"):
                continue  # COPY --from=<stage> reads from another image, not the build context.
            assert (context / source).exists(), (
                f"{name}: COPY source {source!r} is outside/missing in build context {context}"
            )
        checked += 1
    assert checked >= 6, f"Only checked {checked} Compose builds; add the maintained app builds"


def test_spark_image_requirements_cover_runtime_imports():
    spark_requirements = _requirements(REPO_ROOT / "docker" / "requirements-spark.txt")
    runtime_roots = [
        REPO_ROOT / "code_etl",
        REPO_ROOT / "governance",
        REPO_ROOT / "scripts" / "resolve_quarantine.py",
    ]
    python_files = []
    for root in runtime_roots:
        python_files.extend([root] if root.is_file() else root.rglob("*.py"))
    imports = _python_imports(python_files)
    package_map = {
        "yaml": "pyyaml",
        "jinja2": "jinja2",
        "pydantic": "pydantic",
        "paramiko": "paramiko",
        "kafka": "kafka-python",
        "jsonschema": "jsonschema",
    }
    expected = {package_map[module] for module in imports if module in package_map}
    assert expected <= spark_requirements, (
        f"Spark runtime imports lack requirements: {sorted(expected - spark_requirements)}"
    )


def test_airflow_dag_external_python_imports_are_installed():
    compose = yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))
    airflow_build = _build_spec(compose["services"]["airflow-webserver"])
    assert airflow_build is not None
    _context, dockerfile = airflow_build
    dockerfile_text = dockerfile.read_text(encoding="utf-8")
    dag_files = sorted((REPO_ROOT / "airflow" / "dags").rglob("*.py"))
    imports = _python_imports(dag_files)
    package_map = {"yaml": "apache-airflow", "requests": "requests"}
    installed = set()
    for package in re.findall(r"(?:pip install[^\n]*|requirements[^\n]*)", dockerfile_text):
        installed.update(_requirements_from_text(package))
    requirements_match = re.search(r"-r\s+(\S+)", dockerfile_text)
    if requirements_match:
        installed |= _requirements(dockerfile.parent / requirements_match.group(1))
    direct_packages = set(re.findall(r"pip install[^\n]*", dockerfile_text))
    for line in direct_packages:
        installed |= _requirements_from_text(line.removeprefix("pip install"))
    expected = {package_map[module] for module in imports if module in package_map}
    expected.discard("apache-airflow")  # Provided by the pinned apache/airflow base image.
    assert expected <= installed, (
        f"Airflow DAG imports lack declared image dependencies: {sorted(expected - installed)}"
    )
    for provider in ("apache-airflow-providers-sftp", "apache-airflow-providers-ssh"):
        assert provider in installed, f"Airflow image must explicitly install {provider} for DAG operators/sensors"


def _requirements_from_text(text: str) -> set[str]:
    packages = set()
    for raw_token in re.split(r"\s+", text):
        token = raw_token.strip("\\'\";,)")
        if token and not token.startswith("-"):
            package = re.split(r"[<=>~!\[]", token, maxsplit=1)[0].lower().replace("_", "-")
            if package and package not in {"no-cache-dir", "pip"}:
                packages.add(package)
    return packages


def test_superset_image_copies_all_initialization_scripts():
    dockerfile = (REPO_ROOT / "docker" / "superset" / "Dockerfile").read_text(encoding="utf-8")
    for script in ("add_trino_connection.py", "import_dashboards.py"):
        assert f"COPY {script} /app/docker/superset/{script}" in dockerfile


def test_dashboard_importer_uses_the_default_superset_config_module():
    importer = (REPO_ROOT / "docker" / "superset" / "import_dashboards.py").read_text(encoding="utf-8")
    assert "app = create_app()" in importer
    assert 'create_app("superset")' not in importer
    assert "from superset.models.core import Database" not in importer
    assert 'database["datasources"]' not in importer


def test_dashboard_importer_rejects_layout_mockup_without_datasources(tmp_path, monkeypatch):
    dashboards_dir = tmp_path / "dashboards"
    dashboards_dir.mkdir()
    payload = {"dashboard_title": "Layout Mockup", "slug": "layout-mockup", "position_json": {}}
    (dashboards_dir / "mockup.json").write_text(json.dumps(payload), encoding="utf-8")

    calls = {}
    app = MagicMock()

    def fake_create_app(*args):
        calls["create_app_args"] = args
        return app

    class FakeImportDashboardsCommand:
        def __init__(self, contents):
            calls["contents"] = contents

        def run(self):
            calls["run"] = True

    superset = types.ModuleType("superset")
    superset_app = types.ModuleType("superset.app")
    superset_app.create_app = fake_create_app
    commands = types.ModuleType("superset.commands")
    dashboard_commands = types.ModuleType("superset.commands.dashboard")
    importers = types.ModuleType("superset.commands.dashboard.importers")
    dispatcher = types.ModuleType("superset.commands.dashboard.importers.dispatcher")
    dispatcher.ImportDashboardsCommand = FakeImportDashboardsCommand
    for name, module in {
        "superset": superset,
        "superset.app": superset_app,
        "superset.commands": commands,
        "superset.commands.dashboard": dashboard_commands,
        "superset.commands.dashboard.importers": importers,
        "superset.commands.dashboard.importers.dispatcher": dispatcher,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)

    module_path = REPO_ROOT / "docker" / "superset" / "import_dashboards.py"
    spec = importlib.util.spec_from_file_location("dashboard_importer_mockup_test", module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module.glob, "glob", lambda pattern: [str(dashboards_dir / "mockup.json")])

    with pytest.raises(ValueError, match="not Superset export bundles.*missing datasources"):
        module.import_dashboards()

    assert calls["create_app_args"] == ()
    assert "run" not in calls


def test_dashboard_importer_calls_supersets_v1_command_with_json_contents(tmp_path, monkeypatch):
    dashboards_dir = tmp_path / "dashboards"
    dashboards_dir.mkdir()
    payload = {
        "dashboard_title": "Smoke Dashboard",
        "slug": "smoke-dashboard",
        "datasources": [],
        "dashboards": [],
    }
    (dashboards_dir / "smoke.json").write_text(json.dumps(payload), encoding="utf-8")

    calls = {}
    app = MagicMock()

    def fake_create_app(*args):
        calls["create_app_args"] = args
        return app

    class FakeImportDashboardsCommand:
        def __init__(self, contents):
            calls["contents"] = contents

        def run(self):
            calls["run"] = True

    superset = types.ModuleType("superset")
    superset_app = types.ModuleType("superset.app")
    superset_app.create_app = fake_create_app
    commands = types.ModuleType("superset.commands")
    dashboard_commands = types.ModuleType("superset.commands.dashboard")
    importers = types.ModuleType("superset.commands.dashboard.importers")
    dispatcher = types.ModuleType("superset.commands.dashboard.importers.dispatcher")
    dispatcher.ImportDashboardsCommand = FakeImportDashboardsCommand
    monkeypatch.setitem(sys.modules, "superset", superset)
    monkeypatch.setitem(sys.modules, "superset.app", superset_app)
    monkeypatch.setitem(sys.modules, "superset.commands", commands)
    monkeypatch.setitem(sys.modules, "superset.commands.dashboard", dashboard_commands)
    monkeypatch.setitem(sys.modules, "superset.commands.dashboard.importers", importers)
    monkeypatch.setitem(sys.modules, "superset.commands.dashboard.importers.dispatcher", dispatcher)

    module_path = REPO_ROOT / "docker" / "superset" / "import_dashboards.py"
    spec = importlib.util.spec_from_file_location("dashboard_importer_test", module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module.glob, "glob", lambda pattern: [str(dashboards_dir / "smoke.json")])
    monkeypatch.setattr(module, "DASHBOARDS_DIR", dashboards_dir, raising=False)

    module.import_dashboards()

    assert calls["create_app_args"] == ()
    assert calls["contents"] == {"smoke.json": json.dumps(payload)}
    assert calls["run"] is True


def test_api_and_streamlit_requirements_cover_entrypoint_imports():
    cases = (
        (
            REPO_ROOT / "api",
            "requirements.txt",
            ["main.py"],
            {"fastapi": "fastapi", "pydantic": "pydantic", "trino": "trino"},
        ),
        (
            REPO_ROOT / "streamlit",
            "requirements.txt",
            ["app.py"],
            {"streamlit": "streamlit", "pandas": "pandas", "plotly": "plotly", "trino": "trino"},
        ),
    )
    for context, requirements_name, entrypoints, package_map in cases:
        requirements = _requirements(context / requirements_name)
        imports = _python_imports([context / entrypoint for entrypoint in entrypoints])
        expected = {package_map[module] for module in imports if module in package_map}
        assert expected <= requirements, (
            f"{context.name}: missing runtime requirements {sorted(expected - requirements)}"
        )


def test_spark_worker_pins_driver_and_executor_to_worker_python():
    compose = yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))
    environment = compose["services"]["spark-worker-1"].get("environment", {})
    if isinstance(environment, list):
        environment = dict(item.split("=", 1) for item in environment if "=" in item)
    assert environment.get("PYSPARK_PYTHON") == "python3"
    assert environment.get("PYSPARK_DRIVER_PYTHON") == "python3"
    assert environment["PYSPARK_PYTHON"] == environment["PYSPARK_DRIVER_PYTHON"]


def test_exporter_uses_only_python_standard_library():
    exporter = REPO_ROOT / "docker" / "monitoring" / "exporters" / "freshness_exporter.py"
    imports = _python_imports([exporter])
    stdlib = {"http", "json", "urllib", "base64", "os", "ssl", "time"}
    assert imports <= stdlib, f"Exporter has undeclared third-party imports: {sorted(imports - stdlib)}"
