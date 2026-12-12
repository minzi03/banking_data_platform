"""Argparse conversions for environment-backed seed-generator defaults."""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "data_generator"))

import generate_all  # noqa: E402


def test_environment_port_and_scale_defaults_are_converted(monkeypatch):
    monkeypatch.setenv("POSTGRES_PORT", "5544")
    monkeypatch.setenv("SEED_SCALE", "0.25")

    args = generate_all._build_parser().parse_args([])

    assert args.port == 5544
    assert isinstance(args.port, int)
    assert args.scale == 0.25
    assert isinstance(args.scale, float)


def test_cli_port_and_scale_override_environment_defaults(monkeypatch):
    monkeypatch.setenv("POSTGRES_PORT", "5544")
    monkeypatch.setenv("SEED_SCALE", "0.25")

    args = generate_all._build_parser().parse_args(["--port", "6432", "--scale", "0.5"])

    assert args.port == 6432
    assert isinstance(args.port, int)
    assert args.scale == 0.5
    assert isinstance(args.scale, float)
