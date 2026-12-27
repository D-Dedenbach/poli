from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from scripts.workspace import load_manifest


def test_loads_valid_manifest():
    manifest = load_manifest(ROOT / "components.toml")
    assert {item["name"] for item in manifest} == {"ingestion", "transform", "api", "webapp"}


def test_rejects_invalid_manifest(tmp_path):
    invalid = tmp_path / "components.toml"
    invalid.write_text(
        '[[component]]\nname="api"\npath="components/api"\nurl="x"\nrev="bad"\ntest=["uv"]\nprovides=["polls-api"]\nconsumes=["marts"]\n'
        '[[component]]\nname="api"\npath="components/api"\nurl="x"\nrev=""\ntest=["uv"]\nprovides=[]\nconsumes=[]\n',
        encoding="utf-8",
    )
    try:
        load_manifest(invalid)
    except ValueError:
        return
    raise AssertionError("invalid manifest accepted")
