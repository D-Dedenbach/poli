from __future__ import annotations

import shutil
from pathlib import Path

import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from scripts.workspace import end_to_end_check


def test_raw_to_webapp_on_fixture(tmp_path):
    source = ROOT / "data" / "verify" / "baseline" / "data.duckdb"
    if not source.is_file():
        raise AssertionError("baseline snapshot missing")
    fixture = tmp_path / "data.duckdb"
    shutil.copy2(source, fixture)
    assert end_to_end_check(fixture) == []
