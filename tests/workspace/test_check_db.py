from __future__ import annotations

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from scripts.workspace import check_database


def test_reports_drift_without_writing(tmp_path):
    db = tmp_path / "data.duckdb"
    db.write_bytes(b"")
    before = hashlib.sha256(db.read_bytes()).digest()
    errors = check_database(db)
    assert errors
    assert hashlib.sha256(db.read_bytes()).digest() == before
