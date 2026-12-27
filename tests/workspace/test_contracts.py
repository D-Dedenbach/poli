from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from scripts.workspace import contract_compatibility


def test_accepts_compatible_subset():
    provider = {"name": "raw", "version": "1.2", "tables": {"actors": {"id": "BIGINT"}}}
    consumer = {"name": "raw", "version": "1.1", "tables": {"actors": {"id": "BIGINT"}}}
    assert contract_compatibility(provider, consumer) == []


def test_reports_every_incompatibility():
    provider = {
        "name": "raw",
        "version": "2.0",
        "tables": {"actors": {"id": "VARCHAR"}},
    }
    consumer = {
        "name": "raw",
        "version": "1.9",
        "tables": {"actors": {"id": "BIGINT"}, "removed": {"id": "BIGINT"}},
    }
    errors = contract_compatibility(provider, consumer)
    assert len(errors) >= 3
