from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SOURCE_DB = ROOT / "data" / "data.duckdb"
BASELINE_DIR = ROOT / "data" / "verify" / "baseline"


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_capture_leaves_source_db_unchanged():
    before = sha256(SOURCE_DB)
    subprocess.run(["uv", "run", "python", "scripts/capture_baseline.py"], cwd=ROOT, check=True)
    assert sha256(SOURCE_DB) == before

    baseline = json.loads((BASELINE_DIR / "baseline.json").read_text(encoding="utf-8"))
    assert baseline["source_db_sha256"] == before
    assert (BASELINE_DIR / "data.duckdb").is_file()
    assert "raw" in baseline["table_counts"]
    assert "pdf" in baseline["table_counts"]
    assert isinstance(baseline["polls_latest"], list)


def test_source_commit_is_on_origin():
    tag = subprocess.run(
        ["git", "rev-parse", "refs/tags/pre-split"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    remote_tag = subprocess.run(
        ["git", "ls-remote", "--tags", "origin", "refs/tags/pre-split"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    assert tag
    assert remote_tag.startswith(tag)
