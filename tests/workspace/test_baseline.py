from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path
import pytest


ROOT = Path(__file__).resolve().parents[2]
SOURCE_DB = ROOT / "data" / "data.duckdb"
BASELINE_DIR = ROOT / "data" / "verify" / "baseline"


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_capture_leaves_source_db_unchanged():
    if not (ROOT / "backend" / "run_api.py").is_file():
        pytest.skip("T027 removed the pre-split backend used by baseline capture")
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


def test_parity_with_baseline(tmp_path):
    fixture = ROOT / "data" / "verify" / "baseline" / "data.duckdb"
    baseline = json.loads((BASELINE_DIR / "baseline.json").read_text(encoding="utf-8"))
    if not fixture.is_file():
        raise AssertionError("baseline snapshot missing")

    import os
    import subprocess
    import time
    import urllib.request

    port = 50125
    server = subprocess.Popen(
        ["uv", "run", "uvicorn", "backend.run_api:app", "--host", "127.0.0.1", "--port", str(port)],
        cwd=ROOT / "components" / "api",
        env={**os.environ, "POLI_DB_PATH": str(fixture)},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        response = None
        for _ in range(100):
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/v2/polls/latest?limit=100", timeout=1) as result:
                    response = json.loads(result.read().decode("utf-8"))
                    break
            except Exception:
                time.sleep(0.1)
        assert response is not None
        assert len(response) == len(baseline["polls_latest"])
        for actual, expected in zip(response, baseline["polls_latest"]):
            assert actual["poll_id"] == expected["poll_id"]
    finally:
        server.terminate()
        server.wait(timeout=10)
