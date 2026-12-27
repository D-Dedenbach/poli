from __future__ import annotations

import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from scripts.workspace import check_components, duckdb_versions


def _git_repo(path: Path, rev: str = "no") -> None:
    path.mkdir(parents=True)
    subprocess.run(["git", "init", "-q"], cwd=path, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=path, check=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=path, check=True)
    (path / "file.txt").write_text("clean", encoding="utf-8")
    subprocess.run(["git", "add", "file.txt"], cwd=path, check=True)
    subprocess.run(["git", "commit", "-qm", "initial"], cwd=path, check=True)


def test_reports_missing_dirty_or_unpinned(tmp_path):
    missing = tmp_path / "missing"
    dirty = tmp_path / "dirty"
    pinned = tmp_path / "pinned"
    _git_repo(dirty)
    (dirty / "file.txt").write_text("dirty", encoding="utf-8")
    _git_repo(pinned)
    dirty_rev = subprocess.run(["git", "rev-parse", "HEAD"], cwd=pinned, check=True, capture_output=True, text=True).stdout.strip()
    components = [
        {"name": "missing", "path": str(missing), "rev": dirty_rev},
        {"name": "dirty", "path": str(dirty), "rev": dirty_rev},
        {"name": "unpinned", "path": str(pinned), "rev": ""},
    ]
    errors = check_components(components)
    assert any("missing" in error for error in errors)
    assert any("dirty" in error for error in errors)
    assert any("unpinned" in error for error in errors)


def test_reports_duckdb_version_mismatch(tmp_path):
    locks = {
        tmp_path / "a" / "uv.lock": '[[package]]\nname = "duckdb"\nversion = "1.5.2"\n',
        tmp_path / "b" / "uv.lock": '[[package]]\nname = "duckdb"\nversion = "1.4.4"\n',
    }
    for path, content in locks.items():
        path.parent.mkdir(parents=True)
        path.write_text(content, encoding="utf-8")
    result = duckdb_versions([path for path in locks])
    assert set(result.values()) == {"1.5.2", "1.4.4"}
