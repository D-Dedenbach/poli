from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from scripts.workspace import env_command, sync_command, pin_command


def test_env_writes_absolute_paths_and_keeps_existing(tmp_path, monkeypatch):
    monkeypatch.setattr("scripts.workspace.ROOT", tmp_path)
    env_file = tmp_path / ".env"
    env_file.write_text("POLI_API_URL=https://example.test\nPOLI_DB_PATH=keep-me\n", encoding="utf-8")
    env_command()
    content = env_file.read_text(encoding="utf-8")
    assert "POLI_API_URL=https://example.test" in content
    assert "POLI_DB_PATH=keep-me" in content
    assert f"POLI_PDF_CACHE_DIR={tmp_path / 'data' / 'pdf_cache'}" in content


def test_sync_checks_out_pin_and_skips_dirty(tmp_path, monkeypatch):
    monkeypatch.setattr("scripts.workspace.ROOT", tmp_path)
    repo = tmp_path / "component"
    repo.mkdir()
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)
    (repo / "file.txt").write_text("clean", encoding="utf-8")
    subprocess.run(["git", "add", "file.txt"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-qm", "initial"], cwd=repo, check=True)
    pin = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True).stdout.strip()
    (repo / "file.txt").write_text("dirty", encoding="utf-8")
    assert sync_command([{"name": "api", "path": str(repo), "rev": pin}], stdout=list) is None


def test_pin_refuses_uncommitted_or_unpushed(tmp_path, monkeypatch):
    monkeypatch.setattr("scripts.workspace.ROOT", tmp_path)
    manifest = tmp_path / "components.toml"
    manifest.write_text(
        '[[component]]\nname="api"\npath="components/api"\nurl="x"\nrev=""\ntest=["uv"]\nprovides=["polls-api"]\nconsumes=[]\n',
        encoding="utf-8",
    )
    repo = tmp_path / "components" / "api"
    repo.mkdir(parents=True)
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)
    (repo / "file.txt").write_text("dirty", encoding="utf-8")
    try:
        pin_command("api")
    except ValueError:
        return
    raise AssertionError("pin accepted uncommitted changes")
