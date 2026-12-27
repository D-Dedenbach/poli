from __future__ import annotations

import subprocess
import tomllib
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
INVENTORY = ROOT / "specs" / "002-split-component-repositories" / "inventory.toml"


def test_every_pre_split_file_has_one_destination():
    inventory = tomllib.loads(INVENTORY.read_text(encoding="utf-8"))
    prefixes = inventory["destination"]
    files = subprocess.run(
        ["git", "ls-tree", "-r", "--name-only", "pre-split"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()

    for file in files:
        matches = [
            (len(prefix), destination)
            for prefix, destination in prefixes.items()
            if file == prefix or file.startswith(prefix)
        ]
        assert matches, file
        longest = max(length for length, _ in matches)
        destinations = {destination for length, destination in matches if length == longest}
        assert len(destinations) == 1, file


def test_ingestion_files_and_history():
    assert (ROOT / "document_extraction").is_dir()
    assert (ROOT / "dlt_pipelines").is_dir()
