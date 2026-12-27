from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent
SOURCE_DB = ROOT / "data" / "data.duckdb"
VERIFY_DIR = ROOT / "data" / "verify"
BASELINE_DIR = VERIFY_DIR / "baseline"
SNAPSHOT_DB = BASELINE_DIR / "data.duckdb"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def count_tables(db_path: Path) -> dict[str, int]:
    probe = (
        "import duckdb, json\n"
        f"c=duckdb.connect({str(db_path)!r}, read_only=True)\n"
        "out={}\n"
        "for schema in ('raw', 'pdf'):\n"
        "    tables=c.execute(\"select table_name from information_schema.tables where table_schema=?\", [schema]).fetchall()\n"
        "    out[schema]=sum(c.execute(f'select count(*) from {schema}.{table[0]}').fetchone()[0] for table in tables)\n"
        "print(json.dumps(out))\n"
    )
    result = subprocess.run(
        ["uv", "run", "python", "-c", probe],
        cwd=ROOT,
        env={**__import__("os").environ, "POLI_DB_PATH": str(db_path)},
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(result.stdout.strip().splitlines()[-1])


def build_snapshot() -> None:
    BASELINE_DIR.mkdir(parents=True, exist_ok=True)
    shutil.copy2(SOURCE_DB, SNAPSHOT_DB)

    profiles_dir = BASELINE_DIR / "profiles"
    profiles_dir.mkdir(exist_ok=True)
    (profiles_dir / "profiles.yml").write_text(
        "poli_transform:\n"
        "  outputs:\n"
        "    dev:\n"
        "      type: duckdb\n"
        "      path: " + str(SNAPSHOT_DB) + "\n"
        "      threads: 1\n"
        "      schema: dev\n"
        "  target: dev\n",
        encoding="utf-8",
    )
    subprocess.run(
        [
            "uv",
            "run",
            "dbt",
            "build",
            "--project-dir",
            str(ROOT / "dbt"),
            "--profiles-dir",
            str(profiles_dir),
            "--target",
            "dev",
        ],
        cwd=ROOT,
        env={**__import__("os").environ, "POLI_DB_PATH": str(SNAPSHOT_DB)},
        check=True,
    )


def capture_api_response() -> list[dict]:
    backend_dir = BASELINE_DIR / "backend"
    backend_dir.mkdir(exist_ok=True)
    api_source = (ROOT / "backend" / "run_api.py").read_text(encoding="utf-8")
    api_source = api_source.replace(
        'db_path = os.path.join(os.path.dirname(__file__), "../data/data.duckdb")',
        f'db_path = {str(SNAPSHOT_DB)!r}',
    )
    (backend_dir / "run_api.py").write_text(api_source, encoding="utf-8")

    server = subprocess.Popen(
        [
            "uv",
            "run",
            "uvicorn",
            "run_api:app",
            "--app-dir",
            str(backend_dir),
            "--host",
            "127.0.0.1",
            "--port",
            "50123",
        ],
        cwd=ROOT,
        env={**__import__("os").environ, "POLI_DB_PATH": str(SNAPSHOT_DB)},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        url = "http://127.0.0.1:50123/polls/latest?limit=100"
        for _ in range(100):
            try:
                with urllib.request.urlopen(url, timeout=1) as response:
                    return json.loads(response.read().decode("utf-8"))
            except Exception:
                time.sleep(0.1)
        raise RuntimeError("API did not become ready")
    finally:
        server.terminate()
        server.wait(timeout=10)


def main() -> int:
    if not SOURCE_DB.is_file():
        raise SystemExit(f"Missing source database: {SOURCE_DB}")

    source_before = sha256(SOURCE_DB)
    build_snapshot()
    counts = count_tables(SNAPSHOT_DB)
    response = capture_api_response()

    (BASELINE_DIR / "baseline.json").write_text(
        json.dumps(
            {
                "source_db_sha256": source_before,
                "snapshot_db_sha256": sha256(SNAPSHOT_DB),
                "table_counts": counts,
                "polls_latest": response,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    source_after = sha256(SOURCE_DB)
    if source_before != source_after:
        raise SystemExit("Source database changed during baseline capture")

    print(json.dumps({"source_db_sha256": source_before, "table_counts": counts}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
