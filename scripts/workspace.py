from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent.parent


def load_manifest(path: Path) -> list[dict[str, Any]]:
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    components = data.get("component", [])
    names: set[str] = set()
    paths: set[str] = set()
    for item in components:
        name = item.get("name")
        component_path = item.get("path")
        rev = item.get("rev", "")
        if not name or name in names:
            raise ValueError(f"duplicate or missing component name: {name}")
        if not component_path or component_path in paths:
            raise ValueError(f"duplicate or missing component path: {component_path}")
        if rev and (len(rev) != 40 or any(ch not in "0123456789abcdef" for ch in rev.lower())):
            raise ValueError(f"invalid pinned revision for {name}: {rev}")
        names.add(name)
        paths.add(component_path)

    if len(components) == 0:
        raise ValueError("manifest contains no components")
    providers: dict[str, str] = {}
    for item in components:
        for provided in item.get("provides", []):
            if provided in providers:
                raise ValueError(f"duplicate provider for {provided}")
            providers[provided] = item["name"]
    for item in components:
        for consumed in item.get("consumes", []):
            if consumed not in providers:
                raise ValueError(f"missing provider for {consumed}")
    return components


def _version(version: str) -> tuple[int, int]:
    parts = str(version).split(".")
    if len(parts) != 2:
        raise ValueError(f"invalid contract version: {version}")
    return int(parts[0]), int(parts[1])


def contract_compatibility(provider: dict[str, Any], consumer: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    provider_major, provider_minor = _version(provider["version"])
    consumer_major, consumer_minor = _version(consumer["version"])
    if provider_major != consumer_major:
        errors.append(
            f"major version mismatch: provider {provider['version']} consumer {consumer['version']}"
        )
    if provider_minor < consumer_minor:
        errors.append(
            f"provider minor version {provider_minor} is older than consumer minor {consumer_minor}"
        )

    if "tables" in consumer:
        provider_tables = provider.get("tables", {})
        for table, fields in consumer["tables"].items():
            if table not in provider_tables:
                errors.append(f"missing table: {table}")
                continue
            for field, field_type in fields.items():
                if field not in provider_tables[table]:
                    errors.append(f"missing column: {table}.{field}")
                elif provider_tables[table][field] != field_type:
                    errors.append(
                        f"type mismatch: {table}.{field} provider={provider_tables[table][field]} consumer={field_type}"
                    )

    if "fields" in consumer:
        provider_fields = provider.get("fields", {})
        for field, field_type in consumer["fields"].items():
            if field not in provider_fields:
                errors.append(f"missing field: {field}")
            elif provider_fields[field] != field_type:
                errors.append(
                    f"type mismatch: {field} provider={provider_fields[field]} consumer={field_type}"
                )
    return errors


def _read_contract(path: Path) -> dict[str, Any]:
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    result: dict[str, Any] = dict(data)
    if "tables" in data:
        result["tables"] = data["tables"]
    if "fields" in data:
        result["fields"] = data["fields"]
    return result


def env_command() -> None:
    env_path = ROOT / ".env"
    existing: dict[str, str] = {}
    if env_path.is_file():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            if "=" in line:
                key, value = line.split("=", 1)
                existing[key] = value
    existing.setdefault("POLI_DB_PATH", str(ROOT / "data" / "data.duckdb"))
    existing.setdefault("POLI_PDF_CACHE_DIR", str(ROOT / "data" / "pdf_cache"))
    existing.setdefault("POLI_API_URL", "http://localhost:5000")
    env_path.write_text(
        "".join(f"{key}={value}\n" for key, value in existing.items()),
        encoding="utf-8",
    )


def sync_command(components: list[dict[str, Any]] | None = None, stdout: list | None = None) -> None:
    manifest = components or load_manifest(ROOT / "components.toml")
    for item in manifest:
        path = Path(item["path"]) if Path(item["path"]).is_absolute() else ROOT / item["path"]
        if path.exists():
            status = subprocess.run(
                ["git", "-C", str(path), "status", "--porcelain"],
                capture_output=True,
                text=True,
                check=True,
            ).stdout.strip()
            if status:
                print(f"{item['name']}: dirty, untouched")
                continue
        if not item.get("rev"):
            print(f"{item['name']}: unpinned")
            continue
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(["git", "clone", item["url"], str(path)], check=True)
        subprocess.run(["git", "-C", str(path), "checkout", item["rev"]], check=True)


def pin_command(name: str) -> str:
    manifest_path = ROOT / "components.toml"
    components = load_manifest(manifest_path)
    item = next((component for component in components if component["name"] == name), None)
    if item is None:
        raise ValueError(f"unknown component: {name}")
    path = Path(item["path"]) if Path(item["path"]).is_absolute() else ROOT / item["path"]
    status = subprocess.run(
        ["git", "-C", str(path), "status", "--porcelain"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    if status:
        raise ValueError(f"{name}: uncommitted changes")
    head = subprocess.run(
        ["git", "-C", str(path), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    upstream = subprocess.run(
        ["git", "-C", str(path), "rev-parse", "--verify", "@{u}"],
        capture_output=True,
        text=True,
    )
    if upstream.returncode != 0:
        raise ValueError(f"{name}: no upstream, unpushed changes")
    unpushed = subprocess.run(
        ["git", "-C", str(path), "rev-list", "@{u}..HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    if unpushed:
        raise ValueError(f"{name}: unpushed changes")

    text = manifest_path.read_text(encoding="utf-8")
    marker = f'url = "{item["url"]}"\n'
    start = text.find(marker)
    if start == -1:
        raise ValueError(f"{name}: manifest entry not found")
    rev_start = text.find("rev = ", start)
    line_end = text.find("\n", rev_start)
    text = text[:rev_start] + f'rev = "{head}"' + text[line_end:]
    manifest_path.write_text(text, encoding="utf-8")
    return head


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", nargs="?", choices=["env", "sync", "status", "pin"])
    parser.add_argument("name", nargs="?")
    args = parser.parse_args(argv)
    if args.command == "env":
        env_command()
    elif args.command == "sync":
        sync_command()
    elif args.command == "status":
        manifest = load_manifest(ROOT / "components.toml")
        for item in manifest:
            print(item["name"], item["rev"] or "unpinned")
    elif args.command == "pin":
        if not args.name:
            raise ValueError("pin requires a component name")
        print(pin_command(args.name))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
