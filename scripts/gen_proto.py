#!/usr/bin/env python3
"""Cross-platform Protobuf lint, codegen, and drift-check script."""

from __future__ import annotations

import argparse
import hashlib
import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
GO_GEN_DIR = ROOT / "services" / "go-orchestrator" / "gen"
PY_GEN_DIR = ROOT / "blocks" / "gen"


def find_buf() -> str | None:
    if found := shutil.which("buf"):
        return found
    for candidate in (
        Path("/go/bin/buf"),
        Path.home() / "go" / "bin" / "buf",
        Path.home() / ".local" / "bin" / "buf",
    ):
        if candidate.exists():
            return str(candidate)
    return None


def snapshot_tree(directory: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    if not directory.exists():
        return result
    for path in sorted(directory.rglob("*")):
        if path.is_file() and "__pycache__" not in path.parts:
            rel = path.relative_to(directory).as_posix()
            result[rel] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result


def ensure_py_inits() -> None:
    for pkg in (
        PY_GEN_DIR,
        PY_GEN_DIR / "puzzle",
        PY_GEN_DIR / "puzzle" / "v1",
    ):
        pkg.mkdir(parents=True, exist_ok=True)
        init_file = pkg / "__init__.py"
        if not init_file.exists():
            init_file.write_text("", encoding="utf-8")


def run(cmd: list[str], cwd: Path = ROOT) -> None:
    print(f"+ {' '.join(cmd)}", flush=True)
    subprocess.run(cmd, cwd=cwd, check=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Lint and generate Protobuf stubs.")
    parser.add_argument(
        "--check",
        action="store_true",
        help="Fail if generated stubs differ from committed files (CI drift check).",
    )
    args = parser.parse_args()

    buf = find_buf()
    if not buf:
        print("ERROR: 'buf' CLI not found in PATH or /go/bin/buf.", file=sys.stderr)
        return 1

    before_go = snapshot_tree(GO_GEN_DIR) if args.check else {}
    before_py = snapshot_tree(PY_GEN_DIR) if args.check else {}

    run([buf, "lint"])
    run([buf, "generate"])
    ensure_py_inits()

    if args.check:
        after_go = snapshot_tree(GO_GEN_DIR)
        after_py = snapshot_tree(PY_GEN_DIR)
        if before_go != after_go or before_py != after_py:
            print(
                "ERROR: Protobuf generated files are out of date! Run `python scripts/gen_proto.py`.",
                file=sys.stderr,
            )
            return 1
        print("OK: Protobuf lint passed and generated stubs are up to date.")
    else:
        print("OK: Protobuf lint and generation complete.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
