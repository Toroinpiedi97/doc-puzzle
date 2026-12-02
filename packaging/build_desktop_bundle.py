#!/usr/bin/env python3
"""Assemble a self-contained Tauri desktop sidecar + resources bundle for Doc-Puzzle."""

from __future__ import annotations

import argparse
import os
import platform
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def detect_target_triple() -> str:
    sys_name = platform.system().lower()
    machine = platform.machine().lower()
    arch_map = {
        "x86_64": "x86_64",
        "amd64": "x86_64",
        "arm64": "aarch64",
        "aarch64": "aarch64",
    }
    arch = arch_map.get(machine, machine)
    if sys_name == "linux":
        return f"{arch}-unknown-linux-gnu"
    if sys_name == "darwin":
        return f"{arch}-apple-darwin"
    if sys_name == "windows":
        return f"{arch}-pc-windows-msvc"
    return f"{arch}-unknown-{sys_name}"


def copy_blocks(dst_blocks: Path) -> None:
    if dst_blocks.exists():
        shutil.rmtree(dst_blocks)
    dst_blocks.mkdir(parents=True, exist_ok=True)

    def ignore_patterns(_dir: str, names: list[str]) -> set[str]:
        ignored = {".venv", "__pycache__", ".pytest_cache", "_template"}
        return {n for n in names if n in ignored or n.startswith("test_") or n.endswith(".pyc")}

    shutil.copytree(ROOT / "blocks", dst_blocks, dirs_exist_ok=True, ignore=ignore_patterns)


def main() -> int:
    parser = argparse.ArgumentParser(description="Assemble Doc-Puzzle Tauri desktop bundle.")
    parser.add_argument("--out", required=True, help="Output directory for binaries/ and resources/")
    parser.add_argument("--triple", default=detect_target_triple(), help="Rust/Tauri target triple")
    parser.add_argument("--python-standalone", default="", help="Optional path to extracted python-build-standalone dir")
    args = parser.parse_args()

    out_dir = Path(args.out).resolve()
    bin_dir = out_dir / "binaries"
    res_dir = out_dir / "resources" / "doc-puzzle"
    bin_dir.mkdir(parents=True, exist_ok=True)
    res_dir.mkdir(parents=True, exist_ok=True)

    ext = ".exe" if "windows" in args.triple else ""
    go_src = ROOT / "services" / "go-orchestrator" / "bin" / f"doc-puzzle{ext}"
    rust_src = ROOT / "services" / "rust-ingest" / "target" / "release" / f"rust-ingest{ext}"

    for label, src, base_name in (
        ("doc-puzzle", go_src, "doc-puzzle"),
        ("rust-ingest", rust_src, "rust-ingest"),
    ):
        if not src.exists():
            print(f"ERROR: Missing compiled {label} binary at {src}", file=sys.stderr)
            return 1
        dst = bin_dir / f"{base_name}-{args.triple}{ext}"
        shutil.copy2(src, dst)
        if os.name != "nt":
            os.chmod(dst, 0o755)
        print(f"Copied {dst.relative_to(out_dir)}")

    copy_blocks(res_dir / "blocks")
    print(f"Copied blocks -> {(res_dir / 'blocks').relative_to(out_dir)}")

    if args.python_standalone:
        py_src = Path(args.python_standalone).resolve()
        if not py_src.exists():
            print(f"ERROR: python-standalone dir not found: {py_src}", file=sys.stderr)
            return 1
        py_dst = res_dir / "python"
        if py_dst.exists():
            shutil.rmtree(py_dst)
        shutil.copytree(py_src, py_dst)
        print(f"Copied python-standalone -> {py_dst.relative_to(out_dir)}")
    else:
        print("NOTE: --python-standalone not provided; copy python-build-standalone into resources/doc-puzzle/python/ before release.")

    print(f"OK: Desktop bundle ready at {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
