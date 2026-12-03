#!/usr/bin/env python3
"""Subprocess Adversarial Suite for rust-ingest with RLIMIT_AS memory cap + timeout."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUST_BIN = ROOT / "services" / "rust-ingest" / "target" / "release" / (
    "rust-ingest.exe" if os.name == "nt" else "rust-ingest"
)


def make_pdf_zip_bomb(uncompressed_mb: int = 20) -> bytes:
    payload = b"\x00" * (uncompressed_mb * 1024 * 1024)
    comp = zlib.compress(payload, level=9)
    objs = [
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
        b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n",
        b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Contents 4 0 R >>\nendobj\n",
        f"4 0 obj\n<< /Filter /FlateDecode /Length {len(comp)} >>\nstream\n".encode("ascii")
        + comp
        + b"\nendstream\nendobj\n",
    ]
    out = bytearray(b"%PDF-1.5\n")
    offsets = []
    for obj in objs:
        offsets.append(len(out))
        out.extend(obj)
    xref_pos = len(out)
    out.extend(f"xref\n0 {len(objs) + 1}\n0000000000 65535 f \n".encode("ascii"))
    for off in offsets:
        out.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    out.extend(
        f"trailer\n<< /Size {len(objs) + 1} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode("ascii")
    )
    return bytes(out)


def make_png(width: int, height: int) -> bytes:
    return (
        b"\x89PNG\r\n\x1a\n"
        + (13).to_bytes(4, "big")
        + b"IHDR"
        + width.to_bytes(4, "big")
        + height.to_bytes(4, "big")
        + bytes([8, 2, 0, 0, 0])
        + b"\x00\x00\x00\x00"
    )


def run_isolated(staging_dir: Path, target_file: Path, mem_mb: int = 512) -> tuple[int, dict]:
    def _preexec() -> None:
        if os.name == "posix" and sys.platform == "linux":
            import resource

            limit = mem_mb * 1024 * 1024
            resource.setrlimit(resource.RLIMIT_AS, (limit, limit))

    proc = subprocess.run(
        [
            str(RUST_BIN),
            "--staging-dir",
            str(staging_dir),
            "--inspect-once",
            str(target_file),
        ],
        capture_output=True,
        text=True,
        timeout=5.0,
        preexec_fn=_preexec if (os.name == "posix" and sys.platform == "linux") else None,
    )
    assert proc.returncode in (0, 2), f"Unexpected crash/signal rc={proc.returncode} stderr={proc.stderr}"
    parsed = json.loads(proc.stdout.strip().splitlines()[-1])
    return proc.returncode, parsed


def main() -> int:
    if not RUST_BIN.exists():
        print(f"ERROR: rust-ingest missing at {RUST_BIN}", file=sys.stderr)
        return 1

    with tempfile.TemporaryDirectory(prefix="dp-adv-") as tmp:
        stg = Path(tmp)
        cases = {
            "empty.bin": b"",
            "zip_bomb.pdf": make_pdf_zip_bomb(20),
            "truncated.pdf": b"%PDF-1.7\n1 0 obj\n<< /Length 999999999 >>\nstream\n\x78\x9c",
            "ihdr_bomb.png": make_png(100_000, 100_000),
            "polyglot_zip_pdf.bin": b"PK\x03\x04\x14\x00\x00\x00%PDF-1.7\n",
            "garbage_pdf.pdf": b"%PDF-1.7\n\xff\xfe\x00\x01garbage_no_xref",
        }
        for name, data in cases.items():
            fpath = stg / name
            fpath.write_bytes(data)
            rc, res = run_isolated(stg, fpath)
            assert rc == 2 and res.get("ok") is False, (name, rc, res)
            print(f"  [OK blocked in isolated RLIMIT_AS=512MB] {name} -> {res.get('code')}")

        ok_png = stg / "valid.png"
        ok_png.write_bytes(make_png(640, 480))
        rc, res = run_isolated(stg, ok_png)
        assert rc == 0 and res.get("ok") is True and res.get("mime") == "image/png", (rc, res)
        print("  [OK valid PNG passed isolated subprocess]")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
