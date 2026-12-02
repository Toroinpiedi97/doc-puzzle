#!/usr/bin/env python3
"""Reproducible Performance Benchmark for Doc-Puzzle Engine (Plan A)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from PIL import Image
import qrcode

ROOT = Path(__file__).resolve().parent.parent
GO_BIN = ROOT / "services" / "go-orchestrator" / "bin" / ("doc-puzzle.exe" if os.name == "nt" else "doc-puzzle")
RUST_BIN = ROOT / "services" / "rust-ingest" / "target" / "release" / ("rust-ingest.exe" if os.name == "nt" else "rust-ingest")

SAMPLE_SPC = "\n".join(
    [
        "SPC",
        "0200",
        "1",
        "CH4431999123000889012",
        "S",
        "Robert Schneider AG",
        "Rue du Lac",
        "1268",
        "2501",
        "Biel",
        "CH",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "1949.75",
        "CHF",
        "S",
        "Pia-Maria Rutschmann-Schnyder",
        "Grosse Marktgasse",
        "28",
        "9400",
        "Rorschach",
        "CH",
        "QRR",
        "210000000003139471430009017",
        "Benchmark",
        "EPD",
    ]
)


def make_multipage_pdf(out_path: Path, unique_tag: str = "0") -> bytes:
    p0 = Image.new("RGB", (595, 842), "white")
    p1 = Image.new("RGB", (595, 842), "white")
    p2 = Image.new("RGB", (595, 842), "white")
    spc = SAMPLE_SPC.replace("Benchmark", f"Benchmark-{unique_tag}")
    qr = qrcode.make(spc).convert("RGB").resize((240, 240))
    p2.paste(qr, (180, 520))
    p0.save(out_path, "PDF", save_all=True, append_images=[p1, p2])
    return out_path.read_bytes()


def multipart_body(block_name: str, file_bytes: bytes, filename: str = "bill.pdf") -> tuple[bytes, str]:
    boundary = "----DocPuzzleBenchBoundary"
    parts = [
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"block_name\"\r\n\r\n{block_name}\r\n".encode("utf-8"),
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\nContent-Type: application/pdf\r\n\r\n".encode("utf-8"),
        file_bytes,
        f"\r\n--{boundary}--\r\n".encode("utf-8"),
    ]
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def multipart_batch_body(
    block_name: str, files: list[tuple[str, bytes]]
) -> tuple[bytes, str]:
    boundary = "----DocPuzzleBenchBatchBoundary"
    parts = [
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"block_name\"\r\n\r\n{block_name}\r\n".encode("utf-8"),
    ]
    for fname, fbytes in files:
        parts.append(
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"files\"; filename=\"{fname}\"\r\nContent-Type: application/pdf\r\n\r\n".encode("utf-8")
        )
        parts.append(fbytes)
        parts.append(b"\r\n")
    parts.append(f"--{boundary}--\r\n".encode("utf-8"))
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def call_extract(base_url: str, token: str, pdf_bytes: bytes, no_cache: bool = False) -> tuple[float, str, dict]:
    body, ct = multipart_body("swiss_qr_v1", pdf_bytes)
    headers = {"Authorization": f"Bearer {token}", "Content-Type": ct}
    if no_cache:
        headers["Cache-Control"] = "no-cache"
    req = urllib.request.Request(f"{base_url}/v1/extract", data=body, method="POST", headers=headers)
    t0 = time.perf_counter()
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        st = resp.headers.get("Server-Timing", "")
        return elapsed_ms, st, json.loads(raw)


def call_extract_batch(
    base_url: str, token: str, pdfs: list[bytes], no_cache: bool = True
) -> tuple[float, float, int]:
    body, ct = multipart_batch_body(
        "swiss_qr_v1", [(f"doc_{i}.pdf", b) for i, b in enumerate(pdfs)]
    )
    headers = {"Authorization": f"Bearer {token}", "Content-Type": ct}
    if no_cache:
        headers["Cache-Control"] = "no-cache"
    req = urllib.request.Request(f"{base_url}/v1/extract/batch", data=body, method="POST", headers=headers)
    t0 = time.perf_counter()
    ttfr_ms = 0.0
    items = 0
    with urllib.request.urlopen(req, timeout=60) as resp:
        for raw_line in resp:
            line = raw_line.decode("utf-8", errors="replace").strip()
            if line == "event: batch_item":
                items += 1
                if ttfr_ms == 0.0:
                    ttfr_ms = (time.perf_counter() - t0) * 1000.0
    total_ms = (time.perf_counter() - t0) * 1000.0
    return ttfr_ms, total_ms, items


def run_bench(replicas: int, transport: str, pdfs: list[bytes], run_batch: bool = False) -> dict:
    with tempfile.TemporaryDirectory(prefix=f"dp-bench-r{replicas}-{transport}-") as tmp:
        env = dict(os.environ)
        env["DOC_PUZZLE_BLOCK_REPLICAS"] = str(replicas)
        env["DOC_PUZZLE_IPC_TRANSPORT"] = transport
        cmd = [
            str(GO_BIN),
            "--mode",
            "sidecar",
            "--watch-stdin",
            "--blocks-dir",
            str(ROOT / "blocks"),
            "--rust-ingest-bin",
            str(RUST_BIN),
        ]
        t_boot0 = time.perf_counter()
        proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
        try:
            assert proc.stdout is not None
            ready = json.loads(proc.stdout.readline())
            boot_ms = (time.perf_counter() - t_boot0) * 1000.0
            base_url = ready["url"]
            token = ready["token"]

            # 1. Cold cache-miss single 3-page PDF
            miss_ms, miss_st, _ = call_extract(base_url, token, pdfs[0])

            # 2. Warm cache-hit same 3-page PDF
            hit_ms, hit_st, _ = call_extract(base_url, token, pdfs[0])

            # 3. 8 concurrent IDENTICAL requests (singleflight coalescing, cache bypassed via fresh doc)
            t_sf0 = time.perf_counter()
            with ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(lambda _: call_extract(base_url, token, pdfs[1]), range(8)))
            sf_ms = (time.perf_counter() - t_sf0) * 1000.0

            # 4. 8 concurrent UNIQUE 3-page PDFs (measures true worker-pool throughput)
            t_par0 = time.perf_counter()
            with ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(lambda b: call_extract(base_url, token, b, no_cache=True), pdfs[2:10]))
            par_ms = (time.perf_counter() - t_par0) * 1000.0

            batch_ttfr_ms = 0.0
            batch_total_ms = 0.0
            batch_items = 0
            if run_batch:
                batch_ttfr_ms, batch_total_ms, batch_items = call_extract_batch(
                    base_url, token, pdfs, no_cache=True
                )

            # Fetch /v1/metrics snapshot
            mreq = urllib.request.Request(f"{base_url}/v1/metrics", headers={"Authorization": f"Bearer {token}"})
            with urllib.request.urlopen(mreq, timeout=5) as mresp:
                metrics = json.loads(mresp.read())

            return {
                "replicas": replicas,
                "transport": transport,
                "boot_ms": boot_ms,
                "miss_ms": miss_ms,
                "miss_st": miss_st,
                "hit_ms": hit_ms,
                "hit_st": hit_st,
                "singleflight_8x_ms": sf_ms,
                "parallel_8_unique_ms": par_ms,
                "batch_ttfr_ms": batch_ttfr_ms,
                "batch_total_ms": batch_total_ms,
                "batch_items": batch_items,
                "metrics": metrics,
            }
        finally:
            if proc.stdin:
                proc.stdin.close()
            proc.wait(timeout=10)


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="dp-bench-pdfs-") as tmp:
        pdfs = [make_multipage_pdf(Path(tmp) / f"bill_{i}.pdf", str(i)) for i in range(10)]

    r1_tcp = run_bench(1, "tcp", pdfs)
    r1_uds = run_bench(1, "uds", pdfs)
    r2_uds = run_bench(2, "uds", pdfs, run_batch=True)

    print("\n=== Doc-Puzzle Performance Benchmark (3-page Swiss QR PDFs) ===")
    for r in (r1_tcp, r1_uds, r2_uds):
        print(f"\n[replicas={r['replicas']} transport={r['transport']}]")
        print(f"  Boot (parallel)          : {r['boot_ms']:.1f} ms")
        print(f"  Single PDF (cache MISS)  : {r['miss_ms']:.1f} ms  | Server-Timing: {r['miss_st']}")
        print(f"  Single PDF (cache HIT)   : {r['hit_ms']:.2f} ms  | Server-Timing: {r['hit_st']}")
        print(f"  8x Identical (singlefl.) : {r['singleflight_8x_ms']:.1f} ms")
        print(f"  8x Unique PDFs parallel  : {r['parallel_8_unique_ms']:.1f} ms")
        if r["batch_items"] > 0:
            print(
                f"  10-doc Batch SSE stream  : TTFR={r['batch_ttfr_ms']:.1f} ms | "
                f"total={r['batch_total_ms']:.1f} ms ({r['batch_items']} items)"
            )
        m = r["metrics"]
        print(
            f"  Metrics                  : jobs={m['jobs_total']} cache_hits={m['cache_hits']} "
            f"coalesced={m['singleflight_coalesced_total']} "
            f"ingest_p50={m['latencies']['ingest']['p50_ms']:.2f}ms "
            f"extract_p50={m['latencies']['extract']['p50_ms']:.1f}ms"
        )

    speedup_cache = r1_uds["miss_ms"] / max(r1_uds["hit_ms"], 0.01)
    speedup_pool = r1_uds["parallel_8_unique_ms"] / max(r2_uds["parallel_8_unique_ms"], 0.01)
    print("\nSummary:")
    print(f"  Cache Hit speedup        : {speedup_cache:.1f}x")
    print(f"  Replicas 1 -> 2 speedup  : {speedup_pool:.2f}x on 8 unique 3-page PDFs (UDS)")
    print(
        f"  IPC ingest p50 (TCP/UDS) : "
        f"{r1_tcp['metrics']['latencies']['ingest']['p50_ms']:.2f} ms (TCP) vs "
        f"{r1_uds['metrics']['latencies']['ingest']['p50_ms']:.2f} ms (UDS)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
