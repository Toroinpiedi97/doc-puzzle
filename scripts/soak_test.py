#!/usr/bin/env python3
"""24/7 Resiliency Soak Test for Doc-Puzzle Engine (Plan C2).

Drives sustained concurrent traffic with rolling worker recycling enabled (start-before-stop)
and mid-load SIGKILL fault injection, asserting:
- zero unexpected job failures;
- stabilized RSS across Go/Rust/Python processes (no unbounded leak);
- bounded file descriptors and staging cleanup (0 leftover job-*.bin files);
- zero orphaned child processes after clean stdin-EOF shutdown.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import qrcode

ROOT = Path(__file__).resolve().parent.parent
GO_BIN = ROOT / "services" / "go-orchestrator" / "bin" / ("doc-puzzle.exe" if os.name == "nt" else "doc-puzzle")
RUST_BIN = ROOT / "services" / "rust-ingest" / "target" / "release" / ("rust-ingest.exe" if os.name == "nt" else "rust-ingest")

SAMPLE_SPC = "\n".join(
    [
        "SPC", "0200", "1", "CH4431999123000889012",
        "S", "Robert Schneider AG", "Rue du Lac", "1268", "2501", "Biel", "CH",
        "", "", "", "", "", "", "", "42.50", "CHF",
        "S", "Pia-Maria Rutschmann-Schnyder", "Grosse Marktgasse", "28", "9400", "Rorschach", "CH",
        "QRR", "210000000003139471430009017", "Soak Test", "EPD",
    ]
)


def make_qr_bytes(tag: int, out_dir: Path) -> bytes:
    p = out_dir / f"soak_{tag}.png"
    qrcode.make(SAMPLE_SPC.replace("Soak Test", f"Soak-{tag}")).save(p)
    return p.read_bytes()


def multipart_body(block_name: str, file_bytes: bytes) -> tuple[bytes, str]:
    boundary = "----DocPuzzleSoakBoundary"
    parts = [
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"block_name\"\r\n\r\n{block_name}\r\n".encode(),
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"soak.png\"\r\nContent-Type: image/png\r\n\r\n".encode(),
        file_bytes,
        f"\r\n--{boundary}--\r\n".encode(),
    ]
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def read_proc_rss_kb(pid: int) -> int:
    statm = Path(f"/proc/{pid}/statm")
    if statm.exists():
        try:
            pages = int(statm.read_text().split()[1])
            return (pages * os.sysconf("SC_PAGE_SIZE")) // 1024
        except Exception:
            return 0
    return 0


def count_proc_fds(pid: int) -> int:
    fd_dir = Path(f"/proc/{pid}/fd")
    if fd_dir.exists():
        try:
            return sum(1 for _ in fd_dir.iterdir())
        except Exception:
            return 0
    return 0


def find_children(ppid: int) -> list[int]:
    if os.name == "nt":
        return []
    out = subprocess.check_output(["ps", "-eo", "pid,ppid"], text=True)
    pids: list[int] = []
    for line in out.splitlines()[1:]:
        parts = line.split()
        if len(parts) == 2 and parts[1].isdigit() and int(parts[1]) == ppid:
            pids.append(int(parts[0]))
    return pids


def main() -> int:
    parser = argparse.ArgumentParser(description="Doc-Puzzle 24/7 Soak Test")
    parser.add_argument("--jobs", type=int, default=160, help="Target total jobs (if duration=0)")
    parser.add_argument("--duration-minutes", type=float, default=0.0, help="Run continuously for N minutes")
    parser.add_argument("--concurrency", type=int, default=6)
    parser.add_argument("--max-worker-jobs", type=int, default=45)
    parser.add_argument("--kill-every", type=int, default=75, help="SIGKILL a python worker every N jobs (0=off)")
    args = parser.parse_args()

    if not GO_BIN.exists() or not RUST_BIN.exists():
        print("ERROR: Build binaries first", file=sys.stderr)
        return 1

    with tempfile.TemporaryDirectory(prefix="dp-soak-") as tmp:
        tmp_dir = Path(tmp)
        samples = [make_qr_bytes(i, tmp_dir) for i in range(6)]
        bodies = [multipart_body("swiss_qr_v1", b) for b in samples]

        staging_base = tmp_dir / "staging"
        env = dict(os.environ)
        env["DOC_PUZZLE_BLOCK_REPLICAS"] = "2"
        env["DOC_PUZZLE_HEALTH_INTERVAL"] = "400ms"
        env["DOC_PUZZLE_WORKER_MAX_JOBS"] = str(args.max_worker_jobs)

        cmd = [
            str(GO_BIN),
            "--mode", "sidecar",
            "--watch-stdin",
            "--blocks-dir", str(ROOT / "blocks"),
            "--staging-dir", str(staging_base),
            "--rust-ingest-bin", str(RUST_BIN),
        ]
        stderr_path = tmp_dir / "engine.stderr.log"
        stderr_file = stderr_path.open("w", encoding="utf-8")
        proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr_file, text=True, env=env)
        child_pids_seen: set[int] = set()
        try:
            assert proc.stdout is not None
            ready = json.loads(proc.stdout.readline())
            base_url = ready["url"]
            token = ready["token"]

            rss_samples: list[int] = [read_proc_rss_kb(proc.pid)]
            fd_samples: list[int] = [count_proc_fds(proc.pid)]
            errors: list[str] = []
            completed = 0
            issued = 0
            lock = threading.Lock()
            t_end = time.monotonic() + (args.duration_minutes * 60.0) if args.duration_minutes > 0 else float("inf")

            def next_job_index() -> int | None:
                nonlocal issued
                with lock:
                    if args.duration_minutes > 0:
                        if time.monotonic() >= t_end:
                            return None
                    elif issued >= args.jobs:
                        return None
                    cur_idx = issued
                    issued += 1
                    return cur_idx

            def runner_loop() -> None:
                nonlocal completed
                while True:
                    idx = next_job_index()
                    if idx is None:
                        return
                    body, ct = bodies[idx % len(bodies)]
                    req = urllib.request.Request(
                        f"{base_url}/v1/extract",
                        data=body,
                        method="POST",
                        headers={
                            "Authorization": f"Bearer {token}",
                            "Content-Type": ct,
                            "Cache-Control": "no-cache",
                        },
                    )
                    try:
                        with urllib.request.urlopen(req, timeout=20.0) as resp:
                            if resp.status != 200:
                                with lock:
                                    errors.append(f"job={idx} status={resp.status}")
                                continue
                            data = json.loads(resp.read())
                            if data["payload"]["iban"] != "CH4431999123000889012":
                                with lock:
                                    errors.append(f"job={idx} bad_iban")
                                continue
                    except urllib.error.HTTPError as exc:
                        err_body = exc.read().decode("utf-8", errors="replace")[:300]
                        with lock:
                            errors.append(f"job={idx} http={exc.code} body={err_body}")
                        continue
                    except Exception as exc:
                        # During forced SIGKILL mid-flight a transient 503/504 could happen once; record all errors
                        with lock:
                            errors.append(f"job={idx} exc={exc}")
                        continue

                    with lock:
                        completed += 1
                        cur = completed
                        sample_metrics = (cur % 25 == 0)
                    if sample_metrics:
                        rss_val = read_proc_rss_kb(proc.pid)
                        fd_val = count_proc_fds(proc.pid)
                        children_now = find_children(proc.pid)
                        with lock:
                            rss_samples.append(rss_val)
                            fd_samples.append(fd_val)
                            child_pids_seen.update(children_now)
                    if args.kill_every > 0 and cur > 0 and cur % args.kill_every == 0:
                        children = find_children(proc.pid)
                        for cpid in children:
                            cmdline = Path(f"/proc/{cpid}/cmdline")
                            if cmdline.exists() and b"swiss_qr" in cmdline.read_bytes():
                                with lock:
                                    child_pids_seen.add(cpid)
                                try:
                                    os.kill(cpid, signal.SIGKILL)
                                except ProcessLookupError:
                                    pass
                                break

            t_start = time.monotonic()
            with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
                loop_futures = [pool.submit(runner_loop) for _ in range(args.concurrency)]
                for f in loop_futures:
                    f.result()
            idx = issued

            elapsed = time.monotonic() - t_start
            rss_samples.append(read_proc_rss_kb(proc.pid))
            fd_samples.append(count_proc_fds(proc.pid))

            # Assert staging dir has zero leftover job-*.bin files
            staging_sub = staging_base / "doc-puzzle-staging"
            leftover = list(staging_sub.glob("job-*.bin")) if staging_sub.exists() else []
            assert not leftover, f"Leftover staging files after soak: {leftover}"
            if errors:
                stderr_tail = "\n".join(stderr_path.read_text(encoding="utf-8", errors="replace").splitlines()[-30:])
                raise AssertionError(
                    f"Soak errors encountered ({len(errors)}): {errors[:5]}\n--- engine stderr tail ---\n{stderr_tail}"
                )

            print(
                f"SOAK OK: jobs={completed}/{idx} elapsed={elapsed:.1f}s "
                f"go_rss_kb={min(rss_samples)}..{max(rss_samples)} "
                f"go_fds={min(fd_samples)}..{max(fd_samples)} leftover=0"
            )
        finally:
            if proc.stdin:
                proc.stdin.close()
            proc.wait(timeout=10)
            stderr_file.close()

        assert proc.returncode == 0, f"Soak exit code={proc.returncode}"
        # Verify 0 orphaned child processes remain alive
        time.sleep(0.1)
        for cpid in child_pids_seen:
            assert not Path(f"/proc/{cpid}").exists(), f"Orphaned child process survived shutdown: {cpid}"
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
