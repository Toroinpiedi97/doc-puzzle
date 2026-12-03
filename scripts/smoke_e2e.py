#!/usr/bin/env python3
"""Cross-platform End-to-End Smoke + Fault-Injection Suite for Doc-Puzzle Engine."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BLOCKS_VENV_PY = ROOT / "blocks" / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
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
        "Smoke E2E",
        "EPD",
    ]
)


def make_swiss_qr_png(out_path: Path) -> None:
    import qrcode

    qrcode.make(SAMPLE_SPC).save(out_path)


def multipart_body(block_name: str, file_bytes: bytes, filename: str = "doc.png") -> tuple[bytes, str]:
    boundary = "----DocPuzzleSmokeBoundary7e9a"
    parts = [
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"block_name\"\r\n\r\n{block_name}\r\n".encode("utf-8"),
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n".encode("utf-8"),
        file_bytes,
        f"\r\n--{boundary}--\r\n".encode("utf-8"),
    ]
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def multipart_batch_body(
    block_name: str, files: list[tuple[str, bytes]]
) -> tuple[bytes, str]:
    boundary = "----DocPuzzleSmokeBatchBoundary9c1f"
    parts = [
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"block_name\"\r\n\r\n{block_name}\r\n".encode("utf-8"),
    ]
    for fname, fbytes in files:
        parts.append(
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"files\"; filename=\"{fname}\"\r\nContent-Type: application/octet-stream\r\n\r\n".encode("utf-8")
        )
        parts.append(fbytes)
        parts.append(b"\r\n")
    parts.append(f"--{boundary}--\r\n".encode("utf-8"))
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def http_req(
    url: str,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    data: bytes | None = None,
    timeout: float = 20.0,
) -> tuple[int, bytes]:
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as err:
        return err.code, err.read()


def find_swiss_qr_pid() -> int | None:
    if os.name == "nt":
        return None
    out = subprocess.check_output(["ps", "-eo", "pid,args"], text=True)
    for line in out.splitlines():
        if "blocks.swiss_qr.handler" in line and "python" in line:
            return int(line.strip().split()[0])
    return None


def main() -> int:
    if not GO_BIN.exists():
        print(f"ERROR: Go binary missing at {GO_BIN}", file=sys.stderr)
        return 1
    if not RUST_BIN.exists():
        print(f"ERROR: Rust binary missing at {RUST_BIN}", file=sys.stderr)
        return 1

    with tempfile.TemporaryDirectory(prefix="dp-smoke-") as tmp:
        tmp_dir = Path(tmp)
        runtime_file = tmp_dir / "runtime.json"
        staging_base = tmp_dir / "staging_base"
        staging_sub = staging_base / "doc-puzzle-staging"
        staging_sub.mkdir(parents=True, exist_ok=True)
        (staging_sub / ".doc-puzzle-staging-marker").write_text("doc-puzzle-staging-v1\n", encoding="utf-8")
        (staging_sub / "job-orphan-crash.bin").write_bytes(b"orphan")
        (staging_sub / "keep.txt").write_text("do-not-delete", encoding="utf-8")

        png_path = tmp_dir / "swiss_qr.png"
        make_swiss_qr_png(png_path)
        png_bytes = png_path.read_bytes()

        allowed_dir = tmp_dir / "allowed_local"
        allowed_dir.mkdir(parents=True, exist_ok=True)
        local_ok_path = allowed_dir / "local_bill.png"
        local_ok_path.write_bytes(png_bytes)

        cmd = [
            str(GO_BIN),
            "--mode",
            "sidecar",
            "--watch-stdin",
            "--runtime-file",
            str(runtime_file),
            "--blocks-dir",
            str(ROOT / "blocks"),
            "--staging-dir",
            str(staging_base),
            "--rust-ingest-bin",
            str(RUST_BIN),
            "--allow-local-roots",
            str(allowed_dir),
        ]

        print("+ Starting doc-puzzle sidecar (--watch-stdin)...", flush=True)
        proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            assert proc.stdout is not None
            ready_line = proc.stdout.readline()
            ready = json.loads(ready_line)
            assert ready.get("puzzle_ready") is True, ready
            base_url = ready["url"]
            token = ready["token"]
            auth_hdr = {"Authorization": f"Bearer {token}"}
            print(f"  -> Ready at {base_url} (runtime.json exists={runtime_file.exists()})", flush=True)

            # 1. Verify staging selective recovery (job-orphan-crash.bin removed, keep.txt intact)
            assert not (staging_sub / "job-orphan-crash.bin").exists(), "Orphan job file was not cleaned!"
            assert (staging_sub / "keep.txt").exists(), "Unrelated file in staging was deleted!"

            # 2. Health + Dynamic Block Discovery
            st, body = http_req(f"{base_url}/v1/health", headers=auth_hdr)
            assert st == 200, (st, body)
            health = json.loads(body)
            assert health["ingest"] is True and health["blocks"]["swiss_qr_v1"] is True, health

            st, body = http_req(f"{base_url}/v1/blocks", headers=auth_hdr)
            assert st == 200, (st, body)
            blocks = json.loads(body)["blocks"]
            assert any(b["name"] == "swiss_qr_v1" for b in blocks), blocks

            st, rel_body = http_req(f"{base_url}/v1/admin/reload", method="POST", headers=auth_hdr)
            assert st == 200, (st, rel_body)
            rel_rep = json.loads(rel_body)
            assert rel_rep.get("errors") is None, rel_rep

            st, _ = http_req(f"{base_url}/dev", headers=auth_hdr)
            assert st == 404, f"expected /dev disabled by default (404), got {st}"

            # 3. Security checks: 401 without Bearer, 403 disallowed Origin, 403 spoofed Host
            st, _ = http_req(f"{base_url}/v1/blocks")
            assert st == 401, f"Expected 401, got {st}"

            st, _ = http_req(f"{base_url}/v1/blocks", headers={**auth_hdr, "Origin": "https://evil.example"})
            assert st == 403, f"Expected 403 for Origin, got {st}"

            st, _ = http_req(f"{base_url}/v1/blocks", headers={**auth_hdr, "Host": "evil.attacker.com:8080"})
            assert st == 403, f"Expected 403 for Host, got {st}"

            # 4. Invalid input: ZIP renamed .pdf -> 415 Unsupported Media Type
            zip_body, zip_ct = multipart_body("swiss_qr_v1", b"PK\x03\x04\x14\x00\x00\x00", "evil.pdf")
            st, err_body = http_req(
                f"{base_url}/v1/extract",
                method="POST",
                headers={**auth_hdr, "Content-Type": zip_ct},
                data=zip_body,
            )
            assert st == 415, f"Expected 415 for ZIP-as-PDF, got {st}: {err_body!r}"

            # 5. Sync 1-shot POST /v1/extract on real Swiss QR PNG + W3C traceparent/X-Request-Id check
            ok_body, ok_ct = multipart_body("swiss_qr_v1", png_bytes, "bill.png")
            req_traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
            req_id = "smoke-req-c1"
            req = urllib.request.Request(
                f"{base_url}/v1/extract",
                data=ok_body,
                method="POST",
                headers={
                    **auth_hdr,
                    "Content-Type": ok_ct,
                    "traceparent": req_traceparent,
                    "X-Request-Id": req_id,
                },
            )
            with urllib.request.urlopen(req, timeout=20.0) as resp:
                assert resp.status == 200
                assert resp.headers.get("traceparent") == req_traceparent
                assert resp.headers.get("X-Request-Id") == req_id
                res = json.loads(resp.read())
            assert res["payload"]["iban"] == "CH4431999123000889012"
            assert res["payload"]["amount"] == "1949.75"
            assert res["confidence"] == 1.0, res
            assert res["payload"]["decode_stage"] == "zxing_full", res["payload"]
            print("  -> Sync /v1/extract + W3C traceparent/X-Request-Id OK", flush=True)

            # 6. Concurrent requests on max_concurrency=1 block (both must succeed)
            def do_sync() -> int:
                b, ct = multipart_body("swiss_qr_v1", png_bytes, "conc.png")
                code, _ = http_req(
                    f"{base_url}/v1/extract",
                    method="POST",
                    headers={**auth_hdr, "Content-Type": ct},
                    data=b,
                )
                return code

            with ThreadPoolExecutor(max_workers=2) as pool:
                codes = list(pool.map(lambda _: do_sync(), range(2)))
            assert codes == [200, 200], f"Concurrent requests failed: {codes}"
            print("  -> Concurrency (2x max_concurrency=1) OK", flush=True)

            # 7. Async POST /v1/jobs + SSE /stream + Polling GET /v1/jobs/{id}
            b_async, ct_async = multipart_body("swiss_qr_v1", png_bytes, "async.png")
            st, job_bytes = http_req(
                f"{base_url}/v1/jobs",
                method="POST",
                headers={**auth_hdr, "Content-Type": ct_async, "Idempotency-Key": "smoke-1"},
                data=b_async,
            )
            assert st == 202, (st, job_bytes)
            job_id = json.loads(job_bytes)["job_id"]

            st, sse_bytes = http_req(f"{base_url}/v1/jobs/{job_id}/stream", headers=auth_hdr)
            assert st == 200 and b'"status":"COMPLETED"' in sse_bytes, (st, sse_bytes)

            st, snap_bytes = http_req(f"{base_url}/v1/jobs/{job_id}", headers=auth_hdr)
            assert st == 200 and json.loads(snap_bytes)["status"] == "COMPLETED"
            print("  -> Async + SSE + Polling OK", flush=True)

            # 8. DELETE /v1/jobs/{id}
            b_del, ct_del = multipart_body("swiss_qr_v1", png_bytes, "del.png")
            st, del_job_bytes = http_req(
                f"{base_url}/v1/jobs",
                method="POST",
                headers={**auth_hdr, "Content-Type": ct_del},
                data=b_del,
            )
            assert st == 202
            del_id = json.loads(del_job_bytes)["job_id"]
            st, _ = http_req(f"{base_url}/v1/jobs/{del_id}", method="DELETE", headers=auth_hdr)
            assert st == 200

            # 9. Batch streaming SSE POST /v1/extract/batch (2 valid + 1 invalid ZIP-as-PDF)
            batch_body, batch_ct = multipart_batch_body(
                "swiss_qr_v1",
                [
                    ("b1.png", png_bytes),
                    ("bad.pdf", b"PK\x03\x04\x14\x00\x00\x00"),
                    ("b2.png", png_bytes),
                ],
            )
            st, batch_sse = http_req(
                f"{base_url}/v1/extract/batch",
                method="POST",
                headers={**auth_hdr, "Content-Type": batch_ct},
                data=batch_body,
            )
            assert st == 200, (st, batch_sse)
            sse_text = batch_sse.decode("utf-8")
            assert sse_text.count("event: batch_item") == 3, sse_text
            assert "event: batch_summary" in sse_text, sse_text
            assert '"succeeded":2' in sse_text and '"failed":1' in sse_text, sse_text
            print("  -> Batch SSE /v1/extract/batch (2 OK + 1 partial error) OK", flush=True)

            # 10. Local fast-path POST /v1/extract/local (allowed 200 + outside allowlist 403)
            local_ok_payload = json.dumps(
                {"block_name": "swiss_qr_v1", "file_path": str(local_ok_path)}
            ).encode("utf-8")
            st, local_res = http_req(
                f"{base_url}/v1/extract/local",
                method="POST",
                headers={**auth_hdr, "Content-Type": "application/json"},
                data=local_ok_payload,
            )
            assert st == 200, (st, local_res)
            assert json.loads(local_res)["payload"]["iban"] == "CH4431999123000889012"

            local_denied_payload = json.dumps(
                {"block_name": "swiss_qr_v1", "file_path": str(png_path)}
            ).encode("utf-8")
            st, denied_res = http_req(
                f"{base_url}/v1/extract/local",
                method="POST",
                headers={**auth_hdr, "Content-Type": "application/json"},
                data=local_denied_payload,
            )
            assert st == 403, f"Expected 403 for outside allowlist path, got {st}: {denied_res!r}"
            print("  -> Local fast-path /v1/extract/local (allowlist 200 + denied 403) OK", flush=True)

            # 11. Fault Injection: kill -9 Python worker and verify auto-restart + recovery
            py_pid = find_swiss_qr_pid()
            if py_pid is not None:
                print(f"  -> Fault injection: SIGKILL swiss_qr worker pid={py_pid}", flush=True)
                os.kill(py_pid, signal.SIGKILL)
                # Wait briefly for supervisor auto-restart
                recovered = False
                for _ in range(40):
                    time.sleep(0.15)
                    st_h, body_h = http_req(f"{base_url}/v1/health", headers=auth_hdr)
                    if st_h == 200 and json.loads(body_h)["blocks"]["swiss_qr_v1"] is True:
                        recovered = True
                        break
                assert recovered, "Worker did not auto-recover after SIGKILL"

                b_after, ct_after = multipart_body("swiss_qr_v1", png_bytes, "after_kill.png")
                st_after, _ = http_req(
                    f"{base_url}/v1/extract",
                    method="POST",
                    headers={**auth_hdr, "Content-Type": ct_after},
                    data=b_after,
                )
                assert st_after == 200, f"Extraction after worker kill failed: {st_after}"
                print("  -> Fault injection recovery OK", flush=True)

        finally:
            if proc.stdin:
                proc.stdin.close()
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()

        assert proc.returncode == 0, f"Expected clean exit 0 on stdin EOF, got {proc.returncode}"
        assert not runtime_file.exists(), "runtime.json was not cleaned up on shutdown"
        print("OK: All E2E smoke + fault-injection + stdin-EOF shutdown checks passed!", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
