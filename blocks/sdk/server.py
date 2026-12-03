from __future__ import annotations

import hmac
import json
import logging
import os
import signal
import sys
import threading
from concurrent import futures
from pathlib import Path
from typing import TYPE_CHECKING, Any

import grpc
from grpc_health.v1 import health, health_pb2, health_pb2_grpc
from puzzle.v1 import pipeline_pb2 as pb
from puzzle.v1 import pipeline_pb2_grpc as pb_grpc
from pydantic import ValidationError

from blocks.sdk.base import BaseExtractionBlock, BlockContext, BlockError, resolve_file_uri

logger = logging.getLogger("puzzle.sdk")

if TYPE_CHECKING:
    _BaseServerInterceptor = grpc.ServerInterceptor[Any, Any]
else:
    _BaseServerInterceptor = grpc.ServerInterceptor


class InternalTokenInterceptor(_BaseServerInterceptor):
    def __init__(self, expected_token: str | None) -> None:
        self._expected = expected_token

    def intercept_service(self, continuation: Any, handler_call_details: Any) -> Any:
        if not self._expected:
            return continuation(handler_call_details)

        metadata = dict(handler_call_details.invocation_metadata or ())
        provided = metadata.get("x-puzzle-internal-token", "")
        if not isinstance(provided, str) or not hmac.compare_digest(provided, self._expected):
            def unauthenticated_behavior(request: Any, context: grpc.ServicerContext) -> None:
                context.abort(grpc.StatusCode.UNAUTHENTICATED, "Token interno non valido")

            return grpc.unary_unary_rpc_method_handler(unauthenticated_behavior)

        return continuation(handler_call_details)


class BlockServicer(pb_grpc.ExtractionBlockServiceServicer):
    def __init__(self, block: BaseExtractionBlock[Any], staging_dir: Path | None = None) -> None:
        self._block = block
        self._staging_dir = staging_dir.resolve() if staging_dir else None

    def Describe(self, request: pb.DescribeRequest, context: grpc.ServicerContext) -> pb.DescribeResponse:
        schema = self._block.output_model.model_json_schema(mode="serialization")
        return pb.DescribeResponse(
            name=self._block.name,
            version=self._block.version,
            description=self._block.description,
            supported_mimes=list(self._block.supported_mimes),
            output_json_schema=json.dumps(schema, ensure_ascii=False),
            needs_text=self._block.needs_text,
        )

    def Extract(self, request: pb.ExtractRequest, context: grpc.ServicerContext) -> pb.ExtractResponse:
        inv_meta = dict(context.invocation_metadata() or ())
        req_id = str(inv_meta.get("x-request-id", ""))[:64]
        traceparent = str(inv_meta.get("traceparent", ""))[:64]

        if not context.is_active():
            return pb.ExtractResponse(
                block_name=self._block.name,
                error=pb.DomainError(
                    kind=pb.ERROR_KIND_TRANSIENT,
                    code="RPC_CANCELED",
                    message="Richiesta annullata dal chiamante",
                ),
            )

        try:
            file_path = resolve_file_uri(request.file_uri)
            if self._staging_dir is not None:
                resolved = file_path.resolve(strict=True)
                if not resolved.is_relative_to(self._staging_dir):
                    return pb.ExtractResponse(
                        block_name=self._block.name,
                        error=pb.DomainError(
                            kind=pb.ERROR_KIND_SECURITY,
                            code="BLOCK_PATH_OUTSIDE_STAGING",
                            message="Percorso file esterno alla directory di staging autorizzata",
                        ),
                    )
                file_path = resolved

            ctx = BlockContext(
                job_id=request.job_id,
                file_uri=request.file_uri,
                file_path=file_path,
                mime=request.detected_mime,
                pre_extracted_text=request.pre_extracted_text,
                hints=dict(request.hints),
                is_active=context.is_active,
                time_remaining=context.time_remaining,
                request_id=req_id,
                traceparent=traceparent,
            )
            result = self._block.process(ctx)
            return pb.ExtractResponse(
                block_name=self._block.name,
                payload_json=result.data.model_dump_json(),
                confidence=max(0.0, min(1.0, float(result.confidence))),
            )

        except ValidationError as exc:
            # Privacy (nLPD): log only error types and field locations, never raw values.
            safe_locs = [
                {"type": e.get("type"), "loc": e.get("loc")}
                for e in exc.errors()
            ]
            logger.warning(
                "Schema mismatch job=%s request_id=%s details=%s",
                request.job_id,
                req_id,
                safe_locs,
            )
            first_msg = exc.errors()[0]["msg"] if exc.errors() else "Schema non valido"
            return pb.ExtractResponse(
                block_name=self._block.name,
                error=pb.DomainError(
                    kind=pb.ERROR_KIND_EXTRACTION_SCHEMA,
                    code="SCHEMA_VALIDATION_FAILED",
                    message=first_msg,
                ),
            )

        except BlockError as exc:
            logger.warning(
                "Domain error job=%s request_id=%s code=%s retryable=%s",
                request.job_id,
                req_id,
                exc.code,
                exc.retryable,
            )
            kind = pb.ERROR_KIND_TRANSIENT if exc.retryable else pb.ERROR_KIND_INVALID_FILE
            return pb.ExtractResponse(
                block_name=self._block.name,
                error=pb.DomainError(
                    kind=kind,
                    code=exc.code,
                    message=exc.message,
                ),
            )

        except Exception:
            logger.exception(
                "Unhandled crash in block=%s job=%s request_id=%s",
                self._block.name,
                request.job_id,
                req_id,
            )
            return pb.ExtractResponse(
                block_name=self._block.name,
                error=pb.DomainError(
                    kind=pb.ERROR_KIND_INTERNAL,
                    code="UNHANDLED_BLOCK_EXCEPTION",
                    message="Errore interno imprevisto nel blocco di estrazione",
                ),
            )


def _configure_stderr_logging() -> None:
    root = logging.getLogger()
    if not root.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s [%(name)s] %(message)s"))
        root.addHandler(handler)
        root.setLevel(logging.INFO)


def _start_stdin_eof_watchdog(server: grpc.Server) -> None:
    def _watch() -> None:
        try:
            while True:
                chunk = sys.stdin.buffer.read(64)
                if not chunk:
                    break
        except Exception:
            pass
        logger.info("Stdin EOF rilevato, arresto blocco...")
        evt = server.stop(grace=1.0)
        if not evt.wait(timeout=2.0):
            os._exit(0)

    t = threading.Thread(target=_watch, name="stdin-eof-watchdog", daemon=True)
    t.start()


def parse_block_args() -> Any:
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--uds", type=str, default="")
    return parser.parse_args()


def serve_block(
    block: BaseExtractionBlock[Any],
    port: int = 0,
    uds_path: str = "",
    max_workers: int | None = None,
    max_concurrent_rpcs: int | None = None,
) -> None:
    _configure_stderr_logging()

    env_conc_raw = os.environ.get("DOC_PUZZLE_MAX_CONCURRENCY", "").strip()
    env_conc = int(env_conc_raw) if env_conc_raw.isdigit() and int(env_conc_raw) > 0 else 1
    effective_workers = max_workers if max_workers is not None else env_conc
    base_rpcs = max_concurrent_rpcs if max_concurrent_rpcs is not None else effective_workers
    # Reserve +1 concurrent RPC slot for non-blocking Health.Check / Describe probes.
    effective_rpcs = base_rpcs + 1

    staging_env = os.environ.get("DOC_PUZZLE_STAGING_DIR", "").strip()
    staging_dir = Path(staging_env) if staging_env else None

    internal_token = os.environ.get("DOC_PUZZLE_INTERNAL_TOKEN", "").strip() or None
    interceptors: list[grpc.ServerInterceptor[Any, Any]] = (
        [InternalTokenInterceptor(internal_token)] if internal_token else []
    )

    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=effective_workers),
        interceptors=interceptors,
        maximum_concurrent_rpcs=effective_rpcs,
        options=[
            ("grpc.max_receive_message_length", 8 * 1024 * 1024),
            ("grpc.max_send_message_length", 8 * 1024 * 1024),
        ],
    )
    pb_grpc.add_ExtractionBlockServiceServicer_to_server(BlockServicer(block, staging_dir=staging_dir), server)  # type: ignore[no-untyped-call]

    health_servicer = health.HealthServicer(
        experimental_non_blocking=True,
        experimental_thread_pool=futures.ThreadPoolExecutor(max_workers=1),
    )
    health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)
    health_servicer.set("", health_pb2.HealthCheckResponse.SERVING)
    health_servicer.set(
        "puzzle.v1.ExtractionBlockService",
        health_pb2.HealthCheckResponse.SERVING,
    )

    uds_clean = uds_path.strip()
    bound_port = 0
    transport = "tcp"
    endpoint = ""
    uds_file: Path | None = None

    if uds_clean and os.name != "nt":
        uds_file = Path(uds_clean)
        uds_file.parent.mkdir(parents=True, exist_ok=True)
        if uds_file.exists():
            uds_file.unlink()
        endpoint = f"unix://{uds_file}"
        bound_uds = server.add_insecure_port(endpoint)
        if bound_uds == 0:
            raise RuntimeError(f"Impossibile fare bind UDS su {endpoint}")
        transport = "uds"
    else:
        bound_port = server.add_insecure_port(f"127.0.0.1:{port}")
        if bound_port == 0:
            raise RuntimeError(f"Impossibile fare bind su 127.0.0.1:{port}")
        endpoint = f"127.0.0.1:{bound_port}"

    server.start()
    if uds_file is not None and uds_file.exists():
        os.chmod(uds_file, 0o600)

    _start_stdin_eof_watchdog(server)

    if threading.current_thread() is threading.main_thread():
        def _handle_signal(_signum: int, _frame: Any) -> None:
            server.stop(grace=1.0)

        signal.signal(signal.SIGTERM, _handle_signal)
        signal.signal(signal.SIGINT, _handle_signal)

    ready_payload = {
        "puzzle_ready": True,
        "service": "block",
        "block": block.name,
        "transport": transport,
        "endpoint": endpoint,
        "port": bound_port,
        "pid": os.getpid(),
    }
    sys.stdout.write(json.dumps(ready_payload) + "\n")
    sys.stdout.flush()

    logger.info(
        "Blocco '%s' in ascolto su %s (transport=%s, workers=%d)",
        block.name,
        endpoint,
        transport,
        effective_workers,
    )
    try:
        server.wait_for_termination()
    finally:
        if uds_file is not None and uds_file.exists():
            try:
                uds_file.unlink()
            except OSError:
                pass
