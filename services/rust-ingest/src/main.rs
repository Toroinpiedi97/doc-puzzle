mod config;
mod errors;
mod processor;
mod security;

use crate::config::IngestConfig;
use crate::errors::IngestError;
use crate::processor::InspectionLimits;
use crate::security::{make_auth_interceptor, resolve_staged_file};
use pb::ingest_service_server::{IngestService, IngestServiceServer};
use pb::{DomainError, ErrorKind, InspectAndPrepareRequest, InspectAndPrepareResponse};
use serde::Serialize;
use std::io::Read;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{Notify, Semaphore};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{transport::Server, Request, Response, Status};
use tracing::{error, info, warn};

pub mod pb {
    tonic::include_proto!("puzzle.v1");
}

#[derive(Serialize)]
struct ReadyBanner {
    puzzle_ready: bool,
    service: &'static str,
    transport: &'static str,
    endpoint: String,
    port: u16,
    pid: u32,
}

struct IngestServer {
    canonical_staging_dir: PathBuf,
    concurrency_sem: Arc<Semaphore>,
}

#[tonic::async_trait]
impl IngestService for IngestServer {
    async fn inspect_and_prepare(
        &self,
        request: Request<InspectAndPrepareRequest>,
    ) -> Result<Response<InspectAndPrepareResponse>, Status> {
        let _permit = self
            .concurrency_sem
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Status::unavailable("Servizio in chiusura"))?;

        let traceparent = request
            .metadata()
            .get("traceparent")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.chars().take(64).collect::<String>())
            .unwrap_or_default();
        let request_id = request
            .metadata()
            .get("x-request-id")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.chars().take(64).collect::<String>())
            .unwrap_or_default();

        let req = request.into_inner();
        let staging_dir = self.canonical_staging_dir.clone();
        let defaults = InspectionLimits::default();
        let limits = InspectionLimits {
            max_bytes: if req.max_bytes == 0 {
                defaults.max_bytes
            } else {
                req.max_bytes
            },
            max_pages: if req.max_pages == 0 {
                defaults.max_pages
            } else {
                req.max_pages
            },
            max_pixels: if req.max_pixels == 0 {
                defaults.max_pixels
            } else {
                req.max_pixels
            },
            max_text_bytes: if req.max_text_bytes == 0 {
                defaults.max_text_bytes
            } else {
                req.max_text_bytes as usize
            },
            skip_text_extraction: req.skip_text_extraction,
        };

        let file_uri = req.file_uri.clone();
        let job_id = req.job_id.clone();
        let err_req_id = request_id.clone();
        let err_tp = traceparent.clone();

        let outcome = tokio::task::spawn_blocking(move || {
            let safe_path = resolve_staged_file(&file_uri, &staging_dir)?;
            processor::inspect_file(&safe_path, &limits)
        })
        .await
        .map_err(|join_err| {
            error!(
                job_id = %job_id,
                request_id = %err_req_id,
                traceparent = %err_tp,
                error = %join_err,
                "Worker panic in spawn_blocking"
            );
            Status::internal("Errore interno thread di elaborazione")
        })?;

        match outcome {
            Ok(res) => {
                info!(
                    job_id = %req.job_id,
                    request_id = %request_id,
                    traceparent = %traceparent,
                    mime = %res.mime,
                    pages = res.page_count,
                    ocr = res.requires_ocr,
                    "Ingest OK"
                );
                Ok(Response::new(InspectAndPrepareResponse {
                    sha256: res.sha256,
                    detected_mime: res.mime,
                    extracted_text: res.extracted_text,
                    text_truncated: res.text_truncated,
                    requires_ocr: res.requires_ocr,
                    page_count: res.page_count,
                    image_width: res.image_width,
                    image_height: res.image_height,
                    error: None,
                }))
            }
            Err(err) => {
                warn!(
                    job_id = %req.job_id,
                    request_id = %request_id,
                    traceparent = %traceparent,
                    code = %err.code(),
                    "Ingest rifiutato"
                );
                let kind = map_error_kind(&err);
                Ok(Response::new(InspectAndPrepareResponse {
                    error: Some(DomainError {
                        kind: kind as i32,
                        code: err.code().to_string(),
                        message: err.to_string(),
                    }),
                    ..Default::default()
                }))
            }
        }
    }
}

fn map_error_kind(err: &IngestError) -> ErrorKind {
    match err {
        IngestError::PathOutsideStaging => ErrorKind::Security,
        IngestError::SizeViolation { .. }
        | IngestError::ImageTooLarge { .. }
        | IngestError::TooManyPages { .. } => ErrorKind::LimitExceeded,
        IngestError::Io(_) if err.is_retryable_io() => ErrorKind::Transient,
        IngestError::Io(_)
        | IngestError::InvalidUri(_)
        | IngestError::UnsupportedMime(_)
        | IngestError::PdfEncrypted
        | IngestError::PdfCorrupted(_) => ErrorKind::InvalidFile,
    }
}

fn spawn_stdin_eof_watchdog(notify: Arc<Notify>) {
    std::thread::Builder::new()
        .name("stdin-eof-watchdog".into())
        .spawn(move || {
            let mut buf = [0u8; 64];
            let mut stdin = std::io::stdin().lock();
            loop {
                match stdin.read(&mut buf) {
                    Ok(0) | Err(_) => {
                        notify.notify_waiters();
                        break;
                    }
                    Ok(_) => {}
                }
            }
        })
        .ok();
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // All logs strictly to stderr so stdout remains clean for the ready handshake.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cfg = IngestConfig::from_args_and_env()?;

    if let Some(target_path) = cfg.inspect_once {
        let uri = target_path.to_string_lossy().to_string();
        let outcome = resolve_staged_file(&uri, &cfg.staging_dir)
            .and_then(|safe| processor::inspect_file(&safe, &InspectionLimits::default()));
        match outcome {
            Ok(res) => {
                println!(
                    "{}",
                    serde_json::json!({
                        "ok": true,
                        "mime": res.mime,
                        "sha256": res.sha256,
                        "page_count": res.page_count,
                    })
                );
                return Ok(());
            }
            Err(err) => {
                println!(
                    "{}",
                    serde_json::json!({
                        "ok": false,
                        "code": err.code(),
                        "message": err.to_string(),
                    })
                );
                std::process::exit(2);
            }
        }
    }

    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<IngestServiceServer<IngestServer>>()
        .await;

    let shutdown_notify = Arc::new(Notify::new());
    spawn_stdin_eof_watchdog(Arc::clone(&shutdown_notify));

    let max_conc = std::env::var("DOC_PUZZLE_MAX_INGEST_CONCURRENCY")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(8);

    let interceptor = make_auth_interceptor(cfg.internal_token);
    let ingest_svc = IngestServiceServer::new(IngestServer {
        canonical_staging_dir: cfg.staging_dir,
        concurrency_sem: Arc::new(Semaphore::new(max_conc)),
    })
    .max_decoding_message_size(8 * 1024 * 1024)
    .max_encoding_message_size(8 * 1024 * 1024);
    let ingest_svc = tonic::service::interceptor::InterceptedService::new(ingest_svc, interceptor);

    let shutdown_fut = async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("Shutdown segnale ricevuto, chiusura Rust Ingest...");
            }
            _ = shutdown_notify.notified() => {
                info!("Stdin EOF rilevato, chiusura Rust Ingest...");
            }
        }
    };

    #[cfg(unix)]
    if let Some(uds_path) = cfg.uds_path {
        use std::os::unix::fs::PermissionsExt;
        if let Some(parent) = uds_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if uds_path.exists() {
            let _ = std::fs::remove_file(&uds_path);
        }
        let uds_listener = tokio::net::UnixListener::bind(&uds_path)?;
        std::fs::set_permissions(&uds_path, std::fs::Permissions::from_mode(0o600))?;
        let incoming = tokio_stream::wrappers::UnixListenerStream::new(uds_listener);

        let endpoint = format!("unix://{}", uds_path.display());
        let banner = serde_json::to_string(&ReadyBanner {
            puzzle_ready: true,
            service: "rust-ingest",
            transport: "uds",
            endpoint: endpoint.clone(),
            port: 0,
            pid: std::process::id(),
        })?;
        println!("{banner}");
        use std::io::Write;
        let _ = std::io::stdout().flush();

        info!(endpoint = %endpoint, "Rust IngestService in ascolto (UDS)");

        let serve_res = Server::builder()
            .add_service(health_service)
            .add_service(ingest_svc)
            .serve_with_incoming_shutdown(incoming, shutdown_fut)
            .await;

        let _ = std::fs::remove_file(&uds_path);
        serve_res?;
        return Ok(());
    }

    let bind_addr: SocketAddr = format!("127.0.0.1:{}", cfg.port).parse()?;
    let listener = TcpListener::bind(bind_addr).await?;
    let local_port = listener.local_addr()?.port();
    let incoming = TcpListenerStream::new(listener);

    let endpoint = format!("127.0.0.1:{local_port}");
    let banner = serde_json::to_string(&ReadyBanner {
        puzzle_ready: true,
        service: "rust-ingest",
        transport: "tcp",
        endpoint: endpoint.clone(),
        port: local_port,
        pid: std::process::id(),
    })?;
    println!("{banner}");
    use std::io::Write;
    let _ = std::io::stdout().flush();

    info!(endpoint = %endpoint, "Rust IngestService in ascolto (TCP)");

    Server::builder()
        .add_service(health_service)
        .add_service(ingest_svc)
        .serve_with_incoming_shutdown(incoming, shutdown_fut)
        .await?;

    Ok(())
}
