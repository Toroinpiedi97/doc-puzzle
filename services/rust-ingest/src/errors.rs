use std::io::ErrorKind as IoErrorKind;
use thiserror::Error;
use tonic::Status;

#[derive(Error, Debug)]
pub enum IngestError {
    #[error("Percorso file esterno alla directory di staging autorizzata")]
    PathOutsideStaging,

    #[error("URI file non valido: {0}")]
    InvalidUri(String),

    #[error("Errore I/O file: {0}")]
    Io(#[from] std::io::Error),

    #[error("File vuoto o dimensione superiore al limite ({size} > {limit} byte)")]
    SizeViolation { size: u64, limit: u64 },

    #[error("Tipo MIME non supportato o non riconosciuto: {0}")]
    UnsupportedMime(String),

    #[error("Immagine oltre il limite di sicurezza ({width}x{height}, {pixels} > {limit} px)")]
    ImageTooLarge {
        width: u32,
        height: u32,
        pixels: u64,
        limit: u64,
    },

    #[error("PDF supera il numero massimo di pagine consentite ({pages} > {limit})")]
    TooManyPages { pages: u32, limit: u32 },

    #[error("PDF cifrato o protetto da password")]
    PdfEncrypted,

    #[error("Errore parsing PDF: {0}")]
    PdfCorrupted(String),
}

impl IngestError {
    pub fn code(&self) -> &'static str {
        match self {
            IngestError::PathOutsideStaging => "INGEST_PATH_OUTSIDE_STAGING",
            IngestError::InvalidUri(_) => "INGEST_INVALID_URI",
            IngestError::Io(err) => match err.kind() {
                IoErrorKind::NotFound => "INGEST_FILE_NOT_FOUND",
                IoErrorKind::PermissionDenied => "INGEST_PERMISSION_DENIED",
                _ => "INGEST_IO_ERROR",
            },
            IngestError::SizeViolation { .. } => "INGEST_SIZE_EXCEEDED",
            IngestError::UnsupportedMime(_) => "INGEST_UNSUPPORTED_MIME",
            IngestError::ImageTooLarge { .. } => "INGEST_IMAGE_TOO_LARGE",
            IngestError::TooManyPages { .. } => "INGEST_TOO_MANY_PAGES",
            IngestError::PdfEncrypted => "INGEST_PDF_ENCRYPTED",
            IngestError::PdfCorrupted(_) => "INGEST_PDF_CORRUPTED",
        }
    }

    pub fn is_retryable_io(&self) -> bool {
        match self {
            IngestError::Io(err) => matches!(
                err.kind(),
                IoErrorKind::Interrupted | IoErrorKind::TimedOut | IoErrorKind::WouldBlock
            ),
            _ => false,
        }
    }
}

impl From<IngestError> for Status {
    fn from(err: IngestError) -> Self {
        match err {
            IngestError::PathOutsideStaging => Status::permission_denied(err.to_string()),
            IngestError::InvalidUri(_)
            | IngestError::SizeViolation { .. }
            | IngestError::UnsupportedMime(_)
            | IngestError::ImageTooLarge { .. }
            | IngestError::TooManyPages { .. } => Status::invalid_argument(err.to_string()),
            IngestError::Io(_) if err.is_retryable_io() => Status::unavailable(err.to_string()),
            IngestError::Io(_) => Status::not_found(err.to_string()),
            IngestError::PdfEncrypted | IngestError::PdfCorrupted(_) => {
                Status::failed_precondition(err.to_string())
            }
        }
    }
}
