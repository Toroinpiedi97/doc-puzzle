use crate::errors::IngestError;
use std::path::{Path, PathBuf};
use subtle::ConstantTimeEq;
use tonic::{Request, Status};
use url::Url;

pub fn resolve_staged_file(file_uri: &str, canonical_staging_dir: &Path) -> Result<PathBuf, IngestError> {
    let trimmed = file_uri.trim();
    if trimmed.is_empty() {
        return Err(IngestError::InvalidUri("file_uri vuoto".into()));
    }

    let raw_path = if trimmed.starts_with("file://") {
        let parsed = Url::parse(trimmed).map_err(|e| IngestError::InvalidUri(e.to_string()))?;
        if parsed.scheme() != "file" {
            return Err(IngestError::InvalidUri("schema URI non supportato".into()));
        }
        parsed
            .to_file_path()
            .map_err(|()| IngestError::InvalidUri("impossibile convertire file URI in percorso".into()))?
    } else {
        PathBuf::from(trimmed)
    };

    let canonical_target = std::fs::canonicalize(&raw_path)?;

    if !canonical_target.starts_with(canonical_staging_dir) {
        return Err(IngestError::PathOutsideStaging);
    }

    let meta = std::fs::symlink_metadata(&canonical_target)?;
    if !meta.is_file() {
        return Err(IngestError::InvalidUri("il percorso non punta a un file regolare".into()));
    }

    Ok(canonical_target)
}

#[allow(clippy::result_large_err)]
pub fn make_auth_interceptor(
    expected_token: Option<String>,
) -> impl Fn(Request<()>) -> Result<Request<()>, Status> + Clone + Send + Sync + 'static {
    move |req: Request<()>| {
        let Some(ref expected) = expected_token else {
            return Ok(req);
        };

        let provided = req
            .metadata()
            .get("x-puzzle-internal-token")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| Status::unauthenticated("Token interno mancante"))?;

        let eq = provided.as_bytes().ct_eq(expected.as_bytes());
        if bool::from(eq) {
            Ok(req)
        } else {
            Err(Status::unauthenticated("Token interno non valido"))
        }
    }
}
