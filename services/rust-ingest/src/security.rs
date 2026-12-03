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

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::TempDir;

    #[test]
    fn resolve_staged_file_accepts_valid_uri_and_rejects_non_file_schemes() {
        let dir = TempDir::new().unwrap();
        let canonical = std::fs::canonicalize(dir.path()).unwrap();
        let target = dir.path().join("job-1.bin");
        let mut f = std::fs::File::create(&target).unwrap();
        f.write_all(b"hello").unwrap();

        let file_uri = Url::from_file_path(&target).unwrap().to_string();
        let resolved = resolve_staged_file(&file_uri, &canonical).unwrap();
        assert_eq!(resolved, std::fs::canonicalize(&target).unwrap());

        assert!(resolve_staged_file("", &canonical).is_err());
        assert!(resolve_staged_file("https://example.com/a.pdf", &canonical).is_err());

        // Directory inside staging must be rejected (non-regular file)
        let sub = dir.path().join("subdir");
        std::fs::create_dir(&sub).unwrap();
        let sub_uri = Url::from_file_path(&sub).unwrap().to_string();
        assert!(resolve_staged_file(&sub_uri, &canonical).is_err());
    }
}
