use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct IngestConfig {
    pub port: u16,
    pub uds_path: Option<PathBuf>,
    pub staging_dir: PathBuf,
    pub internal_token: Option<String>,
    pub inspect_once: Option<PathBuf>,
}

impl IngestConfig {
    pub fn from_args_and_env() -> Result<Self, String> {
        let mut port: u16 = 0;
        let mut uds_path: Option<PathBuf> = None;
        let mut staging_dir: Option<PathBuf> = None;
        let mut inspect_once: Option<PathBuf> = None;

        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--port" => {
                    let val = args
                        .next()
                        .ok_or_else(|| "Manca valore per --port".to_string())?;
                    port = val
                        .parse::<u16>()
                        .map_err(|e| format!("Porta non valida '{val}': {e}"))?;
                }
                "--uds" => {
                    let val = args
                        .next()
                        .ok_or_else(|| "Manca valore per --uds".to_string())?;
                    if !val.trim().is_empty() {
                        uds_path = Some(PathBuf::from(val));
                    }
                }
                "--staging-dir" => {
                    let val = args
                        .next()
                        .ok_or_else(|| "Manca valore per --staging-dir".to_string())?;
                    staging_dir = Some(PathBuf::from(val));
                }
                "--inspect-once" => {
                    let val = args
                        .next()
                        .ok_or_else(|| "Manca valore per --inspect-once".to_string())?;
                    inspect_once = Some(PathBuf::from(val));
                }
                other => {
                    return Err(format!("Argomento sconosciuto: {other}"));
                }
            }
        }

        if uds_path.is_none() {
            if let Ok(env_uds) = std::env::var("DOC_PUZZLE_INGEST_UDS") {
                if !env_uds.trim().is_empty() {
                    uds_path = Some(PathBuf::from(env_uds));
                }
            }
        }

        if staging_dir.is_none() {
            if let Ok(env_dir) = std::env::var("DOC_PUZZLE_STAGING_DIR") {
                if !env_dir.trim().is_empty() {
                    staging_dir = Some(PathBuf::from(env_dir));
                }
            }
        }

        let staging_dir = staging_dir.unwrap_or_else(|| std::env::temp_dir().join("doc-puzzle-staging"));
        std::fs::create_dir_all(&staging_dir)
            .map_err(|e| format!("Impossibile creare staging_dir '{}': {e}", staging_dir.display()))?;

        let canonical_staging = std::fs::canonicalize(&staging_dir)
            .map_err(|e| format!("Impossibile canonicalizzare staging_dir '{}': {e}", staging_dir.display()))?;

        let internal_token = std::env::var("DOC_PUZZLE_INTERNAL_TOKEN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        Ok(Self {
            port,
            uds_path,
            staging_dir: canonical_staging,
            internal_token,
            inspect_once,
        })
    }
}
