//! S3 credential resolution: process environment first, then an env-file.
//!
//! A host holding a key for the fleet remote (R2) keeps it at one path,
//! `~/.config/x0k/r2-backup-credentials`, as an env-file of
//! `AWS_ACCESS_KEY_ID=…` / `AWS_SECRET_ACCESS_KEY=…` lines. A process that
//! already has both variables in its environment (a devShell that sourced the
//! file, CI) uses them as-is; anything else reads the file, so a bare CLI
//! invocation or a daemon started outside a shell still reaches the remote.
//!
//! Secret values never appear in errors, `Debug` output or tracing: errors
//! name the file and, at most, a line number or key name.

use std::path::{Path, PathBuf};

/// Environment variable carrying the access key id.
pub const ACCESS_KEY_VAR: &str = "AWS_ACCESS_KEY_ID";
/// Environment variable carrying the secret access key.
pub const SECRET_KEY_VAR: &str = "AWS_SECRET_ACCESS_KEY";
/// Default env-file location, before `~` expansion.
pub const DEFAULT_CREDENTIALS_FILE: &str = "~/.config/x0k/r2-backup-credentials";

/// An access key pair. `Debug` is redacted so the pair can travel through
/// logging and error paths without leaking.
#[derive(Clone, PartialEq, Eq)]
pub struct KeyPair {
    pub access_key_id: String,
    pub secret_access_key: String,
}

impl std::fmt::Debug for KeyPair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyPair")
            .field("access_key_id", &"<redacted>")
            .field("secret_access_key", &"<redacted>")
            .finish()
    }
}

/// Why credentials could not be resolved. Variants carry paths, line numbers
/// and key names only, never values.
#[derive(Debug, thiserror::Error)]
pub enum CredentialsError {
    #[error(
        "S3 credentials: {ACCESS_KEY_VAR}/{SECRET_KEY_VAR} not both set in the environment \
         and credentials file {path} does not exist"
    )]
    FileMissing { path: PathBuf },
    #[error("S3 credentials: cannot read credentials file {path}")]
    FileUnreadable {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("S3 credentials: {path} line {line} is not a KEY=VALUE line")]
    Malformed { path: PathBuf, line: usize },
    #[error("S3 credentials: {path} does not set {key}")]
    KeyAbsent { path: PathBuf, key: &'static str },
    #[error("S3 credentials: cannot expand `~` in {path}: no home directory")]
    NoHome { path: String },
}

/// Expand a leading `~` / `~/` against the home directory.
pub fn expand_credentials_path(path: &str) -> Result<PathBuf, CredentialsError> {
    if path == "~" || path.starts_with("~/") {
        let home = dirs::home_dir().ok_or_else(|| CredentialsError::NoHome {
            path: path.to_string(),
        })?;
        Ok(match path.strip_prefix("~/") {
            Some(rest) => home.join(rest),
            None => home,
        })
    } else {
        Ok(PathBuf::from(path))
    }
}

/// Resolve credentials for the S3 backend: both environment variables if
/// present, else the env-file at `credentials_file` (default
/// [`DEFAULT_CREDENTIALS_FILE`]).
pub fn resolve_key_pair(credentials_file: Option<&str>) -> Result<KeyPair, CredentialsError> {
    let path = expand_credentials_path(credentials_file.unwrap_or(DEFAULT_CREDENTIALS_FILE))?;
    resolve_from(
        std::env::var(ACCESS_KEY_VAR).ok(),
        std::env::var(SECRET_KEY_VAR).ok(),
        &path,
    )
}

/// [`resolve_key_pair`] with the environment passed in, so tests need not
/// mutate the process environment.
pub fn resolve_from(
    env_access: Option<String>,
    env_secret: Option<String>,
    file: &Path,
) -> Result<KeyPair, CredentialsError> {
    let set = |value: Option<String>| value.filter(|v| !v.is_empty());
    match (set(env_access), set(env_secret)) {
        (Some(access_key_id), Some(secret_access_key)) => Ok(KeyPair {
            access_key_id,
            secret_access_key,
        }),
        _ => read_env_file(file),
    }
}

/// Read an env-file of `KEY=VALUE` lines. Blank lines and `#` comments are
/// skipped; an `export ` prefix and one layer of matching quotes around the
/// value are tolerated. Unknown keys are ignored.
pub fn read_env_file(path: &Path) -> Result<KeyPair, CredentialsError> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            return Err(CredentialsError::FileMissing {
                path: path.to_path_buf(),
            })
        }
        Err(source) => {
            return Err(CredentialsError::FileUnreadable {
                path: path.to_path_buf(),
                source,
            })
        }
    };

    let mut access = None;
    let mut secret = None;
    for (index, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line).trim_start();
        let Some((key, value)) = line.split_once('=') else {
            return Err(CredentialsError::Malformed {
                path: path.to_path_buf(),
                line: index + 1,
            });
        };
        let value = unquote(value.trim()).to_string();
        match key.trim() {
            ACCESS_KEY_VAR => access = Some(value),
            SECRET_KEY_VAR => secret = Some(value),
            _ => {}
        }
    }

    let require = |value: Option<String>, key: &'static str| {
        value
            .filter(|v| !v.is_empty())
            .ok_or_else(|| CredentialsError::KeyAbsent {
                path: path.to_path_buf(),
                key,
            })
    };
    let access_key_id = require(access, ACCESS_KEY_VAR)?;
    let secret_access_key = require(secret, SECRET_KEY_VAR)?;
    Ok(KeyPair {
        access_key_id,
        secret_access_key,
    })
}

fn unquote(value: &str) -> &str {
    for quote in ['"', '\''] {
        if value.len() >= 2 && value.starts_with(quote) && value.ends_with(quote) {
            return &value[1..value.len() - 1];
        }
    }
    value
}

#[cfg(test)]
mod tests {
    use super::*;

    const FAKE_ID: &str = "GKfake0000000000000000000";
    const FAKE_SECRET: &str = "fake-secret-not-a-real-key";

    fn write(dir: &Path, body: &str) -> PathBuf {
        let path = dir.join("garage-credentials");
        std::fs::write(&path, body).unwrap();
        path
    }

    #[test]
    fn env_pair_wins_over_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(
            dir.path(),
            &format!("{ACCESS_KEY_VAR}=file-id\n{SECRET_KEY_VAR}=file-secret\n"),
        );
        let pair = resolve_from(
            Some(FAKE_ID.to_string()),
            Some(FAKE_SECRET.to_string()),
            &path,
        )
        .unwrap();
        assert_eq!(pair.access_key_id, FAKE_ID);
        assert_eq!(pair.secret_access_key, FAKE_SECRET);
    }

    #[test]
    fn partial_env_falls_back_to_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(
            dir.path(),
            &format!(
                "# agenix\n\nexport {ACCESS_KEY_VAR}={FAKE_ID}\n\
                 {SECRET_KEY_VAR}=\"{FAKE_SECRET}\"\nOTHER=x\n"
            ),
        );
        let pair = resolve_from(Some("env-only-id".to_string()), None, &path).unwrap();
        assert_eq!(pair.access_key_id, FAKE_ID);
        assert_eq!(pair.secret_access_key, FAKE_SECRET);
    }

    #[test]
    fn missing_file_names_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent");
        let err = resolve_from(None, None, &path).unwrap_err();
        assert!(matches!(err, CredentialsError::FileMissing { .. }));
        assert!(err.to_string().contains(&path.display().to_string()));
    }

    #[test]
    fn errors_never_carry_values() {
        let dir = tempfile::tempdir().unwrap();
        let only_secret = write(dir.path(), &format!("{SECRET_KEY_VAR}={FAKE_SECRET}\n"));
        let err = read_env_file(&only_secret).unwrap_err();
        assert!(matches!(
            err,
            CredentialsError::KeyAbsent {
                key: ACCESS_KEY_VAR,
                ..
            }
        ));
        let rendered = format!("{err} {err:?}");
        assert!(!rendered.contains(FAKE_SECRET), "{rendered}");

        let malformed = write(
            dir.path(),
            &format!("{ACCESS_KEY_VAR}={FAKE_ID}\n{FAKE_SECRET}\n"),
        );
        let err = read_env_file(&malformed).unwrap_err();
        assert!(matches!(err, CredentialsError::Malformed { line: 2, .. }));
        let rendered = format!("{err} {err:?}");
        assert!(!rendered.contains(FAKE_SECRET), "{rendered}");
    }

    #[test]
    fn debug_is_redacted() {
        let pair = KeyPair {
            access_key_id: FAKE_ID.to_string(),
            secret_access_key: FAKE_SECRET.to_string(),
        };
        let rendered = format!("{pair:?}");
        assert!(!rendered.contains(FAKE_ID) && !rendered.contains(FAKE_SECRET));
    }

    #[test]
    fn tilde_expands_against_home() {
        let home = dirs::home_dir().unwrap();
        assert_eq!(
            expand_credentials_path("~/.config/x0k/garage-credentials").unwrap(),
            home.join(".config/x0k/garage-credentials")
        );
        assert_eq!(
            expand_credentials_path("/abs/path").unwrap(),
            PathBuf::from("/abs/path")
        );
    }
}
