//! Sync destinations for pushing exported data to remote locations
//!
//! Destinations are configured via TOML and instantiated at daemon startup.
//! Each destination implements `SyncDestination` for pushing individual files.

use anyhow::{Context, Result};
use async_trait::async_trait;
use serde::Deserialize;
use std::path::Path;
use tracing::{debug, info};

/// Trait for syncing files to remote destinations.
#[async_trait]
pub trait SyncDestination: Send + Sync {
    /// Human-readable label for this destination (used in result reporting).
    fn label(&self) -> &str;

    /// Sync a local file to this destination.
    async fn sync_file(&self, local_path: &Path) -> Result<()>;
}

/// Configuration for a sync destination (deserialized from TOML).
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type")]
pub enum SyncDestinationConfig {
    /// Rsync to a remote host via SSH.
    #[serde(rename = "rsync")]
    Rsync {
        host: String,
        path: String,
        ssh_key: Option<String>,
        label: Option<String>,
    },
    /// Mutagen continuous sync session.
    #[serde(rename = "mutagen")]
    Mutagen { beta: String, label: Option<String> },
    /// Arbitrary command with `{path}` substitution.
    #[serde(rename = "command")]
    Command {
        command: String,
        label: Option<String>,
    },
}

impl SyncDestinationConfig {
    /// Create a boxed `SyncDestination` from this config.
    pub fn into_destination(self) -> Box<dyn SyncDestination> {
        match self {
            Self::Rsync {
                host,
                path,
                ssh_key,
                label,
            } => Box::new(RsyncDestination {
                host,
                path,
                ssh_key,
                label: label.unwrap_or_else(|| "rsync".to_string()),
            }),
            Self::Mutagen { beta, label } => Box::new(MutagenDestination {
                beta,
                label: label.unwrap_or_else(|| "mutagen".to_string()),
            }),
            Self::Command { command, label } => Box::new(CommandDestination {
                command,
                label: label.unwrap_or_else(|| "command".to_string()),
            }),
        }
    }
}

/// Rsync destination — pushes files via `rsync -az`.
pub struct RsyncDestination {
    host: String,
    path: String,
    ssh_key: Option<String>,
    label: String,
}

#[async_trait]
impl SyncDestination for RsyncDestination {
    fn label(&self) -> &str {
        &self.label
    }

    async fn sync_file(&self, local_path: &Path) -> Result<()> {
        let remote = format!("{}:{}", self.host, self.path);
        let mut cmd = tokio::process::Command::new("rsync");
        cmd.arg("-az").arg("--mkpath");

        if let Some(ref key) = self.ssh_key {
            cmd.arg("-e").arg(format!("ssh -i {}", key));
        }

        cmd.arg(local_path.to_string_lossy().as_ref()).arg(&remote);

        debug!(label = %self.label, ?local_path, remote = %remote, "Running rsync");

        let output = cmd.output().await.context("Failed to execute rsync")?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("rsync failed ({}): {}", output.status, stderr.trim());
        }

        info!(label = %self.label, ?local_path, "Synced via rsync");
        Ok(())
    }
}

/// Mutagen destination — ensures a sync session exists for the export directory.
pub struct MutagenDestination {
    beta: String,
    label: String,
}

#[async_trait]
impl SyncDestination for MutagenDestination {
    fn label(&self) -> &str {
        &self.label
    }

    async fn sync_file(&self, local_path: &Path) -> Result<()> {
        // Mutagen syncs directories, so we sync the parent directory
        let dir = local_path
            .parent()
            .context("Export file has no parent directory")?;

        // Check if a mutagen session already exists for this directory
        let list_output = tokio::process::Command::new("mutagen")
            .args(["sync", "list"])
            .output()
            .await
            .context("Failed to execute mutagen sync list")?;

        let list_stdout = String::from_utf8_lossy(&list_output.stdout);
        let dir_str = dir.to_string_lossy();

        if list_stdout.contains(dir_str.as_ref()) {
            debug!(label = %self.label, "Mutagen session already exists, triggering flush");
            let _ = tokio::process::Command::new("mutagen")
                .args(["sync", "flush"])
                .output()
                .await;
        } else {
            info!(label = %self.label, alpha = %dir_str, beta = %self.beta, "Creating mutagen sync session");
            let output = tokio::process::Command::new("mutagen")
                .args(["sync", "create", &dir_str, &self.beta])
                .output()
                .await
                .context("Failed to create mutagen sync session")?;

            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                anyhow::bail!("mutagen sync create failed: {}", stderr.trim());
            }
        }

        info!(label = %self.label, ?local_path, "Synced via mutagen");
        Ok(())
    }
}

/// Command destination — runs an arbitrary command with `{path}` substitution.
pub struct CommandDestination {
    command: String,
    label: String,
}

#[async_trait]
impl SyncDestination for CommandDestination {
    fn label(&self) -> &str {
        &self.label
    }

    async fn sync_file(&self, local_path: &Path) -> Result<()> {
        let expanded = self
            .command
            .replace("{path}", &local_path.to_string_lossy());

        debug!(label = %self.label, cmd = %expanded, "Running sync command");

        let output = tokio::process::Command::new("sh")
            .arg("-c")
            .arg(&expanded)
            .output()
            .await
            .context("Failed to execute sync command")?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("Sync command failed ({}): {}", output.status, stderr.trim());
        }

        info!(label = %self.label, ?local_path, "Synced via command");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rsync_config_deserialization() {
        let toml = r#"
            type = "rsync"
            host = "vps.example.com"
            path = "/backup/0k/sessions"
            label = "vps"
        "#;
        let config: SyncDestinationConfig = toml::from_str(toml).unwrap();
        match config {
            SyncDestinationConfig::Rsync {
                host, path, label, ..
            } => {
                assert_eq!(host, "vps.example.com");
                assert_eq!(path, "/backup/0k/sessions");
                assert_eq!(label, Some("vps".to_string()));
            }
            _ => panic!("Expected Rsync config"),
        }
    }

    #[test]
    fn test_mutagen_config_deserialization() {
        let toml = r#"
            type = "mutagen"
            beta = "user@vps:/backup/0k/sessions"
            label = "vps-mutagen"
        "#;
        let config: SyncDestinationConfig = toml::from_str(toml).unwrap();
        match config {
            SyncDestinationConfig::Mutagen { beta, label } => {
                assert_eq!(beta, "user@vps:/backup/0k/sessions");
                assert_eq!(label, Some("vps-mutagen".to_string()));
            }
            _ => panic!("Expected Mutagen config"),
        }
    }

    #[test]
    fn test_command_config_deserialization() {
        let toml = r#"
            type = "command"
            command = "cp {path} /mnt/backup/"
        "#;
        let config: SyncDestinationConfig = toml::from_str(toml).unwrap();
        match config {
            SyncDestinationConfig::Command { command, label } => {
                assert_eq!(command, "cp {path} /mnt/backup/");
                assert!(label.is_none());
            }
            _ => panic!("Expected Command config"),
        }
    }

    #[test]
    fn test_into_destination_sets_default_labels() {
        let config = SyncDestinationConfig::Rsync {
            host: "host".to_string(),
            path: "/path".to_string(),
            ssh_key: None,
            label: None,
        };
        let dest = config.into_destination();
        assert_eq!(dest.label(), "rsync");
    }
}
