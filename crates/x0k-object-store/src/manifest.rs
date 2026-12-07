//! Directory-scoped manifest for tracked objects
//!
//! Each directory that has tracked objects gets a `.x0k-objects.toml` file
//! which is small enough to be tracked by jj directly.

use crate::hash::ContentHash;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

/// Manifest filename
pub const MANIFEST_FILENAME: &str = ".x0k-objects.toml";

/// A single tracked object
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectEntry {
    pub hash: String,
    pub size: u64,
}

impl ObjectEntry {
    /// The entry's hash, parsed from the spelling the manifest holds.
    pub fn content_hash(&self) -> Result<ContentHash> {
        ContentHash::parse(&self.hash)
            .with_context(|| format!("manifest hash `{}` is not a content hash", self.hash))
    }
}

/// Directory-scoped manifest — one per directory that has tracked objects
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Manifest {
    /// Relative path → object entry
    pub objects: BTreeMap<String, ObjectEntry>,
}

impl Manifest {
    /// Load from a directory's .x0k-objects.toml
    pub fn load(dir: &Path) -> Result<Option<Self>> {
        let path = dir.join(MANIFEST_FILENAME);
        if !path.exists() {
            return Ok(None);
        }
        let content = std::fs::read_to_string(&path)
            .with_context(|| format!("Failed to read manifest at {}", path.display()))?;
        let manifest = Manifest::from_toml_str(&content)
            .with_context(|| format!("Failed to parse manifest at {}", path.display()))?;
        Ok(Some(manifest))
    }

    /// Save to directory's .x0k-objects.toml
    pub fn save(&self, dir: &Path) -> Result<()> {
        let path = dir.join(MANIFEST_FILENAME);
        let content = self.to_toml_string()?;
        std::fs::write(&path, content)
            .with_context(|| format!("Failed to write manifest at {}", path.display()))?;
        Ok(())
    }

    /// Parse a manifest from TOML text.
    pub fn from_toml_str(content: &str) -> Result<Self> {
        toml::from_str(content).context("Failed to parse manifest")
    }

    /// Serialize a manifest to TOML text.
    pub fn to_toml_string(&self) -> Result<String> {
        toml::to_string_pretty(self).context("Failed to serialize manifest")
    }

    /// Serialize a manifest to TOML bytes suitable for object-store transfer.
    pub fn to_toml_bytes(&self) -> Result<Vec<u8>> {
        Ok(self.to_toml_string()?.into_bytes())
    }

    /// Add a file to the manifest
    pub fn add(&mut self, relative_path: &str, hash: ContentHash, size: u64) {
        self.objects.insert(
            relative_path.to_string(),
            ObjectEntry { hash: hash.to_string(), size },
        );
    }

    /// Remove a file from tracking
    pub fn remove(&mut self, relative_path: &str) -> bool {
        self.objects.remove(relative_path).is_some()
    }

    /// Check if manifest is empty
    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }

    /// Get a content hash for a tracked path; an untracked path is `None`, and
    /// an entry whose hash does not parse is an error.
    pub fn get_hash(&self, relative_path: &str) -> Result<Option<ContentHash>> {
        self.objects
            .get(relative_path)
            .map(ObjectEntry::content_hash)
            .transpose()
    }

    /// Get the full entry (hash + size) for a tracked path
    pub fn get_entry(&self, relative_path: &str) -> Option<&ObjectEntry> {
        self.objects.get(relative_path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_manifest_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let mut manifest = Manifest::default();
        let model = ContentHash::from_bytes(b"model");
        let image = ContentHash::from_bytes(b"image");
        manifest.add("model.bin", model, 1024);
        manifest.add("data/image.png", image, 2048);

        manifest.save(dir.path()).unwrap();
        let loaded = Manifest::load(dir.path()).unwrap().unwrap();

        assert_eq!(loaded.objects.len(), 2);
        assert_eq!(loaded.objects["model.bin"].hash, model.hex());
        assert_eq!(loaded.objects["model.bin"].size, 1024);
        assert_eq!(loaded.objects["data/image.png"].hash, image.hex());
    }

    #[test]
    fn test_manifest_load_missing() {
        let dir = tempfile::tempdir().unwrap();
        let loaded = Manifest::load(dir.path()).unwrap();
        assert!(loaded.is_none());
    }

    #[test]
    fn test_manifest_remove() {
        let mut manifest = Manifest::default();
        manifest.add("file.bin", ContentHash::from_bytes(b"file"), 100);
        assert!(!manifest.is_empty());
        assert!(manifest.remove("file.bin"));
        assert!(manifest.is_empty());
        assert!(!manifest.remove("nonexistent"));
    }
}
