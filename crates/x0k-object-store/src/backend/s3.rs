//! S3-compatible remote backend

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use s3::creds::Credentials;
use s3::{Bucket, Region};

use super::{Backend, Listable};
use crate::hash::ContentHash;

/// S3-compatible remote backend configuration
#[derive(Debug, Clone, serde::Deserialize)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    #[serde(default = "default_prefix")]
    pub prefix: String,
    #[serde(default = "default_region")]
    pub region: String,
    /// Env-file read when `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` are not
    /// both in the environment. `~` expands; defaults to
    /// [`super::credentials::DEFAULT_CREDENTIALS_FILE`].
    #[serde(default)]
    pub credentials_file: Option<String>,
}

fn default_prefix() -> String {
    "v1".to_string()
}

fn default_region() -> String {
    "auto".to_string()
}

/// S3-compatible remote object store
pub struct S3Backend {
    bucket: Box<Bucket>,
    prefix: String,
}

impl S3Backend {
    /// Create from config, its key pair resolved from the environment first,
    /// then the env-file (see `credentials`).
    pub fn from_config(config: &S3Config) -> Result<Self> {
        let pair = super::credentials::resolve_key_pair(config.credentials_file.as_deref())?;
        Self::with_key_pair(config, &pair)
    }

    /// Create from config with an explicit key pair, resolving nothing.
    pub(crate) fn with_key_pair(config: &S3Config, pair: &super::credentials::KeyPair) -> Result<Self> {
        let region = Region::Custom {
            region: config.region.clone(),
            endpoint: config.endpoint.clone(),
        };
        let credentials = Credentials::new(
            Some(&pair.access_key_id),
            Some(&pair.secret_access_key),
            None,
            None,
            None,
        )
        .context("Failed to build S3 credentials")?;

        // Path-style addressing (`endpoint/bucket/key`) is required for
        // self-hosted S3 implementations like Garage and MinIO that don't
        // wildcard a `*.endpoint` DNS zone. AWS itself accepts both forms.
        let bucket = Bucket::new(&config.bucket, region, credentials)
            .context("Failed to create S3 bucket")?
            .with_path_style();

        Ok(Self {
            bucket,
            prefix: config.prefix.clone(),
        })
    }

    /// Prove the remote answers with these credentials: list at most one key
    /// under the prefix. Needs only read permission, so a read-only key
    /// passes.
    pub async fn probe(&self) -> Result<()> {
        let (_, code) = self
            .bucket
            .list_page(format!("{}/", self.prefix), None, None, None, Some(1))
            .await
            .context("S3 probe (list one key) failed")?;
        if code != 200 {
            bail!("S3 probe (list one key) failed: status {code}");
        }
        Ok(())
    }

    /// Get the S3 key for a given hash
    fn object_key(&self, hash: &ContentHash) -> String {
        format!("{}/{}/{}", self.prefix, hash.prefix(), hash.hex())
    }

    /// The hash an object key names, the inverse of [`S3Backend::object_key`];
    /// `None` for a key under the prefix that names no object.
    fn hash_of_key(&self, key: &str) -> Option<ContentHash> {
        let (fan_out, name) = key.strip_prefix(&self.prefix)?.strip_prefix('/')?.split_once('/')?;
        if name.len() != 64 {
            return None;
        }
        let hash = ContentHash::parse(name).ok()?;
        (hash.prefix() == fan_out).then_some(hash)
    }

    /// One page of the listing under the prefix, from `token` on, retried
    /// as every request is.
    async fn list_page(&self, token: Option<String>) -> Result<s3::serde_types::ListBucketResult> {
        let prefix = format!("{}/", self.prefix);
        for attempt in 1..=ATTEMPTS {
            match self.bucket.list_page(prefix.clone(), None, token.clone(), None, Some(LIST_PAGE_KEYS)).await {
                Ok((page, 200)) => return Ok(page),
                Ok((_, code)) if attempt == ATTEMPTS || !transient(code) => {
                    bail!("S3 listing under {prefix} failed: status {code}")
                }
                Err(error) if attempt == ATTEMPTS => {
                    return Err(error).with_context(|| format!("Failed to list objects under {prefix} on S3"))
                }
                _ => tokio::time::sleep(backoff(attempt)).await,
            }
        }
        unreachable!("the last attempt returns")
    }
}

/// Keys asked for per listing page: the most an S3 listing answers at once.
const LIST_PAGE_KEYS: usize = 1000;

#[async_trait]
impl Listable for S3Backend {
    /// Every object under the prefix, from one paged ListObjectsV2: one
    /// request per page of keys, however many objects there are.
    async fn held_hashes(&self) -> Result<Vec<ContentHash>> {
        let mut held = Vec::new();
        let mut token = None;
        loop {
            let page = self.list_page(token).await?;
            held.extend(page.contents.iter().filter_map(|object| self.hash_of_key(&object.key)));
            match (page.is_truncated, page.next_continuation_token) {
                (false, _) => return Ok(held),
                (true, Some(next)) => token = Some(next),
                (true, None) => bail!("S3 listing was truncated without a continuation token"),
            }
        }
    }
}

/// Attempts per request. Object stores answer a small fraction of requests
/// with 5xx or 429 under load, and a transfer of a hundred thousand objects
/// meets one; a request is retried before its failure reaches the caller.
pub(crate) const ATTEMPTS: u32 = 5;

/// The largest object sent as one PUT. S3-compatible stores refuse a single
/// PUT over 5 GiB; above this an object goes up in parts, well short of that.
const SINGLE_PUT_BYTES: usize = 512 << 20;
/// Bytes per part of a multipart upload: 80 parts for a 5 GiB object, far
/// under the 10,000-part limit, and small enough that a failed part is cheap
/// to send again.
const PART_BYTES: usize = 64 << 20;
/// Attempts per part. A long upload meets dropped connections; each part is
/// retried on its own, so one reset never resends the whole object.
const PART_ATTEMPTS: u32 = 8;
const CONTENT_TYPE: &str = "application/octet-stream";

impl S3Backend {
    /// Upload `content` under `key` as a multipart upload, each part retried
    /// on its own. A failure past the last attempt aborts the upload, so no
    /// half-written object and no orphaned parts are left behind.
    async fn put_in_parts(&self, hash: &ContentHash, key: &str, content: &[u8]) -> Result<()> {
        let upload = self.bucket.initiate_multipart_upload(key, CONTENT_TYPE).await
            .with_context(|| format!("Failed to start a multipart upload of {} to S3", hash))?;
        let mut parts = Vec::new();
        for (index, chunk) in content.chunks(PART_BYTES).enumerate() {
            let number = index as u32 + 1;
            let mut attempt = 1;
            let part = loop {
                match self.bucket.put_multipart_chunk(chunk.to_vec(), key, number, &upload.upload_id, CONTENT_TYPE).await {
                    Ok(part) => break part,
                    Err(error) if attempt >= PART_ATTEMPTS => {
                        let _ = self.bucket.abort_upload(key, &upload.upload_id).await;
                        return Err(error).with_context(|| format!("Failed to put part {number} of {} to S3", hash));
                    }
                    Err(_) => {
                        tokio::time::sleep(backoff(attempt)).await;
                        attempt += 1;
                    }
                }
            };
            parts.push(part);
        }
        let completed = self.bucket.complete_multipart_upload(key, &upload.upload_id, parts).await
            .with_context(|| format!("Failed to complete the multipart upload of {} to S3", hash))?;
        if completed.status_code() != 200 {
            let _ = self.bucket.abort_upload(key, &upload.upload_id).await;
            bail!("S3 multipart upload of {} failed to complete: status {}", hash, completed.status_code());
        }
        Ok(())
    }
}

/// A status worth asking again: the server's fault or a rate limit.
fn transient(status: u16) -> bool {
    status == 429 || status >= 500
}

fn backoff(attempt: u32) -> std::time::Duration {
    std::time::Duration::from_millis(250 << attempt.min(6))
}

impl S3Backend {
    /// The length the bucket reports for the object at `hash`, from a HEAD;
    /// `None` when it holds no such object.
    pub async fn stored_len(&self, hash: &ContentHash) -> Result<Option<u64>> {
        let key = self.object_key(hash);
        for attempt in 1..=ATTEMPTS {
            // A 403 or a persistent 5xx is not "absent": surface it rather than
            // reporting a miss that would send callers off to re-upload or
            // give up quietly.
            match self.bucket.head_object(&key).await {
                Ok((head, 200)) => {
                    let len = head.content_length.context("S3 HEAD reported no content length")?;
                    return Ok(Some(u64::try_from(len).context("S3 HEAD reported a negative length")?));
                }
                Ok((_, 404)) => return Ok(None),
                Ok((_, code)) if attempt == ATTEMPTS || !transient(code) => {
                    bail!("S3 HEAD failed for {}: status {}", hash, code)
                }
                Err(error) if attempt == ATTEMPTS => {
                    return Err(error).with_context(|| format!("Failed to HEAD object {} on S3", hash))
                }
                _ => tokio::time::sleep(backoff(attempt)).await,
            }
        }
        unreachable!("the last attempt returns")
    }
}

#[async_trait]
impl Backend for S3Backend {
    async fn get(&self, hash: &ContentHash) -> Result<Vec<u8>> {
        let key = self.object_key(hash);
        for attempt in 1..=ATTEMPTS {
            match self.bucket.get_object(&key).await {
                Ok(response) if response.status_code() == 200 => return Ok(response.to_vec()),
                Ok(response) if attempt == ATTEMPTS || !transient(response.status_code()) => {
                    bail!("S3 GET failed for {}: status {}", hash, response.status_code())
                }
                Err(error) if attempt == ATTEMPTS => {
                    return Err(error).with_context(|| format!("Failed to get object {} from S3", hash))
                }
                _ => tokio::time::sleep(backoff(attempt)).await,
            }
        }
        unreachable!("the last attempt returns")
    }

    async fn put(&self, hash: &ContentHash, content: &[u8]) -> Result<()> {
        let key = self.object_key(hash);
        if content.len() > SINGLE_PUT_BYTES {
            return self.put_in_parts(hash, &key, content).await;
        }
        for attempt in 1..=ATTEMPTS {
            match self.bucket.put_object(&key, content).await {
                Ok(response) if response.status_code() == 200 => return Ok(()),
                Ok(response) if attempt == ATTEMPTS || !transient(response.status_code()) => {
                    bail!("S3 PUT failed for {}: status {}", hash, response.status_code())
                }
                Err(error) if attempt == ATTEMPTS => {
                    return Err(error).with_context(|| format!("Failed to put object {} to S3", hash))
                }
                _ => tokio::time::sleep(backoff(attempt)).await,
            }
        }
        unreachable!("the last attempt returns")
    }

    async fn exists(&self, hash: &ContentHash) -> Result<bool> {
        Ok(self.stored_len(hash).await?.is_some())
    }
    async fn delete(&self, hash: &ContentHash) -> Result<()> {
        let key = self.object_key(hash);
        let response = self
            .bucket
            .delete_object(&key)
            .await
            .with_context(|| format!("Failed to delete object {} from S3", hash))?;

        if response.status_code() != 204 && response.status_code() != 200 {
            bail!(
                "S3 DELETE failed for {}: status {}",
                hash,
                response.status_code()
            );
        }

        Ok(())
    }
}
