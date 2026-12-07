//! An S3-compatible stub on loopback for the crate's tests: enough of the
//! wire (ListObjectsV2 with continuation, HEAD, GET, PUT) for [`S3Backend`]
//! to run its real requests against it, counting each kind. It never holds
//! real credentials and never reaches a real bucket.
//!
//! The stub pages on its own side: a listing answers at most
//! [`S3Stub::page`] keys, whatever `max-keys` asks, as an S3 server may.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::credentials::KeyPair;
use super::s3::{S3Backend, S3Config};

/// What the stub was asked, by kind.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Requests {
    pub lists: usize,
    pub heads: usize,
    pub gets: usize,
    pub puts: usize,
}

#[derive(Default)]
struct State {
    objects: BTreeMap<String, Vec<u8>>,
    requests: Requests,
    /// Key → how many more PUTs of it answer 500.
    failing_puts: HashMap<String, usize>,
    page: usize,
}

/// A running stub; dropped with the test's runtime.
pub struct S3Stub {
    endpoint: String,
    state: Arc<Mutex<State>>,
}

pub const BUCKET: &str = "stub-bucket";
pub const PREFIX: &str = "v1";

impl S3Stub {
    /// Start a stub answering at most `page` keys per listing.
    pub async fn start(page: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind stub");
        let endpoint = format!("http://{}", listener.local_addr().expect("stub addr"));
        let state = Arc::new(Mutex::new(State {
            page,
            ..State::default()
        }));
        let served = state.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let state = served.clone();
                tokio::spawn(async move { serve(stream, state).await });
            }
        });
        Self { endpoint, state }
    }

    /// A backend pointed at this stub, with a throwaway key pair.
    pub fn backend(&self) -> S3Backend {
        let config = S3Config {
            endpoint: self.endpoint.clone(),
            bucket: BUCKET.to_string(),
            prefix: PREFIX.to_string(),
            region: "auto".to_string(),
            credentials_file: None,
        };
        let pair = KeyPair {
            access_key_id: "stub-key".into(),
            secret_access_key: "stub-secret".into(),
        };
        S3Backend::with_key_pair(&config, &pair).expect("stub backend")
    }

    /// Hold `content` under `key` without counting a request.
    pub fn seed(&self, key: &str, content: &[u8]) {
        self.state
            .lock()
            .unwrap()
            .objects
            .insert(key.to_string(), content.to_vec());
    }

    /// Answer the next `times` PUTs of `key` with 500.
    pub fn fail_puts(&self, key: &str, times: usize) {
        self.state.lock().unwrap().failing_puts.insert(key.to_string(), times);
    }

    pub fn requests(&self) -> Requests {
        self.state.lock().unwrap().requests
    }

    pub fn holds(&self, key: &str) -> bool {
        self.state.lock().unwrap().objects.contains_key(key)
    }

    pub fn key_count(&self) -> usize {
        self.state.lock().unwrap().objects.len()
    }
}

struct Request {
    method: String,
    path: String,
    query: Vec<(String, String)>,
    body: Vec<u8>,
}

async fn serve(mut stream: TcpStream, state: Arc<Mutex<State>>) {
    let Some(request) = Request::read_from(&mut stream).await else {
        return;
    };
    let (status, headers, body) = state.lock().unwrap().answer(&request);
    let mut head = format!("HTTP/1.1 {status} {}\r\nConnection: close\r\n", reason(status));
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    if request.method != "HEAD" {
        head.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    head.push_str("\r\n");
    let _ = stream.write_all(head.as_bytes()).await;
    if request.method != "HEAD" {
        let _ = stream.write_all(&body).await;
    }
    let _ = stream.shutdown().await;
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        404 => "Not Found",
        _ => "Internal Server Error",
    }
}

impl Request {
    async fn read_from(stream: &mut TcpStream) -> Option<Request> {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 8192];
        let header_end = loop {
            if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break at + 4;
            }
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&chunk[..n]);
        };
        let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let mut lines = head.split("\r\n");
        let mut start = lines.next()?.split(' ');
        let method = start.next()?.to_string();
        let target = start.next()?.to_string();
        let length = lines
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
            .and_then(|(_, value)| value.trim().parse::<usize>().ok())
            .unwrap_or(0);
        let mut body = buf[header_end..].to_vec();
        while body.len() < length {
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 {
                return None;
            }
            body.extend_from_slice(&chunk[..n]);
        }
        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
        let query = query
            .split('&')
            .filter(|pair| !pair.is_empty())
            .map(|pair| {
                let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
                (Request::unescape(name), Request::unescape(value))
            })
            .collect();
        Some(Request {
            method,
            path: Request::unescape(path),
            query,
            body,
        })
    }

    /// Undo percent-encoding (and `+` for a space) in a path or query part.
    fn unescape(text: &str) -> String {
        let bytes = text.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut at = 0;
        while at < bytes.len() {
            match bytes[at] {
                b'%' if at + 2 < bytes.len() => {
                    match u8::from_str_radix(&text[at + 1..at + 3], 16) {
                        Ok(byte) => out.push(byte),
                        Err(_) => out.extend_from_slice(&bytes[at..at + 3]),
                    }
                    at += 3;
                }
                b'+' => {
                    out.push(b' ');
                    at += 1;
                }
                byte => {
                    out.push(byte);
                    at += 1;
                }
            }
        }
        String::from_utf8_lossy(&out).to_string()
    }
}

type Answer = (u16, Vec<(String, String)>, Vec<u8>);

impl State {
    fn answer(&mut self, request: &Request) -> Answer {
        let state = self;
        let bucket_root = format!("/{BUCKET}/");
        let key = request.path.strip_prefix(&bucket_root).unwrap_or("").to_string();
        let query = |name: &str| request.query.iter().find(|(n, _)| n == name).map(|(_, v)| v.clone());
        match request.method.as_str() {
            "GET" if key.is_empty() && query("list-type").as_deref() == Some("2") => {
                state.requests.lists += 1;
                let prefix = query("prefix").unwrap_or_default();
                let after = query("continuation-token");
                let asked = query("max-keys").and_then(|n| n.parse().ok()).unwrap_or(1000usize);
                let take = asked.min(state.page);
                let mut keys = state
                    .objects
                    .iter()
                    .filter(|(k, _)| k.starts_with(&prefix))
                    .filter(|(k, _)| after.as_ref().is_none_or(|a| k.as_str() > a.as_str()))
                    .map(|(k, v)| (k.clone(), v.len()));
                let page: Vec<(String, usize)> = keys.by_ref().take(take).collect();
                let truncated = keys.next().is_some();
                let mut xml = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                 <ListBucketResult><Name>{BUCKET}</Name><Prefix>{prefix}</Prefix>\
                 <KeyCount>{}</KeyCount><MaxKeys>{asked}</MaxKeys><IsTruncated>{truncated}</IsTruncated>",
                    page.len()
                );
                for (key, size) in &page {
                    xml.push_str(&format!(
                        "<Contents><Key>{key}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>\
                     <ETag>\"stub\"</ETag><Size>{size}</Size><StorageClass>STANDARD</StorageClass></Contents>"
                    ));
                }
                if truncated {
                    let last = &page.last().expect("a truncated page holds a key").0;
                    xml.push_str(&format!("<NextContinuationToken>{last}</NextContinuationToken>"));
                }
                xml.push_str("</ListBucketResult>");
                (
                    200,
                    vec![("Content-Type".into(), "application/xml".into())],
                    xml.into_bytes(),
                )
            }
            "HEAD" => {
                state.requests.heads += 1;
                match state.objects.get(&key) {
                    Some(content) => (
                        200,
                        vec![("Content-Length".into(), content.len().to_string())],
                        Vec::new(),
                    ),
                    None => (404, vec![("Content-Length".into(), "0".into())], Vec::new()),
                }
            }
            "GET" => {
                state.requests.gets += 1;
                match state.objects.get(&key) {
                    Some(content) => (200, Vec::new(), content.clone()),
                    None => (404, Vec::new(), Vec::new()),
                }
            }
            "PUT" => {
                state.requests.puts += 1;
                if let Some(left) = state.failing_puts.get_mut(&key) {
                    if *left > 0 {
                        *left -= 1;
                        return (500, Vec::new(), Vec::new());
                    }
                }
                state.objects.insert(key, request.body.clone());
                (200, vec![("ETag".into(), "\"stub\"".into())], Vec::new())
            }
            _ => (500, Vec::new(), Vec::new()),
        }
    }
}
