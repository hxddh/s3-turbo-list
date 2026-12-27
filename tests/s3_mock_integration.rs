//! End-to-end runs of the `s3tl` binary against an in-process S3 protocol
//! mock (127.0.0.1 only; nothing here contacts a real endpoint).
//!
//! Each test drives the engine through the 1.0 command line and asserts on
//! the result document (`s3tl.result/2`), the Parquet dataset directory, the
//! NDJSON rows, the checkpoint and the requests the mock saw.

mod common;

use arrow::array::{
    Array, DictionaryArray, FixedSizeBinaryArray, RecordBatch, StringArray, UInt16Array,
    UInt64Array,
};
use arrow::datatypes::UInt8Type;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

// ── The mock server ─────────────────────────────────────────

#[derive(Clone, Debug)]
struct RecordedRequest {
    method: String,
    /// Request target without the query (absolute form through a proxy).
    path: String,
    query: BTreeMap<String, String>,
    /// Header names lowercased.
    headers: BTreeMap<String, String>,
    /// The request body (`Content-Length` bytes).
    body: Vec<u8>,
}

struct MockResponse {
    status: u16,
    reason: &'static str,
    body: Vec<u8>,
    drop_connection: bool,
    /// Extra response headers (e.g. a HeadObject's checksums).
    headers: Vec<(String, String)>,
}

impl MockResponse {
    fn ok_xml(body: String) -> Self {
        Self {
            status: 200,
            reason: "OK",
            body: body.into_bytes(),
            drop_connection: false,
            headers: Vec::new(),
        }
    }

    fn ok_bytes(body: Vec<u8>) -> Self {
        Self {
            status: 200,
            reason: "OK",
            body,
            drop_connection: false,
            headers: Vec::new(),
        }
    }

    /// The response with `name: value` added.
    fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }

    fn empty_ok() -> Self {
        Self::ok_xml(String::new())
    }

    /// Close the TCP connection without writing a response, simulating a
    /// connection-level failure (the SDK surfaces a DispatchFailure).
    fn drop_connection() -> Self {
        Self {
            status: 0,
            reason: "",
            body: Vec::new(),
            drop_connection: true,
            headers: Vec::new(),
        }
    }

    fn error(status: u16, code: &str, message: &str) -> Self {
        Self {
            status,
            reason: if status == 503 {
                "Service Unavailable"
            } else {
                "Error"
            },
            body: format!(
                r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{}</Code><Message>{}</Message><RequestId>mock-request</RequestId></Error>"#,
                code, message
            )
            .into_bytes(),
            drop_connection: false,
            headers: Vec::new(),
        }
    }
}

/// Concurrency the mock actually served, so a test can assert that segments
/// overlapped rather than merely that the right requests were sent.
#[derive(Default)]
struct ServedConcurrency {
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl ServedConcurrency {
    fn enter(&self) {
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
    }

    fn leave(&self) {
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

type Handler = dyn Fn(RecordedRequest, usize) -> MockResponse + Send + Sync;

struct MockS3Server {
    addr: std::net::SocketAddr,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
    concurrency: Arc<ServedConcurrency>,
    /// First panic raised inside a handler. Handlers run on connection
    /// threads, where a panic would otherwise surface only as a connection
    /// reset in the client — an assertion failure must not read as a network
    /// error, so it is re-raised when the server is dropped.
    handler_panic: Arc<Mutex<Option<String>>>,
}

impl MockS3Server {
    fn start(
        handler: impl Fn(RecordedRequest, usize) -> MockResponse + Send + Sync + 'static,
    ) -> Self {
        // A blocking accept: `Drop` sets `shutdown` and then connects once to
        // wake it.
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
        let addr = listener.local_addr().expect("mock server local addr");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let shutdown = Arc::new(AtomicBool::new(false));
        let handler: Arc<Handler> = Arc::new(handler);

        let concurrency = Arc::new(ServedConcurrency::default());
        let handler_panic: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

        let thread_requests = requests.clone();
        let thread_shutdown = shutdown.clone();
        let thread_concurrency = Arc::clone(&concurrency);
        let thread_panic = Arc::clone(&handler_panic);
        // One thread per connection: the client opens a connection per request
        // (responses close it), so serving them serially would make every
        // parallel listing look sequential — no test could tell a run that
        // fans out from one that does not, and handler-side latency could not
        // model a slow range.
        let handle = thread::spawn(move || {
            let mut sequence = 0usize;
            let mut workers: Vec<thread::JoinHandle<()>> = Vec::new();
            while !thread_shutdown.load(Ordering::SeqCst) {
                match listener.accept() {
                    // The wake-up connection from `Drop`.
                    Ok(_) if thread_shutdown.load(Ordering::SeqCst) => break,
                    Ok((stream, _)) => {
                        sequence += 1;
                        let seq = sequence;
                        let requests = Arc::clone(&thread_requests);
                        let handler = Arc::clone(&handler);
                        let concurrency = Arc::clone(&thread_concurrency);
                        let panic_slot = Arc::clone(&thread_panic);
                        workers.push(thread::spawn(move || {
                            let result =
                                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                    handle_connection(
                                        stream,
                                        seq,
                                        &requests,
                                        handler.as_ref(),
                                        &concurrency,
                                    )
                                }));
                            if let Err(payload) = result {
                                let message = payload
                                    .downcast_ref::<&str>()
                                    .map(|s| (*s).to_string())
                                    .or_else(|| payload.downcast_ref::<String>().cloned())
                                    .unwrap_or_else(|| "<non-string panic>".to_string());
                                let mut slot = panic_slot.lock().unwrap();
                                if slot.is_none() {
                                    *slot = Some(message);
                                }
                            }
                        }));
                        workers.retain(|worker| !worker.is_finished());
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
            for worker in workers {
                let _ = worker.join();
            }
        });

        Self {
            addr,
            requests,
            shutdown,
            handle: Some(handle),
            concurrency,
            handler_panic,
        }
    }

    /// Highest number of requests the mock served at the same instant.
    fn max_in_flight(&self) -> usize {
        self.concurrency.max_in_flight.load(Ordering::SeqCst)
    }

    fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for MockS3Server {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        // Re-raise a handler assertion on the test thread; on a connection
        // thread it would have reached the client as a reset socket.
        if !thread::panicking()
            && let Some(message) = self.handler_panic.lock().unwrap().take()
        {
            panic!("mock handler panicked: {}", message);
        }
    }
}

fn handle_connection(
    mut stream: TcpStream,
    sequence: usize,
    requests: &Arc<Mutex<Vec<RecordedRequest>>>,
    handler: &Handler,
    concurrency: &ServedConcurrency,
) {
    // On macOS (BSD) an accepted socket can inherit O_NONBLOCK; a read that
    // raced ahead of the client's bytes then failed with WouldBlock and the
    // connection was dropped unrecorded.
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let Some(request) = read_request(&mut stream) else {
        return;
    };
    requests.lock().unwrap().push(request.clone());
    // Count a request as in flight only while its response is being
    // produced: a strictly serial client sends the next request as soon as
    // it has the previous response, possibly before that connection's
    // thread returned.
    concurrency.enter();
    let response = handler(request, sequence);
    concurrency.leave();
    if response.drop_connection {
        let _ = stream.shutdown(std::net::Shutdown::Both);
        return;
    }
    write_response(&mut stream, response);
}

fn read_request(stream: &mut TcpStream) -> Option<RecordedRequest> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }

    let header_end = buf.windows(4).position(|w| w == b"\r\n\r\n")? + 4;
    let request = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = request.lines();
    let first_line = lines.next()?;
    let mut parts = first_line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?;
    let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
    let headers: BTreeMap<String, String> = lines
        .take_while(|line| !line.is_empty())
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_string()))
        .collect();
    let length: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    while buf.len() < header_end + length {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let body = buf[header_end..buf.len().min(header_end + length)].to_vec();
    Some(RecordedRequest {
        method,
        path: path.to_string(),
        query: parse_query(raw_query),
        headers,
        body,
    })
}

fn write_response(stream: &mut TcpStream, response: MockResponse) {
    let body = &response.body;
    let extra: String = response
        .headers
        .iter()
        .map(|(name, value)| format!("{}: {}\r\n", name, value))
        .collect();
    let header = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nContent-Type: application/xml\r\nx-amz-request-id: mock-request\r\nx-amz-id-2: mock-request-2\r\n{}Connection: close\r\n\r\n",
        response.status,
        response.reason,
        body.len(),
        extra
    );
    let _ = stream.write_all(header.as_bytes());
    let _ = stream.write_all(body);
    let _ = stream.flush();
}

fn parse_query(raw: &str) -> BTreeMap<String, String> {
    raw.split('&')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let (key, value) = part.split_once('=').unwrap_or((part, ""));
            (percent_decode(key), percent_decode(value))
        })
        .collect()
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(decoded) = u8::from_str_radix(hex, 16)
        {
            out.push(decoded);
            i += 3;
            continue;
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// `value` as S3 encodes keys and prefixes for `encoding-type=url`: form
/// encoding (space as `+`, `+` as `%2B`), unreserved characters and `/` kept.
fn form_encode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(byte as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{:02X}", byte)),
        }
    }
    out
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

// ── ListObjectsV2 response bodies ───────────────────────────

/// Attributes of one `<Contents>` entry.
struct ObjectXml<'a> {
    key: &'a str,
    size: u64,
    etag: String,
    last_modified: String,
}

impl<'a> ObjectXml<'a> {
    /// Attributes that depend on the entry's position in its page (the
    /// historical mock shape: sizes 100, 101, ...).
    fn by_index(key: &'a str, index: usize) -> Self {
        Self {
            key,
            size: 100 + index as u64,
            etag: format!("{:032x}", index + 1),
            // Valid for pages of any size.
            last_modified: format!(
                "2026-05-17T00:{:02}:{:02}.000Z",
                (index / 60) % 60,
                index % 60
            ),
        }
    }

    /// Attributes that depend only on the key, so the same object looks the
    /// same whichever segment or page lists it (diff tests need this).
    fn stable(key: &'a str) -> Self {
        let hash = key.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
            (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
        });
        Self {
            key,
            size: 10 + key.len() as u64,
            etag: format!("{:032x}", hash),
            last_modified: "2026-05-17T00:00:00.000Z".to_string(),
        }
    }
}

struct PageXml<'a> {
    prefix: &'a str,
    max_keys: i32,
    objects: Vec<ObjectXml<'a>>,
    common_prefixes: &'a [&'a str],
    truncated: bool,
    next_token: Option<&'a str>,
    key_count: bool,
    /// Answer as an endpoint honouring `encoding-type=url`.
    url_encoded: bool,
}

impl PageXml<'_> {
    fn render(&self) -> String {
        let field = |value: &str| {
            if self.url_encoded {
                form_encode(value)
            } else {
                xml_escape(value)
            }
        };
        let contents_xml: String = self
            .objects
            .iter()
            .map(|o| {
                format!(
                    "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>&quot;{}&quot;</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                    field(o.key),
                    o.last_modified,
                    o.etag,
                    o.size
                )
            })
            .collect();
        let common_prefixes_xml: String = self
            .common_prefixes
            .iter()
            .map(|prefix| {
                format!(
                    "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                    field(prefix)
                )
            })
            .collect();
        let next_token_xml = self
            .next_token
            .map(|token| {
                format!(
                    "<NextContinuationToken>{}</NextContinuationToken>",
                    xml_escape(token)
                )
            })
            .unwrap_or_default();
        let key_count_xml = if self.key_count {
            format!(
                "<KeyCount>{}</KeyCount>",
                self.objects.len() + self.common_prefixes.len()
            )
        } else {
            String::new()
        };
        let encoding_xml = if self.url_encoded {
            "<EncodingType>url</EncodingType>"
        } else {
            ""
        };
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>mock-bucket</Name><Prefix>{}</Prefix>{}<MaxKeys>{}</MaxKeys>{}<IsTruncated>{}</IsTruncated>{}{}{}</ListBucketResult>"#,
            field(self.prefix),
            key_count_xml,
            self.max_keys,
            encoding_xml,
            if self.truncated { "true" } else { "false" },
            contents_xml,
            common_prefixes_xml,
            next_token_xml
        )
    }
}

/// A page whose object attributes depend on their position in it.
fn list_bucket_xml(
    prefix: &str,
    max_keys: i32,
    contents: &[&str],
    common_prefixes: &[&str],
    truncated: bool,
    next_token: Option<&str>,
) -> String {
    PageXml {
        prefix,
        max_keys,
        objects: contents
            .iter()
            .enumerate()
            .map(|(i, k)| ObjectXml::by_index(k, i))
            .collect(),
        common_prefixes,
        truncated,
        next_token,
        key_count: true,
        url_encoded: false,
    }
    .render()
}

/// A page whose object attributes depend only on their keys.
fn list_bucket_xml_stable(
    contents: &[&str],
    common_prefixes: &[&str],
    truncated: bool,
    next_token: Option<&str>,
) -> String {
    PageXml {
        prefix: "",
        max_keys: 1000,
        objects: contents.iter().map(|k| ObjectXml::stable(k)).collect(),
        common_prefixes,
        truncated,
        next_token,
        key_count: true,
        url_encoded: false,
    }
    .render()
}

/// A listing page over `keys` as S3 serves it: `page` keys after the
/// request's continuation token or start-after, truncated (with the last key
/// as the token) while more follow. Pages are delayed by `PACE`, probes are
/// not: startup discovery, which now runs while the first segment lists,
/// returns before the first page, so its boundaries reach a segment that is
/// still listing and the test sees the partition it is about.
const PACE: Duration = Duration::from_millis(120);

fn paced_page(keys: &[&str], request: &RecordedRequest, page: usize, stable: bool) -> String {
    thread::sleep(PACE);
    let after = query(request, "continuation-token")
        .or_else(|| query(request, "start-after"))
        .unwrap_or("");
    let rest: Vec<&str> = keys.iter().copied().filter(|k| *k > after).collect();
    let truncated = rest.len() > page;
    let contents = &rest[..rest.len().min(page)];
    let token = contents.last().copied().filter(|_| truncated);
    if stable {
        list_bucket_xml_stable(contents, &[], truncated, token)
    } else {
        list_bucket_xml("", page as i32, contents, &[], truncated, token)
    }
}

fn list_bucket_xml_without_key_count(
    prefix: &str,
    max_keys: i32,
    contents: &[&str],
    truncated: bool,
    next_token: Option<&str>,
) -> String {
    PageXml {
        prefix,
        max_keys,
        objects: contents
            .iter()
            .enumerate()
            .map(|(i, k)| ObjectXml::by_index(k, i))
            .collect(),
        common_prefixes: &[],
        truncated,
        next_token,
        key_count: false,
        url_encoded: false,
    }
    .render()
}

/// A ListObjectsV2 emulator with prefix, delimiter, start-after,
/// continuation-token and max-keys semantics: a start-after that names a
/// CommonPrefix returns that prefix again, because the keys under it sort
/// after it and roll up into it. Honours `encoding-type=url` when
/// `honour_encoding` is set (and ignores it otherwise, as an endpoint may).
fn emulated_list_with(
    keys: &[String],
    q: &BTreeMap<String, String>,
    honour_encoding: bool,
) -> String {
    let prefix = q.get("prefix").cloned().unwrap_or_default();
    let delim = q.get("delimiter").cloned().unwrap_or_default();
    let max: usize = q
        .get("max-keys")
        .and_then(|m| m.parse().ok())
        .unwrap_or(1000);
    let after = q
        .get("continuation-token")
        .cloned()
        .or_else(|| q.get("start-after").cloned())
        .unwrap_or_default();
    let mut entries: Vec<(String, bool)> = Vec::new(); // (name, is_prefix)
    for k in keys
        .iter()
        .filter(|k| k.starts_with(&prefix) && k.as_str() > after.as_str())
    {
        let rest = &k[prefix.len()..];
        let entry = match (!delim.is_empty()).then(|| rest.find(&delim)).flatten() {
            Some(i) => (format!("{}{}", prefix, &rest[..i + delim.len()]), true),
            None => (k.clone(), false),
        };
        if entries.last().is_some_and(|last| last.0 == entry.0) {
            continue;
        }
        // A continuation token naming a prefix resumes past the whole prefix.
        if q.contains_key("continuation-token") && entry.1 && entry.0 == after {
            continue;
        }
        entries.push(entry);
        if entries.len() > max {
            break;
        }
    }
    let truncated = entries.len() > max;
    entries.truncate(max);
    let contents: Vec<&str> = entries
        .iter()
        .filter(|e| !e.1)
        .map(|e| e.0.as_str())
        .collect();
    let prefixes: Vec<&str> = entries
        .iter()
        .filter(|e| e.1)
        .map(|e| e.0.as_str())
        .collect();
    let token = truncated.then(|| entries.last().unwrap().0.clone());
    PageXml {
        prefix: &prefix,
        max_keys: max as i32,
        objects: contents
            .iter()
            .enumerate()
            .map(|(i, k)| ObjectXml::by_index(k, i))
            .collect(),
        common_prefixes: &prefixes,
        truncated,
        next_token: token.as_deref(),
        key_count: true,
        url_encoded: honour_encoding && q.get("encoding-type").map(String::as_str) == Some("url"),
    }
    .render()
}

fn emulated_list(keys: &[String], q: &BTreeMap<String, String>) -> String {
    emulated_list_with(keys, q, false)
}

fn emulated_list_stable(keys: &[String], q: &BTreeMap<String, String>) -> String {
    let prefix = q.get("prefix").cloned().unwrap_or_default();
    let delim = q.get("delimiter").cloned().unwrap_or_default();
    let max: usize = q
        .get("max-keys")
        .and_then(|m| m.parse().ok())
        .unwrap_or(1000);
    let after = q
        .get("continuation-token")
        .cloned()
        .or_else(|| q.get("start-after").cloned())
        .unwrap_or_default();
    let mut entries: Vec<(String, bool)> = Vec::new();
    for k in keys
        .iter()
        .filter(|k| k.starts_with(&prefix) && k.as_str() > after.as_str())
    {
        let rest = &k[prefix.len()..];
        let entry = match (!delim.is_empty()).then(|| rest.find(&delim)).flatten() {
            Some(i) => (format!("{}{}", prefix, &rest[..i + delim.len()]), true),
            None => (k.clone(), false),
        };
        if entries.last().is_some_and(|last| last.0 == entry.0) {
            continue;
        }
        if q.contains_key("continuation-token") && entry.1 && entry.0 == after {
            continue;
        }
        entries.push(entry);
        if entries.len() > max {
            break;
        }
    }
    let truncated = entries.len() > max;
    entries.truncate(max);
    let contents: Vec<&str> = entries
        .iter()
        .filter(|e| !e.1)
        .map(|e| e.0.as_str())
        .collect();
    let prefixes: Vec<&str> = entries
        .iter()
        .filter(|e| e.1)
        .map(|e| e.0.as_str())
        .collect();
    let token = truncated.then(|| entries.last().unwrap().0.clone());
    PageXml {
        prefix: &prefix,
        max_keys: max as i32,
        objects: contents.iter().map(|k| ObjectXml::stable(k)).collect(),
        common_prefixes: &prefixes,
        truncated,
        next_token: token.as_deref(),
        key_count: true,
        url_encoded: false,
    }
    .render()
}

fn query<'a>(request: &'a RecordedRequest, name: &str) -> Option<&'a str> {
    request.query.get(name).map(String::as_str)
}

fn is_delimiter_probe(request: &RecordedRequest) -> bool {
    query(request, "delimiter") == Some("/")
}

fn is_single_key_probe(request: &RecordedRequest) -> bool {
    query(request, "max-keys") == Some("1")
}

// ── Running the binary ──────────────────────────────────────

/// The fail-fast request policy every run gets unless a test overrides it
/// (the shipped defaults are 10 attempts, 1 s backoff, 5 s timeouts).
const FAST_ENV: &[(&str, &str)] = &[
    ("S3TL_MAX_ATTEMPTS", "3"),
    ("S3TL_BACKOFF_SECS", "0"),
    ("S3TL_TIMEOUT_SECS", "2"),
];

fn strings(args: &[&str]) -> Vec<String> {
    args.iter().map(|s| s.to_string()).collect()
}

/// `--endpoint-url <mock> <command> <rest...>`.
fn cli(server: &MockS3Server, command: &str, rest: &[&str]) -> Vec<String> {
    let mut args = strings(&["--endpoint-url", &server.endpoint(), command]);
    args.extend(strings(rest));
    args
}

/// A `Command` for the binary in `cwd` (also its `HOME`), isolated from the
/// developer's AWS profile, proxy and log settings
/// (`common::hermetic_command`), with mock credentials, `AWS_REGION`, the
/// fail-fast request policy, and then `extra_env` (which wins).
fn mock_command(cwd: &Path, extra_env: &[(&str, &str)]) -> Command {
    let mut command = common::hermetic_command(cwd);
    command
        .current_dir(cwd)
        .env("AWS_ACCESS_KEY_ID", "mock-access-key")
        .env("AWS_SECRET_ACCESS_KEY", "mock-secret-key")
        .env("AWS_REGION", "us-east-1")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .envs(FAST_ENV.iter().copied())
        .envs(extra_env.iter().copied());
    command
}

fn run_cli(args: &[String], cwd: &Path) -> (i32, String, String) {
    run_cli_with_env(args, cwd, &[])
}

fn run_cli_with_env(
    args: &[String],
    cwd: &Path,
    extra_env: &[(&str, &str)],
) -> (i32, String, String) {
    let output = mock_command(cwd, extra_env)
        .args(args)
        .output()
        .expect("run s3tl");
    common::exit_and_output(output)
}

/// The result document on stdout (exactly one JSON document).
fn result_of(stdout: &str) -> Value {
    serde_json::from_str(stdout)
        .unwrap_or_else(|e| panic!("stdout is not one JSON document ({}): {}", e, stdout))
}

/// The result of a `-o -` run: the last line of stderr.
fn stderr_result(stderr: &str) -> Value {
    let line = stderr.lines().last().expect("stderr has a result line");
    serde_json::from_str(line)
        .unwrap_or_else(|e| panic!("last stderr line is not a result ({}): {}", e, stderr))
}

/// Assert a run succeeded and return its result.
fn ok_result(code: i32, stdout: &str, stderr: &str) -> Value {
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    let result = result_of(stdout);
    assert_eq!(result["ok"], true, "{}", result);
    assert_eq!(result["status"], "success", "{}", result);
    result
}

/// Assert a run failed with `exit` / `error_code` and return its result.
fn failed_result(code: i32, stdout: &str, stderr: &str, exit: i32, error_code: &str) -> Value {
    assert_eq!(code, exit, "stdout: {}\nstderr: {}", stdout, stderr);
    let result = result_of(stdout);
    assert_eq!(result["ok"], false, "{}", result);
    assert_eq!(result["exit_code"], exit, "{}", result);
    assert_eq!(result["error"]["code"], error_code, "{}", result);
    result
}

fn ndjson_rows(stdout: &str) -> Vec<Value> {
    stdout
        .lines()
        .map(|line| {
            assert!(!line.is_empty(), "blank NDJSON row in {:?}", stdout);
            serde_json::from_str(line).unwrap()
        })
        .collect()
}

fn ndjson_keys(stdout: &str) -> Vec<String> {
    ndjson_rows(stdout)
        .iter()
        .map(|row| row["key"].as_str().unwrap().to_string())
        .collect()
}

// ── Reading a dataset directory ─────────────────────────────

/// Committed part files of a dataset directory, in index order.
fn part_files(dir: &Path) -> Vec<PathBuf> {
    let mut parts: Vec<(usize, String, PathBuf)> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let name = entry.file_name().into_string().ok()?;
            let stem = name.strip_prefix("part-")?.strip_suffix(".parquet")?;
            let (_tag, idx_str) = stem.rsplit_once('-')?;
            let index = idx_str.parse::<usize>().ok()?;
            Some((index, name, entry.path()))
        })
        .collect();
    parts.sort();
    parts.into_iter().map(|(_, _, path)| path).collect()
}

/// Every record batch of the dataset, parts in index order.
fn dataset_batches(dir: &Path) -> Vec<RecordBatch> {
    let parts = part_files(dir);
    assert!(!parts.is_empty(), "no part files in {}", dir.display());
    parts
        .iter()
        .flat_map(|part| {
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(part).unwrap())
                .unwrap()
                .build()
                .unwrap()
                .map(|batch| batch.unwrap())
        })
        .collect()
}

fn dataset_strings(dir: &Path, column: &str) -> Vec<Option<String>> {
    dataset_batches(dir)
        .iter()
        .flat_map(|batch| {
            let col = batch
                .column_by_name(column)
                .unwrap_or_else(|| panic!("no column {}", column));
            if let Some(array) = col.as_any().downcast_ref::<StringArray>() {
                return (0..array.len())
                    .map(|i| (!array.is_null(i)).then(|| array.value(i).to_string()))
                    .collect::<Vec<_>>();
            }
            if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<UInt8Type>>() {
                let values = dict
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                return (0..dict.len())
                    .map(|i| {
                        (!dict.is_null(i))
                            .then(|| values.value(dict.keys().value(i) as usize).to_string())
                    })
                    .collect::<Vec<_>>();
            }
            panic!(
                "column {} has unexpected type {:?}",
                column,
                col.data_type()
            );
        })
        .collect()
}

fn dataset_etags(dir: &Path, prefix: &str) -> Vec<Option<String>> {
    let md5_name = format!("{prefix}etag_md5");
    let parts_name = format!("{prefix}etag_parts");
    let other_name = format!("{prefix}etag_other");
    dataset_batches(dir)
        .iter()
        .flat_map(|batch| {
            let md5 = batch
                .column_by_name(&md5_name)
                .unwrap_or_else(|| panic!("no column {}", md5_name))
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            let parts = batch
                .column_by_name(&parts_name)
                .unwrap_or_else(|| panic!("no column {}", parts_name))
                .as_any()
                .downcast_ref::<UInt16Array>()
                .unwrap();
            let other = batch
                .column_by_name(&other_name)
                .unwrap_or_else(|| panic!("no column {}", other_name))
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..batch.num_rows())
                .map(|i| {
                    if !other.is_null(i) {
                        Some(other.value(i).to_string())
                    } else if !md5.is_null(i) {
                        let h = hex::encode(md5.value(i));
                        let p = if parts.is_null(i) { 0 } else { parts.value(i) };
                        if p > 0 {
                            Some(format!("{h}-{p}"))
                        } else {
                            Some(h)
                        }
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn dataset_u64(dir: &Path, column: &str) -> Vec<Option<u64>> {
    dataset_batches(dir)
        .iter()
        .flat_map(|batch| {
            let array = batch
                .column_by_name(column)
                .unwrap_or_else(|| panic!("no column {}", column))
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .clone();
            (0..array.len())
                .map(|i| (!array.is_null(i)).then(|| array.value(i)))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// The `key` column of every part, in part order.
fn dataset_keys(dir: &Path) -> Vec<String> {
    dataset_strings(dir, "key")
        .into_iter()
        .map(|k| k.expect("key is never null"))
        .collect()
}

fn sorted(mut keys: Vec<String>) -> Vec<String> {
    keys.sort();
    keys
}

/// The `s3tl.schema` key-value metadata of a part file.
fn schema_tag(part: &Path) -> Option<String> {
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(part).unwrap()).unwrap();
    builder
        .metadata()
        .file_metadata()
        .key_value_metadata()?
        .iter()
        .find(|kv| kv.key == "s3tl.schema")
        .and_then(|kv| kv.value.clone())
}

/// Hidden temp parts (`._part-<run_tag>-NNNNN.parquet.tmp`) left in a directory.
fn temp_parts(dir: &Path) -> Vec<String> {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(|e| e.ok()?.file_name().into_string().ok())
                .filter(|name| {
                    (name.starts_with("._part-") || name.starts_with(".part-"))
                        && name.ends_with(".tmp")
                })
                .collect()
        })
        .unwrap_or_default()
}

// ── Checkpoints ─────────────────────────────────────────────

fn checkpoint_path(dir: &Path) -> PathBuf {
    dir.join("_checkpoint")
}

/// Write `DIR/_checkpoint` as an interrupted `list` run of
/// `s3://<bucket>/<prefix>` against `endpoint` would have left it.
fn write_checkpoint(
    dir: &Path,
    bucket: &str,
    prefix: &str,
    endpoint: &str,
    delimiter: &str,
    ranges: &[(&str, Option<&str>)],
) {
    std::fs::create_dir_all(dir).unwrap();
    let remaining: Vec<s3tl::ResumeRange> = ranges
        .iter()
        .map(|(start_after, end)| s3tl::ResumeRange {
            start_after: (*start_after).to_string(),
            end: end.map(str::to_string),
            prefix: None,
            end_exclusive: false,
        })
        .collect();
    let cp = s3tl::Checkpoint::new(
        "a1b2c3d4".to_string(),
        s3tl::CheckpointIdentity {
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
            endpoint_url: Some(endpoint.to_string()),
            delimiter: delimiter.to_string(),
            max_keys: None,
            versions: false,
            target: None,
            compare: None,
        },
        Vec::new(),
        remaining,
    );
    cp.save(dir).unwrap();
}

/// The `start_after` of each range a checkpoint left to list.
fn checkpoint_remaining_starts(dir: &Path) -> Option<Vec<String>> {
    let bytes = std::fs::read(checkpoint_path(dir)).ok()?;
    if bytes.len() < 8 || &bytes[..8] != b"S3TLLDG5" {
        return None;
    }
    let mut pos = 8usize;
    let mut latest: Option<Vec<String>> = None;
    while pos + 8 <= bytes.len() {
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().ok()?) as usize;
        let end = pos + 8 + len;
        if len == 0 || end > bytes.len() {
            break;
        }
        let val: Value = serde_json::from_slice(&bytes[pos + 8..end]).ok()?;
        match val["type"].as_str() {
            Some("header") => assert_eq!(val["schema"], "s3tl.ledger/5"),
            Some("commit") => {
                latest = val["remaining"].as_array().map(|items| {
                    items
                        .iter()
                        .filter_map(|item| item["start_after"].as_str().map(str::to_string))
                        .collect()
                });
            }
            _ => break,
        }
        pos = end;
    }
    latest
}

/// Read the JSON header frame from `DIR/_checkpoint`.
fn checkpoint_header(dir: &Path) -> Value {
    let bytes = std::fs::read(checkpoint_path(dir)).unwrap();
    assert!(bytes.len() >= 16 && &bytes[..8] == b"S3TLLDG5");
    let len = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    serde_json::from_slice(&bytes[16..16 + len]).unwrap()
}

// ── Pagination and protocol fields ──────────────────────────

#[test]
fn local_mock_list_paginates_and_records_protocol_fields() {
    let server = MockS3Server::start(|request, _sequence| {
        assert_eq!(request.method, "GET");
        assert_eq!(request.path.trim_end_matches('/'), "/mock-bucket");
        assert_eq!(query(&request, "list-type"), Some("2"));
        let prefix = query(&request, "prefix").unwrap_or("");
        match query(&request, "continuation-token") {
            None => MockResponse::ok_xml(list_bucket_xml(
                prefix,
                2,
                &["logs/a.txt", "logs/b.txt"],
                &[],
                true,
                Some("token-1"),
            )),
            Some("token-1") => MockResponse::ok_xml(list_bucket_xml(
                prefix,
                2,
                &["logs/c.txt"],
                &["logs/archive/"],
                false,
                None,
            )),
            Some(_) => MockResponse::error(400, "InvalidToken", "unexpected continuation token"),
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let trace = dir.path().join("trace.jsonl");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/logs/",
            "--max-keys",
            "2",
            "--delimiter",
            "/",
            "--trace",
            trace.to_str().unwrap(),
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);

    // The page's CommonPrefix is a row, merged in key order.
    assert_eq!(
        dataset_keys(&out),
        vec!["logs/a.txt", "logs/b.txt", "logs/archive/", "logs/c.txt"]
    );
    assert_eq!(result["command"], "list");
    assert_eq!(result["source"]["bucket"], "mock-bucket");
    assert_eq!(result["source"]["prefix"], "logs/");
    assert_eq!(result["source"]["url"], "s3://mock-bucket/logs/");
    assert_eq!(result["source"]["path_style"], true);
    assert_eq!(result["source"]["region"], "us-east-1");
    assert_eq!(result["stats"]["objects"], 3);
    assert_eq!(result["stats"]["folders"], 1);
    assert_eq!(result["output"]["format"], "parquet");
    assert_eq!(result["output"]["rows"], 4);

    let requests = server.requests();
    let list_requests: Vec<_> = requests.iter().filter(|r| r.method == "GET").collect();
    assert_eq!(list_requests.len(), 2, "{:#?}", list_requests);
    assert_eq!(query(list_requests[0], "prefix"), Some("logs/"));
    assert_eq!(query(list_requests[0], "delimiter"), Some("/"));
    assert_eq!(query(list_requests[0], "max-keys"), Some("2"));
    // Every listing request asks for URL-encoded keys.
    assert!(
        list_requests
            .iter()
            .all(|r| query(r, "encoding-type") == Some("url"))
    );
    assert!(!list_requests[0].query.contains_key("continuation-token"));
    assert_eq!(
        query(list_requests[1], "continuation-token"),
        Some("token-1")
    );

    let trace_events: Vec<Value> = std::fs::read_to_string(trace)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(
        trace_events
            .iter()
            .any(|event| event["next_continuation_token_present"] == true)
    );
    assert!(
        trace_events
            .iter()
            .any(|event| event["common_prefixes_count"] == 1)
    );
    // Each page's event records the continuation token that request sent.
    let page_tokens: Vec<&Value> = trace_events
        .iter()
        .filter(|event| event["operation"] == "ListObjectsV2" && event["http_status"] == 200)
        .filter(|event| event["contents_count"] != 0)
        .map(|event| &event["continuation_token"])
        .collect();
    assert_eq!(page_tokens, [&Value::Null, &Value::from("token-1")]);
    assert!(trace_events.iter().any(|event| {
        event["operation"] == "ListObjectsV2SegmentSummary"
            && event["segment_index"] == 0
            && event["segment_pages"] == 2
            && event["segment_objects"] == 3
            && event["segment_common_prefixes"] == 1
            && event["ended_by"] == "pagination"
    }));
}

#[test]
fn local_mock_list_empty_delimiter_omits_request_parameter() {
    let server = MockS3Server::start(|request, _sequence| {
        assert_eq!(request.method, "GET");
        if is_delimiter_probe(&request) {
            // Startup structural discovery probe — flat namespace, no
            // CommonPrefixes, so the run falls back to a single segment.
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None));
        }
        assert!(
            !request.query.contains_key("delimiter"),
            "{:?}",
            request.query
        );
        // The listing does not wait for startup discovery: a one-page
        // listing answering at once could end the run before the probe is
        // sent. Answered late, the probe always goes out.
        thread::sleep(Duration::from_millis(200));
        MockResponse::ok_xml(list_bucket_xml(
            query(&request, "prefix").unwrap_or(""),
            1000,
            &["logs/a.txt", "logs/nested/b.txt"],
            &[],
            false,
            None,
        ))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--delimiter",
            "",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);

    assert_eq!(dataset_keys(&out), vec!["logs/a.txt", "logs/nested/b.txt"]);
    // The only delimiter-bearing request is the single discovery probe;
    // listing requests omit the empty delimiter entirely.
    let requests = server.requests();
    let probes: Vec<_> = requests
        .iter()
        .filter(|r| r.query.contains_key("delimiter"))
        .collect();
    assert_eq!(probes.len(), 1, "{:#?}", probes);
    assert_eq!(query(probes[0], "delimiter"), Some("/"));
}

// ── Startup partitioning ────────────────────────────────────

#[test]
fn local_mock_list_startup_discovery_splits_segments() {
    let all_keys = ["a/1.txt", "a/x/2.txt", "b/3.txt", "c.txt"];
    let server = MockS3Server::start(move |request, _sequence| {
        assert_eq!(request.method, "GET");
        if is_delimiter_probe(&request) {
            // Startup structural discovery probe.
            let children: &[&str] = match query(&request, "prefix").unwrap_or("") {
                "" => &["a/", "b/"],
                "a/" => &["a/x/"],
                _ => &[],
            };
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], children, false, None));
        }
        // Flat listing request from one of the segments.
        MockResponse::ok_xml(paced_page(&all_keys, &request, 1, false))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);

    // Segments stream concurrently, so output order is not deterministic.
    assert_eq!(sorted(dataset_keys(&out)), all_keys);

    let requests = server.requests();
    // Startup probes carry no start-after; runtime split probes (also
    // delimiter requests) start after a segment's cursor, and may run too
    // once the cut segments are idle.
    let probes: Vec<_> = requests
        .iter()
        .filter(|r| r.query.contains_key("delimiter") && !r.query.contains_key("start-after"))
        .collect();
    let lists: Vec<_> = requests
        .iter()
        .filter(|r| !r.query.contains_key("delimiter"))
        .collect();
    // BFS probes: root, a/, b/, a/x/. Boundaries a/, a/x/, b/: the first
    // segment, listing from the start meanwhile, is cut at those still ahead
    // of it (past its first page, "a/1.txt": a/x/ and b/).
    assert_eq!(probes.len(), 4, "{:#?}", probes);
    let starts: Vec<&str> = lists
        .iter()
        .filter_map(|r| query(r, "start-after"))
        .collect();
    assert!(
        starts.contains(&"a/x/") && starts.contains(&"b/"),
        "{:#?}",
        lists
    );
    // Nothing but the dataset is written: no cache next to the run.
    let mut names: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, vec!["out"]);
}

#[test]
fn local_mock_segment_boundary_key_is_not_dropped() {
    // Discovery cuts the key space at "m/", and "m/" is also a real object:
    // segment ranges are (start_after, end], so the first segment must keep
    // it and the second must start after it.
    let server = MockS3Server::start(|request, _sequence| {
        if is_delimiter_probe(&request) {
            let cps: &[&str] = if query(&request, "prefix").unwrap_or("").is_empty() {
                &["m/"]
            } else {
                &[]
            };
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], cps, false, None));
        }
        MockResponse::ok_xml(paced_page(&["a.txt", "m/", "z.txt"], &request, 1, false))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(sorted(dataset_keys(&out)), vec!["a.txt", "m/", "z.txt"]);
    assert!(
        server
            .requests()
            .iter()
            .any(|r| query(r, "start-after") == Some("m/")),
        "the run must have listed a second segment from m/"
    );
}

#[test]
fn local_mock_multi_segment_boundaries_include_boundary_keys() {
    // The listing ignores segment ends (as S3 does), so every segment sees
    // the keys of the next ones; each boundary key must be emitted once.
    let server = MockS3Server::start(|request, _sequence| {
        if is_delimiter_probe(&request) {
            let cps: &[&str] = if query(&request, "prefix").unwrap_or("").is_empty() {
                &["m/", "t/"]
            } else {
                &[]
            };
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], cps, false, None));
        }
        // Pages run past segment ends (as S3's do): every boundary key
        // must still be emitted once.
        let keys = ["a.txt", "m/", "n.txt", "t/", "u.txt", "z.txt"];
        MockResponse::ok_xml(paced_page(&keys, &request, 2, false))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(
        sorted(dataset_keys(&out)),
        vec!["a.txt", "m/", "n.txt", "t/", "u.txt", "z.txt"]
    );
    assert_eq!(result["stats"]["objects"], 6);
}

#[test]
fn local_mock_no_auto_hints_lists_a_single_chain() {
    let server = MockS3Server::start(|request, _sequence| {
        if request.query.contains_key("start-after") || request.query.contains_key("delimiter") {
            return MockResponse::error(
                500,
                "UnexpectedPartitioning",
                "--no-auto-hints should force single-segment listing",
            );
        }
        MockResponse::ok_xml(list_bucket_xml(
            "",
            1000,
            &["single-segment.txt"],
            &[],
            false,
            None,
        ))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--no-auto-hints",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(dataset_keys(&out), vec!["single-segment.txt"]);
    assert_eq!(server.requests().len(), 1, "{:#?}", server.requests());
}

#[test]
fn local_mock_list_flat_namespace_prepartitions_at_startup() {
    // When structural discovery finds no CommonPrefixes, the run bisects the
    // flat key range up front: parallel segments from the first run, every
    // key exactly once.
    let keys: Vec<String> = (0..200).map(|i| format!("obj-{:04}", i)).collect();
    let all_keys = keys.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        let start_after = query(&request, "start-after").unwrap_or("").to_string();
        if is_delimiter_probe(&request) {
            // Flat namespace, no CommonPrefixes, and more pages to come — a
            // bucket worth partitioning.
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], true, Some("token")));
        }
        if is_single_key_probe(&request) {
            let first: Vec<&str> = all_keys
                .iter()
                .find(|k| k.as_str() > start_after.as_str())
                .map(|k| vec![k.as_str()])
                .unwrap_or_default();
            return MockResponse::ok_xml(list_bucket_xml("", 1, &first, &[], false, None));
        }
        let keys: Vec<&str> = all_keys.iter().map(String::as_str).collect();
        MockResponse::ok_xml(paced_page(&keys, &request, 10, false))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-c", "8", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(sorted(dataset_keys(&out)), keys);

    let requests = server.requests();
    assert!(
        requests.iter().any(is_single_key_probe),
        "expected startup bisection probes (max-keys=1)"
    );
    let segment_starts: std::collections::BTreeSet<&str> = requests
        .iter()
        .filter(|r| !r.query.contains_key("delimiter") && !is_single_key_probe(r))
        .filter_map(|r| query(r, "start-after"))
        .collect();
    assert!(
        segment_starts.len() >= 2,
        "expected multiple parallel segments from startup pre-partitioning, got starts {:?}",
        segment_starts
    );
}

// Flat keys sharing a long constant suffix after a numeric run
// (`obj-000000123.snappy.parquet`) used to defeat bisection: every candidate
// bumped a character inside the suffix, so each cut landed on the key right
// after the range start. Cuts must land near the middle of each range.
#[test]
fn local_mock_list_flat_suffix_heavy_namespace_partitions_evenly() {
    const KEYS: usize = 4000;
    const PAGE: usize = 250;
    let keys: Vec<String> = (0..KEYS)
        .map(|i| format!("obj-{:09}.snappy.parquet", i))
        .collect();

    let all_keys = keys.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        let start_after = query(&request, "start-after").unwrap_or("").to_string();
        if is_delimiter_probe(&request) {
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], true, Some("t")));
        }
        let max_keys: usize = query(&request, "max-keys")
            .and_then(|value| value.parse().ok())
            .unwrap_or(PAGE)
            .min(PAGE);
        let start_idx = match query(&request, "continuation-token") {
            Some(token) => token
                .strip_prefix("off-")
                .and_then(|n| n.parse::<usize>().ok())
                .unwrap_or(0),
            None => all_keys.partition_point(|k| k.as_str() <= start_after.as_str()),
        };
        let page: Vec<&str> = all_keys[start_idx..]
            .iter()
            .take(max_keys)
            .map(String::as_str)
            .collect();
        let next = start_idx + page.len();
        let truncated = next < all_keys.len() && max_keys > 1;
        let token = format!("off-{}", next);
        if max_keys > 1 {
            // Listing pages are paced so startup discovery (a few waves of
            // bisection probes, unpaced) lands before the first segment
            // passes the first cut.
            thread::sleep(PACE * 3);
        }
        MockResponse::ok_xml(list_bucket_xml(
            "",
            max_keys as i32,
            &page,
            &[],
            truncated,
            truncated.then_some(token.as_str()),
        ))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let trace = dir.path().join("trace.jsonl");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "-c",
            "8",
            "-v",
            "--trace",
            trace.to_str().unwrap(),
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(sorted(dataset_keys(&out)), keys);

    // One segment per worker (boundaries + 1 = -c): a ninth segment would
    // wait for a slot and list its whole range alone at the end...
    let count: usize = stderr
        .lines()
        .find_map(|line| {
            line.split_once("Startup discovery: ")
                .and_then(|(_, rest)| rest.split_whitespace().next()?.parse().ok())
        })
        .unwrap_or_else(|| panic!("startup boundary count logged: {}", stderr));
    assert_eq!(count, 7, "{}", stderr);
    // ...each the start of one segment cut from the first (listing from the
    // start meanwhile, it is the only segment discovery's cuts can go to;
    // its children are numbered 1..=count, last cut first), every one a real
    // key.
    let mut boundaries: Vec<(String, u64)> = std::fs::read_to_string(&trace)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|e| e["operation"] == "ListObjectsV2SegmentSummary")
        .filter_map(|e| {
            let index = e["segment_index"].as_u64()?;
            (1..=count as u64)
                .contains(&index)
                .then(|| (e["start_after"].as_str().unwrap().to_string(), index))
        })
        .collect();
    boundaries.sort();
    boundaries.dedup();
    assert_eq!(boundaries.len(), count, "{:?}", boundaries);
    let mut positions: Vec<usize> = boundaries
        .iter()
        .map(|(b, _)| keys.binary_search(b).expect("boundary is a real key"))
        .collect();
    assert!(
        positions.windows(2).all(|w| w[0] < w[1]),
        "{:?}",
        boundaries
    );
    // Balanced: no segment holds more than ~2.5x its even share.
    positions.push(KEYS - 1);
    let mut prev = 0usize;
    let largest = positions
        .iter()
        .map(|&p| {
            let size = p - prev;
            prev = p;
            size
        })
        .max()
        .unwrap();
    let ideal = KEYS / (count + 1);
    assert!(
        largest <= ideal * 5 / 2,
        "largest segment {} keys (ideal {}): {:?}",
        largest,
        ideal,
        boundaries
    );
    // The cut search stays cheap: a bounded number of single-key probes.
    let probes = server
        .requests()
        .iter()
        .filter(|r| is_single_key_probe(r))
        .count();
    assert!(probes <= 120, "{} bisection probes", probes);
}

// A listing that fits in one page has nothing to partition: bisecting it
// costs several single-key probes per cut to split work one request
// already finishes.
#[test]
fn local_mock_single_page_flat_listing_skips_bisection() {
    let keys: Vec<String> = (0..200).map(|i| format!("obj-{:04}", i)).collect();
    let all_keys = keys.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        let start_after = query(&request, "start-after").unwrap_or("").to_string();
        let page: Vec<&str> = all_keys
            .iter()
            .filter(|k| k.as_str() > start_after.as_str())
            .map(String::as_str)
            .collect();
        // Flat and untruncated, whether probed with a delimiter or not.
        MockResponse::ok_xml(list_bucket_xml("", 1000, &page, &[], false, None))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-c", "16", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(sorted(dataset_keys(&out)), keys);

    let requests = server.requests();
    assert!(
        !requests.iter().any(is_single_key_probe),
        "a single-page listing must not pay bisection probes, got {:?}",
        requests
    );
    // At most one structural probe plus one listing request (a fast single-page
    // listing may finish before the concurrent discovery probe even fires).
    assert!((1..=2).contains(&requests.len()), "{:?}", requests);
}

// The discovery probe uses the provider's default page size, so an
// untruncated probe page does not mean the *run* is single-page: with
// --max-keys below that default the same keys paginate, and the run wants
// segments after all.
#[test]
fn local_mock_small_max_keys_still_partitions_untruncated_listing() {
    let keys: Vec<String> = (0..200).map(|i| format!("obj-{:04}", i)).collect();
    let all_keys = keys.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        let start_after = query(&request, "start-after").unwrap_or("").to_string();
        let max_keys: usize = query(&request, "max-keys")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1000);
        if is_delimiter_probe(&request) {
            let all: Vec<&str> = all_keys.iter().map(String::as_str).collect();
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &all, &[], false, None));
        }
        let start_idx = match query(&request, "continuation-token") {
            Some(token) => token
                .strip_prefix("off-")
                .and_then(|n| n.parse::<usize>().ok())
                .unwrap_or(0),
            None => all_keys.partition_point(|k| k.as_str() <= start_after.as_str()),
        };
        let page: Vec<&str> = all_keys[start_idx..]
            .iter()
            .take(max_keys)
            .map(String::as_str)
            .collect();
        let next_idx = start_idx + page.len();
        let truncated = next_idx < all_keys.len();
        let token = format!("off-{}", next_idx);
        MockResponse::ok_xml(list_bucket_xml(
            "",
            max_keys as i32,
            &page,
            &[],
            truncated,
            truncated.then_some(token.as_str()),
        ))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "-c",
            "8",
            "--max-keys",
            "5",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(sorted(dataset_keys(&out)), keys);
    assert!(
        server.requests().iter().any(is_single_key_probe),
        "a run paginating at --max-keys 5 must still pre-partition"
    );
}

// ── Runtime splitting ───────────────────────────────────────

#[test]
fn local_mock_list_runtime_split_covers_long_tail() {
    // The run starts as one segment holding everything. With idle
    // concurrency, the reactor must probe the long tail, split it at a real
    // CommonPrefix, and a child segment must list the right half — with
    // every key emitted exactly once.
    let mut keys: Vec<String> = Vec::new();
    for i in 0..40 {
        keys.push(format!("big/a/{:02}", i));
    }
    for i in 0..20 {
        keys.push(format!("big/b/{:02}", i));
    }
    for i in 0..20 {
        keys.push(format!("big/c/{:02}", i));
    }
    keys.push("small/x".to_string());

    let all_keys = keys.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        assert_eq!(request.method, "GET");
        let prefix = query(&request, "prefix").unwrap_or("").to_string();
        let start_after = query(&request, "start-after").unwrap_or("").to_string();

        if is_delimiter_probe(&request) {
            // Split probe: next-level dirs under `prefix` for keys after
            // `start_after`.
            let mut cps: Vec<String> = all_keys
                .iter()
                .filter(|k| k.starts_with(&prefix) && k.as_str() > start_after.as_str())
                .filter_map(|k| {
                    k[prefix.len()..]
                        .split_once('/')
                        .map(|(d, _)| format!("{}{}/", prefix, d))
                })
                .collect();
            cps.sort();
            cps.dedup();
            let cps_ref: Vec<&str> = cps.iter().map(String::as_str).collect();
            return MockResponse::ok_xml(list_bucket_xml(
                &prefix,
                1000,
                &[],
                &cps_ref,
                false,
                None,
            ));
        }
        if is_single_key_probe(&request) {
            let first: Vec<&str> = all_keys
                .iter()
                .find(|k| k.starts_with(&prefix) && k.as_str() > start_after.as_str())
                .map(|k| vec![k.as_str()])
                .unwrap_or_default();
            return MockResponse::ok_xml(list_bucket_xml(&prefix, 1, &first, &[], false, None));
        }

        // Flat listing with offset-encoded continuation tokens, 2 keys per
        // page, slowed down so the long-tail segment is still running when
        // the reactor's split check fires.
        thread::sleep(Duration::from_millis(80));
        let start_idx = match query(&request, "continuation-token") {
            Some(token) => token
                .strip_prefix("off-")
                .and_then(|n| n.parse::<usize>().ok())
                .unwrap_or(0),
            None => all_keys.partition_point(|k| k.as_str() <= start_after.as_str()),
        };
        let page: Vec<&str> = all_keys[start_idx..]
            .iter()
            .take(2)
            .map(String::as_str)
            .collect();
        let truncated = start_idx + page.len() < all_keys.len();
        let token = truncated.then(|| format!("off-{}", start_idx + page.len()));
        MockResponse::ok_xml(list_bucket_xml(
            &prefix,
            2,
            &page,
            &[],
            truncated,
            token.as_deref(),
        ))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--no-auto-hints",
            "--max-keys",
            "2",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli_with_env(&args, dir.path(), &[("RUST_LOG", "s3tl=info")]);
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    assert!(
        stderr.contains("accepted runtime split"),
        "the run never split at runtime: {}",
        stderr
    );

    // Every key exactly once, regardless of which segment emitted it.
    assert_eq!(sorted(dataset_keys(&out)), keys);

    // A child segment starts listing from an accepted cut inside big/.
    let requests = server.requests();
    assert!(
        requests.iter().any(|r| {
            !r.query.contains_key("delimiter")
                && !is_single_key_probe(r)
                && query(r, "start-after").is_some_and(|sa| sa.starts_with("big/"))
        }),
        "expected a child segment starting inside big/: {:#?}",
        requests
    );
}

#[test]
fn local_mock_list_flat_namespace_runtime_split() {
    // A flat namespace started as one segment (--no-auto-hints): the
    // flat-cut fallback must derive a cut from the cursor (max_keys=1 probe
    // returning a real key) and fan out a child segment — with every key
    // emitted once. 240 keys at ~80ms/page gives the reactor a wide window.
    let keys: Vec<String> = (0..240).map(|i| format!("obj-{:04}", i)).collect();

    let all_keys = keys.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        assert_eq!(request.method, "GET");
        let start_after = query(&request, "start-after").unwrap_or("").to_string();
        if is_delimiter_probe(&request) {
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None));
        }
        if is_single_key_probe(&request) {
            let first: Vec<&str> = all_keys
                .iter()
                .find(|k| k.as_str() > start_after.as_str())
                .map(|k| vec![k.as_str()])
                .unwrap_or_default();
            return MockResponse::ok_xml(list_bucket_xml("", 1, &first, &[], false, None));
        }
        thread::sleep(Duration::from_millis(80));
        let start_idx = match query(&request, "continuation-token") {
            Some(token) => token
                .strip_prefix("off-")
                .and_then(|n| n.parse::<usize>().ok())
                .unwrap_or(0),
            None => all_keys.partition_point(|k| k.as_str() <= start_after.as_str()),
        };
        let page: Vec<&str> = all_keys[start_idx..]
            .iter()
            .take(2)
            .map(String::as_str)
            .collect();
        let truncated = start_idx + page.len() < all_keys.len();
        let token = truncated.then(|| format!("off-{}", start_idx + page.len()));
        MockResponse::ok_xml(list_bucket_xml(
            "",
            2,
            &page,
            &[],
            truncated,
            token.as_deref(),
        ))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--no-auto-hints",
            "--max-keys",
            "2",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(sorted(dataset_keys(&out)), keys);

    let requests = server.requests();
    assert!(
        requests.iter().any(is_single_key_probe),
        "expected at least one flat-cut probe (max-keys=1)"
    );
    assert!(
        requests.iter().any(|r| {
            !r.query.contains_key("delimiter")
                && !is_single_key_probe(r)
                && query(r, "start-after").is_some_and(|sa| sa.starts_with("obj-"))
        }),
        "expected a child segment starting at a flat cut"
    );
}

// ── Outputs: statistics only, NDJSON, Parquet dataset ───────

/// Two pages: logs/a.txt (100), logs/b.txt (101), then images/c.jpg (100).
fn two_page_server() -> MockS3Server {
    MockS3Server::start(|request, _sequence| {
        assert_eq!(request.method, "GET");
        if is_delimiter_probe(&request) {
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None));
        }
        match query(&request, "continuation-token") {
            None => MockResponse::ok_xml(list_bucket_xml(
                "",
                2,
                &["images/c.jpg", "logs/a.txt"],
                &[],
                true,
                Some("token-1"),
            )),
            Some("token-1") => {
                MockResponse::ok_xml(list_bucket_xml("", 2, &["logs/b.txt"], &[], false, None))
            }
            Some(_) => MockResponse::error(400, "InvalidToken", "unexpected continuation token"),
        }
    })
}

#[test]
fn local_mock_without_output_reports_statistics_only() {
    let server = two_page_server();
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "--max-keys", "2", "--no-auto-hints"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    // No diagnostics on stderr for a clean run without -v.
    assert!(stderr.is_empty(), "{}", stderr);

    assert_eq!(result["stats"]["objects"], 3);
    assert_eq!(result["stats"]["folders"], 0);
    assert_eq!(result["stats"]["bytes"], 301);
    assert_eq!(result["output"]["format"], "none");
    assert_eq!(result["output"]["path"], Value::Null);
    assert_eq!(result["output"]["rows"], 0);
    assert_eq!(result["output"]["files"], json!([]));
    // A statistics-only run has nothing to resume.
    assert_eq!(result["resume"], Value::Null);
    assert_eq!(result["diff"], Value::Null);
    // Nothing is written anywhere.
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn local_mock_ndjson_streams_rows_and_puts_the_result_on_stderr() {
    let server = two_page_server();
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--max-keys",
            "2",
            "--no-auto-hints",
            "-o",
            "-",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);

    let rows = ndjson_rows(&stdout);
    assert_eq!(rows.len(), 3, "stdout should contain only NDJSON rows");
    assert_eq!(
        rows[0],
        json!({
            "key": "images/c.jpg",
            "size": 100,
            "last_modified": "2026-05-17T00:00:00.000Z",
            "etag": format!("{:032x}", 1),
            "storage_class": "STANDARD",
        })
    );
    assert_eq!(rows[1]["key"], "logs/a.txt");
    assert_eq!(rows[1]["size"], 101);
    assert_eq!(rows[1]["last_modified"], "2026-05-17T00:00:01.000Z");
    assert_eq!(rows[2]["key"], "logs/b.txt");

    // The result is the last line of stderr, compact.
    let result = stderr_result(&stderr);
    assert_eq!(stderr.lines().last().unwrap().lines().count(), 1);
    assert_eq!(result["ok"], true);
    assert_eq!(result["output"]["format"], "ndjson");
    assert_eq!(result["output"]["path"], "-");
    assert_eq!(result["output"]["rows"], 3);
    assert_eq!(result["stats"]["bytes"], 301);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn local_mock_ndjson_keeps_control_characters_in_keys() {
    // Tab, newline and backslash are legal in XML and in keys; each row must
    // still be one parseable line carrying the exact key.
    let keys = [
        "line\nkey.txt",
        "plain.txt",
        "slash\\key.txt",
        "tab\tkey.txt",
    ];
    let server = MockS3Server::start(move |request, _sequence| {
        let page: Vec<&str> = keys
            .iter()
            .copied()
            .filter(|k| *k > query(&request, "start-after").unwrap_or(""))
            .collect();
        MockResponse::ok_xml(list_bucket_xml("", 1000, &page, &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "--no-auto-hints", "-o", "-"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    assert_eq!(stdout.lines().count(), 4, "{:?}", stdout);
    assert_eq!(ndjson_keys(&stdout), keys);
}

#[test]
fn local_mock_ndjson_emits_no_blank_rows_for_an_empty_listing() {
    let server = MockS3Server::start(|_request, _sequence| {
        MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "list", &["s3://mock-bucket", "-o", "-"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    assert!(stdout.is_empty(), "{:?}", stdout);
    let result = stderr_result(&stderr);
    assert_eq!(result["ok"], true);
    assert_eq!(result["output"]["rows"], 0);
    assert_eq!(result["stats"]["objects"], 0);
}

#[test]
fn local_mock_empty_listing_still_commits_one_readable_part() {
    // Readers need at least one file to see the schema.
    let server = MockS3Server::start(|_request, _sequence| {
        MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    let parts = part_files(&out);
    assert_eq!(parts.len(), 1, "{:?}", parts);
    assert!(dataset_keys(&out).is_empty());
    assert_eq!(schema_tag(&parts[0]).as_deref(), Some("s3tl.list/3"));
    assert_eq!(result["output"]["files"][0]["rows"], 0);
}

#[test]
fn local_mock_dataset_matches_its_result_document() {
    // Relative -o, as an agent would pass it; the result on stdout, the copy
    // in the dataset and the part files must all agree.
    let keys: Vec<String> = (0..2500).map(|i| format!("logs/{:05}.txt", i)).collect();
    let served = keys.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        MockResponse::ok_xml(emulated_list(&served, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket/logs/", "--no-auto-hints", "-o", "out"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    let out = dir.path().join("out");

    // The same document (plus manifest-only `run_tag` & `identity`) is kept next to the data.
    let mut copy: Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("_manifest.json")).unwrap())
            .unwrap();
    let copy_obj = copy.as_object_mut().unwrap();
    assert!(copy_obj.remove("run_tag").is_some());
    assert!(copy_obj.remove("identity").is_some());
    assert_eq!(copy, result);

    assert_eq!(result["output"]["format"], "parquet");
    assert_eq!(result["output"]["path"], "out");
    assert_eq!(result["output"]["rows"], 2500);
    assert_eq!(result["stats"]["objects"], 2500);
    let files = result["output"]["files"].as_array().unwrap();
    let parts = part_files(&out);
    assert_eq!(files.len(), parts.len());
    for (file, part) in files.iter().zip(&parts) {
        assert_eq!(
            Path::new(file["path"].as_str().unwrap()).file_name(),
            part.file_name()
        );
        assert_eq!(
            file["bytes"].as_u64().unwrap(),
            std::fs::metadata(part).unwrap().len()
        );
        assert_eq!(schema_tag(part).as_deref(), Some("s3tl.list/3"));
    }
    let rows: u64 = files.iter().map(|f| f["rows"].as_u64().unwrap()).sum();
    assert_eq!(rows, 2500);
    assert_eq!(dataset_keys(&out), keys);
    // Only committed parts and the result remain: no temp files, no
    // checkpoint after a successful run.
    assert!(temp_parts(&out).is_empty());
    assert!(!checkpoint_path(&out).exists());
    assert_eq!(result["resume"]["resumed"], false);
    assert_eq!(result["resume"]["checkpoint"], Value::Null);
    assert_eq!(result["resume"]["remaining_ranges"], 0);
}

#[test]
fn local_mock_delimiter_listing_of_only_folders_emits_them() {
    // A bucket whose top level holds only "folders" used to list as empty.
    let server = MockS3Server::start(|request, _sequence| {
        assert_eq!(query(&request, "delimiter"), Some("/"));
        MockResponse::ok_xml(list_bucket_xml(
            "",
            1000,
            &[],
            &["dir0/", "dir1/", "dir2/"],
            false,
            None,
        ))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "--delimiter", "/", "-o", "-"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    let rows = ndjson_rows(&stdout);
    let keys: Vec<&str> = rows.iter().map(|r| r["key"].as_str().unwrap()).collect();
    assert_eq!(keys, vec!["dir0/", "dir1/", "dir2/"]);
    for row in &rows {
        assert_eq!(row["size"], 0, "{}", row);
        assert_eq!(row["last_modified"], Value::Null, "{}", row);
        assert_eq!(row["etag"], Value::Null, "{}", row);
    }
    let result = stderr_result(&stderr);
    assert_eq!(result["stats"]["folders"], 3);
    assert_eq!(result["stats"]["objects"], 0);
}

// ── encoding-type=url ───────────────────────────────────────

/// Keys a listing must carry through unchanged, in UTF-8 byte order: a
/// control character (which XML 1.0 cannot carry raw), `%`, `+`, a space
/// and a multi-byte character.
const AWKWARD_KEYS: [&str; 6] = [
    "dir one/ctl\u{1}key.txt",
    "dir one/pct%41.txt",
    "dir one/plain.txt",
    "dir one/plus+sign.txt",
    "dir one/sp ace.txt",
    "dir one/\u{4e2d}.txt",
];

#[test]
fn local_mock_url_encoded_keys_round_trip() {
    // The endpoint honours encoding-type=url: keys and prefixes come back
    // form-encoded with <EncodingType>url</EncodingType>, and must be
    // decoded to exactly what was stored, in every output.
    let keys: Vec<String> = AWKWARD_KEYS.iter().map(|k| k.to_string()).collect();
    let served = keys.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        MockResponse::ok_xml(emulated_list_with(&served, &request.query, true))
    });
    let dir = tempfile::tempdir().unwrap();

    // Two keys per page: the continuation tokens and the resume cursor
    // carry decoded keys too.
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/dir one/",
            "--no-auto-hints",
            "--max-keys",
            "2",
            "-o",
            "-",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    assert_eq!(ndjson_keys(&stdout), keys);
    // Every listing request asked for encoded keys, and the prefix went out
    // as stored (the mock decodes the query).
    for request in server.requests() {
        assert_eq!(query(&request, "encoding-type"), Some("url"));
        assert_eq!(query(&request, "prefix"), Some("dir one/"));
    }

    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket/dir one/", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(dataset_keys(&out), keys);

    // Folder rows are decoded too.
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "--delimiter", "/", "-o", "-"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    assert_eq!(ndjson_keys(&stdout), vec!["dir one/"]);
}

#[test]
fn local_mock_endpoint_ignoring_encoding_type_keeps_keys_verbatim() {
    // An endpoint may ignore encoding-type (no <EncodingType> in the
    // answer): its keys are raw and must not be decoded a second time — a
    // literal '+' stays a '+', a literal "%41" stays "%41".
    let keys: Vec<String> = AWKWARD_KEYS
        .iter()
        .filter(|k| !k.contains('\u{1}'))
        .map(|k| k.to_string())
        .collect();
    let served = keys.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        MockResponse::ok_xml(emulated_list_with(&served, &request.query, false))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/dir one/",
            "--no-auto-hints",
            "--max-keys",
            "2",
            "-o",
            "-",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    assert_eq!(ndjson_keys(&stdout), keys);
}

// ── The listing contract guard ──────────────────────────────

#[test]
fn local_mock_out_of_order_keys_fail_as_an_inconsistent_listing() {
    for (label, page) in [
        ("reordered", vec!["b.txt", "a.txt"]),
        ("repeated", vec!["a.txt", "a.txt"]),
    ] {
        let server = MockS3Server::start(move |_request, _sequence| {
            MockResponse::ok_xml(list_bucket_xml("", 1000, &page, &[], false, None))
        });
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        let args = cli(
            &server,
            "list",
            &[
                "s3://mock-bucket",
                "--no-auto-hints",
                "-o",
                out.to_str().unwrap(),
            ],
        );
        let (code, stdout, stderr) = run_cli(&args, dir.path());
        let result = failed_result(code, &stdout, &stderr, 3, "endpoint.inconsistent_listing");
        assert!(
            result["error"]["message"]
                .as_str()
                .unwrap()
                .contains("out of order"),
            "{}: {}",
            label,
            result
        );
        assert_eq!(result["error"]["retryable"], false);
        // Not retried: the endpoint is broken, not busy.
        assert_eq!(server.requests().len(), 1, "{}", label);
        // A failed run leaves no dataset behind.
        assert!(!out.exists(), "{}", label);
    }
}

#[test]
fn local_mock_page_repeating_keys_before_its_start_after_fails() {
    // An endpoint that ignores start-after hands back keys the chain already
    // has: that would duplicate rows, so it fails the run instead.
    let server = MockS3Server::start(|request, _sequence| {
        let (page, more): (&[&str], bool) = match query(&request, "continuation-token") {
            None => (&["k1", "k2"], true),
            // Following the token returns the first page again.
            Some(_) => (&["k1", "k2"], false),
        };
        MockResponse::ok_xml(list_bucket_xml(
            "",
            2,
            page,
            &[],
            more,
            more.then_some("t1"),
        ))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "list", &["s3://mock-bucket", "--no-auto-hints"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    failed_result(code, &stdout, &stderr, 3, "endpoint.inconsistent_listing");
}

#[test]
fn local_mock_untruncated_page_with_a_token_ends_the_listing() {
    // A token on a page marked IsTruncated=false must not be followed (an
    // endpoint that hands one out on every final page would page forever).
    let server =
        MockS3Server::start(
            |request, _sequence| match query(&request, "continuation-token") {
                None => MockResponse::ok_xml(list_bucket_xml(
                    "",
                    1000,
                    &["a.txt", "b.txt"],
                    &[],
                    false,
                    Some("bogus-token"),
                )),
                Some(_) => MockResponse::error(400, "InvalidToken", "must not be followed"),
            },
        );
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "--no-auto-hints", "-o", "-"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    assert_eq!(ndjson_keys(&stdout), vec!["a.txt", "b.txt"]);
    assert_eq!(server.requests().len(), 1, "{:#?}", server.requests());
}

// ── Retries ─────────────────────────────────────────────────

#[test]
fn local_mock_sdk_retries_transient_list_error() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let handler_attempts = attempts.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        assert_eq!(request.method, "GET");
        if handler_attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            return MockResponse::error(503, "SlowDown", "retry this request");
        }
        MockResponse::ok_xml(list_bucket_xml(
            "",
            1000,
            &["retry/succeeded.txt"],
            &[],
            false,
            None,
        ))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--no-auto-hints",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert!(
        attempts.load(Ordering::SeqCst) >= 2,
        "the initial 503 SlowDown must be retried"
    );
    assert_eq!(dataset_keys(&out), vec!["retry/succeeded.txt"]);
    assert!(result["stats"]["throttled"].as_u64().unwrap() >= 1);
}

#[test]
fn local_mock_retry_after_timeout_advances_without_key_count() {
    // The token page hangs past the request timeout (S3TL_TIMEOUT_SECS=2).
    // The retry must resume with start-after at the last key it has, even
    // though the endpoint sends no <KeyCount>.
    let token_error_count = Arc::new(AtomicUsize::new(0));
    let handler_token_error_count = token_error_count.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        if query(&request, "continuation-token") == Some("token-1") {
            handler_token_error_count.fetch_add(1, Ordering::SeqCst);
            thread::sleep(Duration::from_secs(3));
            return MockResponse::ok_xml(list_bucket_xml(
                "",
                1000,
                &["timeout-late.txt"],
                &[],
                false,
                None,
            ));
        }
        if query(&request, "start-after") == Some("logs/b.txt") {
            return MockResponse::ok_xml(list_bucket_xml(
                "",
                1000,
                &["logs/c.txt"],
                &[],
                false,
                None,
            ));
        }
        if request.query.contains_key("start-after") {
            return MockResponse::error(
                500,
                "UnexpectedStartAfter",
                "retry should resume from the last processed key",
            );
        }
        MockResponse::ok_xml(list_bucket_xml_without_key_count(
            "",
            2,
            &["logs/a.txt", "logs/b.txt"],
            true,
            Some("token-1"),
        ))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--no-auto-hints",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert!(
        token_error_count.load(Ordering::SeqCst) > 0,
        "mock should force a timeout on the token page"
    );
    assert_eq!(
        dataset_keys(&out),
        vec!["logs/a.txt", "logs/b.txt", "logs/c.txt"]
    );
    assert!(
        result["stats"]["timeouts"].as_u64().unwrap() >= 1,
        "{}",
        result
    );
    assert!(
        server.requests().iter().any(|request| {
            query(request, "start-after") == Some("logs/b.txt")
                && !request.query.contains_key("continuation-token")
        }),
        "{:#?}",
        server.requests()
    );
}

// Delimiter pages can contain only CommonPrefixes (no Contents). The resume
// cursor advances over the last CommonPrefix (safe: a prefix sorts before
// every key it covers, and those keys are rolled up into it), so a retry
// after such a page does not restart from scratch.
#[test]
fn local_mock_retry_resumes_after_common_prefixes_only_page() {
    let server = MockS3Server::start(|request, _sequence| {
        if query(&request, "continuation-token") == Some("t1") {
            // Persistent connection-level failure on the token chain: only
            // connection/timeout errors reach the cursor-resume retry.
            return MockResponse::drop_connection();
        }
        match query(&request, "start-after") {
            None => MockResponse::ok_xml(list_bucket_xml(
                "",
                1000,
                &[],
                &["cp1/", "cp2/"],
                true,
                Some("t1"),
            )),
            Some("cp2/") => {
                MockResponse::ok_xml(list_bucket_xml("", 1000, &["zz.txt"], &[], false, None))
            }
            Some(other) => MockResponse::error(400, "UnexpectedStartAfter", other),
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--delimiter",
            "/",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(dataset_keys(&out), vec!["cp1/", "cp2/", "zz.txt"]);
    assert_eq!(result["stats"]["folders"], 2);
    assert_eq!(result["stats"]["objects"], 1);
    assert!(
        server
            .requests()
            .iter()
            .any(|r| query(r, "start-after") == Some("cp2/")),
        "retry must resume after the last CommonPrefix: {:#?}",
        server.requests()
    );
}

#[test]
fn local_mock_delimiter_retry_after_common_prefix_emits_each_folder_once() {
    // Two entries per page, so the first page ends on the CommonPrefix b/.
    let keys: Vec<String> = ["a/1", "a/2", "b/1", "b/2", "c/1", "d.txt", "e.txt"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let failed = Arc::new(AtomicBool::new(false));
    let failed_once = failed.clone();
    let server = MockS3Server::start(move |request, _| {
        // Fail the first continuation request once: the retry restarts the
        // chain with start-after=b/.
        if request.query.contains_key("continuation-token")
            && !failed_once.swap(true, Ordering::SeqCst)
        {
            return MockResponse::error(500, "InternalError", "boom");
        }
        MockResponse::ok_xml(emulated_list(&keys, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://b", "--delimiter", "/", "--max-keys", "2", "-o", "-"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    assert!(
        failed.load(Ordering::SeqCst),
        "the retry path was not exercised"
    );
    assert_eq!(
        ndjson_keys(&stdout),
        ["a/", "b/", "c/", "d.txt", "e.txt"],
        "{}",
        stdout
    );
}

/// One key per page, resumable by either continuation token or `start-after`,
/// with a caller-chosen set of pages that fail hard before they will serve.
///
/// `drops_per_page` is how many times a chosen page drops the connection before
/// answering: the SDK retries internally, so a page has to fail at least
/// `max_attempts` times in a row before the failure surfaces to the segment's
/// own retry loop, which is the layer under test.
fn paged_mock_with_failing_pages(
    total_keys: usize,
    failing: &'static [usize],
    drops_per_page: usize,
) -> (MockS3Server, Arc<Mutex<BTreeMap<usize, usize>>>) {
    let attempts: Arc<Mutex<BTreeMap<usize, usize>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let handler_attempts = Arc::clone(&attempts);
    let server = MockS3Server::start(move |request, _sequence| {
        // A delimiter request is a split probe; an empty result keeps this a
        // single chain, so page order and the retry budget stay observable.
        if request.query.contains_key("delimiter") {
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None));
        }
        let empty = || MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None));

        // Which key this request is asking for, however it was resumed.
        let index = match (
            query(&request, "continuation-token"),
            query(&request, "start-after"),
        ) {
            (Some(token), _) => match token
                .strip_prefix("tok-")
                .and_then(|t| t.parse::<usize>().ok())
            {
                Some(i) => i + 1,
                None => return empty(),
            },
            (None, Some(after)) if !after.is_empty() => match after
                .strip_prefix("key-")
                .and_then(|k| k.parse::<usize>().ok())
            {
                Some(i) => i + 1,
                None => return empty(),
            },
            _ => 0,
        };
        if index >= total_keys {
            return empty();
        }

        if failing.contains(&index) {
            let mut seen = handler_attempts.lock().unwrap();
            let count = seen.entry(index).or_insert(0);
            *count += 1;
            if *count <= drops_per_page {
                return MockResponse::drop_connection();
            }
        }

        let key = format!("key-{:02}", index);
        let last = index + 1 >= total_keys;
        let token = format!("tok-{:02}", index);
        MockResponse::ok_xml(list_bucket_xml(
            "",
            1000,
            &[key.as_str()],
            &[],
            !last,
            if last { None } else { Some(token.as_str()) },
        ))
    });
    (server, attempts)
}

fn paged_run_args(server: &MockS3Server, out: &Path) -> Vec<String> {
    // One segment, listed in order: the budget under test is per-segment,
    // and a fanned-out run would interleave pages from several of them.
    cli(
        server,
        "list",
        &[
            "s3://mock-bucket",
            "--no-auto-hints",
            "-c",
            "1",
            "-o",
            out.to_str().unwrap(),
        ],
    )
}

/// A segment that keeps advancing between hiccups must not run out of retries.
///
/// Regression: `max_attempts` was charged over the segment's whole lifetime and
/// never refunded, so a healthy listing died once it had accumulated that many
/// isolated transient failures — no matter how much ground it had covered.
#[test]
fn local_mock_retry_budget_is_refunded_by_progress() {
    // S3TL_MAX_ATTEMPTS=3, so four separate hiccups is more than a lifetime
    // budget could absorb but each one is survivable on its own.
    const FAILING: &[usize] = &[2, 4, 6, 8];
    let (server, attempts) = paged_mock_with_failing_pages(10, FAILING, 3);

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let (code, stdout, stderr) = run_cli(&paged_run_args(&server, &out), dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(
        dataset_keys(&out),
        (0..10)
            .map(|i| format!("key-{:02}", i))
            .collect::<Vec<String>>(),
        "every page must be listed despite four separate hiccups"
    );

    // Each chosen page really did exhaust the SDK's own retries.
    let seen = attempts.lock().unwrap().clone();
    for index in FAILING {
        assert!(
            seen.get(index).copied().unwrap_or(0) > 3,
            "page {} should have been retried past the SDK budget: {:?}",
            index,
            seen
        );
    }

    // The segment's own retry loop is what resumed: it drops the continuation
    // token and re-requests with `start-after`.
    assert!(
        server.requests().iter().any(|request| {
            query(request, "start-after") == Some("key-01")
                && !request.query.contains_key("continuation-token")
        }),
        "expected a segment-level resume after the first hiccup: {:#?}",
        server.requests()
    );
}

/// The refund must require real progress, or a stuck segment retries forever.
#[test]
fn local_mock_retry_budget_still_exhausts_without_progress() {
    // Page 2 does not answer for the whole first run, so every retry after
    // the first resumes from the same key and buys no ground.
    const FAILING: &[usize] = &[2];
    // S3TL_MAX_ATTEMPTS=3: four attempts, then the run fails.
    let (server, attempts) = paged_mock_with_failing_pages(10, FAILING, 4);

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let (code, stdout, stderr) = run_cli(&paged_run_args(&server, &out), dir.path());
    let result = failed_result(code, &stdout, &stderr, 4, "net.error");
    assert_eq!(result["status"], "failed");
    assert_eq!(result["error"]["retryable"], true);
    assert_eq!(attempts.lock().unwrap()[&2], 4, "the budget ran out");
    // Since 1.6 a list run that failed part-way keeps what it listed and a
    // checkpoint (it used to leave nothing), and says how to continue.
    assert!(result["resume"]["checkpoint"].is_string(), "{result}");
    let hint = result["error"]["hint"].as_str().unwrap();
    assert!(hint.contains("--resume"), "{hint}");
    assert_eq!(dataset_keys(&out), vec!["key-00", "key-01"]);

    // The endpoint recovers: --resume lists the rest, every key once.
    let mut args = paged_run_args(&server, &out);
    args.push("--resume".into());
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);
    let expected: Vec<String> = (0..10).map(|i| format!("key-{i:02}")).collect();
    assert_eq!(sorted(dataset_keys(&out)), expected);
}

// A page that says IsTruncated=true but gives no usable NextContinuationToken,
// or hands back the token it was just sent, is not the end of the listing:
// the attempt fails at the last key seen and the retry resumes with
// start-after.

const GUARD_KEYS: [&str; 6] = ["k1", "k2", "k3", "k4", "k5", "k6"];

/// Keys after `start_after`, at most two per page, and whether more remain.
fn guard_page(start_after: Option<&str>) -> (Vec<&'static str>, bool) {
    let rest: Vec<&str> = GUARD_KEYS
        .iter()
        .copied()
        .filter(|key| start_after.is_none_or(|after| *key > after))
        .collect();
    let page: Vec<&str> = rest.iter().copied().take(2).collect();
    (page, rest.len() > 2)
}

fn guard_list_args(server: &MockS3Server, out: &Path) -> Vec<String> {
    cli(
        server,
        "list",
        &[
            "s3://mock-bucket",
            "--no-auto-hints",
            "-o",
            out.to_str().unwrap(),
        ],
    )
}

#[test]
fn local_mock_truncated_page_without_token_resumes_with_start_after() {
    let server = MockS3Server::start(|request, _sequence| {
        assert!(!request.query.contains_key("continuation-token"));
        let (page, more) = guard_page(query(&request, "start-after"));
        // IsTruncated=true while keys remain, but never a token.
        MockResponse::ok_xml(list_bucket_xml("", 2, &page, &[], more, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let (code, stdout, stderr) = run_cli(&guard_list_args(&server, &out), dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(dataset_keys(&out), GUARD_KEYS);

    let start_afters: Vec<Option<String>> = server
        .requests()
        .iter()
        .map(|r| r.query.get("start-after").cloned())
        .collect();
    assert_eq!(
        start_afters,
        vec![None, Some("k2".to_string()), Some("k4".to_string())]
    );
}

#[test]
fn local_mock_repeated_continuation_token_resumes_with_start_after() {
    let server = MockS3Server::start(|request, _sequence| {
        match query(&request, "continuation-token") {
            // The first page hands out a token; following it returns the
            // next page but repeats the same token, still truncated.
            Some("t1") => {
                let (page, more) = guard_page(Some("k2"));
                MockResponse::ok_xml(list_bucket_xml("", 2, &page, &[], more, Some("t1")))
            }
            Some(other) => MockResponse::error(400, "InvalidToken", other),
            None => {
                let start_after = query(&request, "start-after");
                let (page, more) = guard_page(start_after);
                let token = (start_after.is_none() && more).then_some("t1");
                MockResponse::ok_xml(list_bucket_xml("", 2, &page, &[], more, token))
            }
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let (code, stdout, stderr) = run_cli(&guard_list_args(&server, &out), dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(dataset_keys(&out), GUARD_KEYS);
    assert!(
        server
            .requests()
            .iter()
            .any(|r| query(r, "start-after") == Some("k4")),
        "the retry must resume after the last key listed: {:#?}",
        server.requests()
    );
}

#[test]
fn local_mock_truncated_page_that_never_advances_fails_the_run() {
    let requests_served = Arc::new(AtomicUsize::new(0));
    let served = Arc::clone(&requests_served);
    let server = MockS3Server::start(move |request, _sequence| {
        served.fetch_add(1, Ordering::SeqCst);
        // The first page has keys; every resumed page is empty, truncated
        // and without a token: the chain never gets past k2.
        let page: &[&str] = if request.query.contains_key("start-after") {
            &[]
        } else {
            &["k1", "k2"]
        };
        MockResponse::ok_xml(list_bucket_xml("", 2, page, &[], true, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let (code, stdout, stderr) = run_cli(&guard_list_args(&server, &out), dir.path());
    assert_eq!(code, 3, "stdout: {}\nstderr: {}", stdout, stderr);
    let result = result_of(&stdout);
    assert_eq!(result["ok"], false);
    assert_eq!(result["error"]["code"], "compat.pagination_broken");
    // One advancing attempt, then max_attempts (3) that make no progress.
    assert_eq!(requests_served.load(Ordering::SeqCst), 4);
    // What was listed is kept with a checkpoint to resume from (since 1.6;
    // a failed run used to leave nothing).
    assert_eq!(dataset_keys(&out), vec!["k1", "k2"]);
    assert!(checkpoint_path(&out).exists());
}

#[test]
fn local_mock_continuation_tokens_cycling_over_empty_pages_fail_the_run() {
    // After k1, k2 the endpoint answers empty truncated pages whose tokens
    // cycle A, B, A, ...: no single token repeats the one just sent, so
    // 1.12 paged forever. The cycle is a page that cannot be followed.
    let requests_served = Arc::new(AtomicUsize::new(0));
    let served = Arc::clone(&requests_served);
    let server = MockS3Server::start(move |request, _sequence| {
        let n = served.fetch_add(1, Ordering::SeqCst);
        assert!(n < 1000, "the chain must not page forever");
        let (page, token): (&[&str], &str) = match query(&request, "continuation-token") {
            None if request.query.contains_key("start-after") => (&[], "A"),
            None => (&["k1", "k2"], "A"),
            Some("A") => (&[], "B"),
            Some(_) => (&[], "A"),
        };
        MockResponse::ok_xml(list_bucket_xml("", 2, page, &[], true, Some(token)))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let (code, stdout, stderr) = run_cli(&guard_list_args(&server, &out), dir.path());
    assert_ne!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    assert_eq!(result_of(&stdout)["ok"], false);
    assert_eq!(dataset_keys(&out), vec!["k1", "k2"]);
    assert!(requests_served.load(Ordering::SeqCst) < 50);
}

// ── Throttling must be visible and must be backed off ──────

/// Rate-limit the first `throttle_count` listing requests, then serve
/// normally. Returns the gaps between consecutive listing requests.
fn recovering_throttle_server(throttle_count: usize) -> (MockS3Server, Arc<Mutex<Vec<Duration>>>) {
    let gaps: Arc<Mutex<Vec<Duration>>> = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::new(AtomicUsize::new(0));
    let last = Arc::new(Mutex::new(None::<std::time::Instant>));
    let (g, sn, lt) = (Arc::clone(&gaps), Arc::clone(&seen), Arc::clone(&last));

    let server = MockS3Server::start(move |request, _sequence| {
        if is_delimiter_probe(&request) {
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None));
        }
        if is_single_key_probe(&request) {
            return MockResponse::ok_xml(list_bucket_xml(
                "",
                1,
                &["only-key.txt"],
                &[],
                false,
                None,
            ));
        }
        let now = std::time::Instant::now();
        {
            let mut last_at = lt.lock().unwrap();
            if let Some(prev) = *last_at {
                g.lock().unwrap().push(now.duration_since(prev));
            }
            *last_at = Some(now);
        }
        if sn.fetch_add(1, Ordering::SeqCst) < throttle_count {
            return MockResponse::error(503, "SlowDown", "Please reduce your request rate.");
        }
        MockResponse::ok_xml(list_bucket_xml(
            "",
            1000,
            &["only-key.txt"],
            &[],
            false,
            None,
        ))
    });
    (server, gaps)
}

#[test]
fn local_mock_throttling_backs_off_and_is_reported_as_throttling() {
    // The shipped request policy: the SDK's backoff sequence must fit in
    // the operation budget, so the 503s surface as throttling, not as a
    // stream timeout.
    let (server, gaps) = recovering_throttle_server(2);
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli_with_env(
        &args,
        dir.path(),
        &[
            ("S3TL_MAX_ATTEMPTS", "10"),
            ("S3TL_BACKOFF_SECS", "1"),
            ("S3TL_TIMEOUT_SECS", "5"),
        ],
    );
    let result = ok_result(code, &stdout, &stderr);
    assert!(
        result["stats"]["throttled"].as_u64().unwrap_or(0) >= 2,
        "the endpoint sent two 503 SlowDown responses: {}",
        result["stats"]
    );
    assert_eq!(result["stats"]["timeouts"], 0, "{}", result["stats"]);
    assert_eq!(dataset_keys(&out), vec!["only-key.txt"]);

    // Backed off: re-issuing immediately is the wrong answer to `SlowDown`.
    let observed = gaps.lock().unwrap().clone();
    assert!(
        !observed.is_empty(),
        "expected retries after the throttled responses"
    );
    // The request window shrinks the run's rate; the segment's own retries
    // are spaced from 100 ms, doubling.
    assert!(
        observed
            .iter()
            .all(|gap| *gap >= Duration::from_millis(100)),
        "a retry followed a SlowDown with no pause; gaps were {:?}",
        observed
    );
    assert!(
        observed.windows(2).all(|w| w[1] > w[0]),
        "consecutive throttles back off further: {:?}",
        observed
    );
}

// ── Setup errors ────────────────────────────────────────────

#[test]
fn local_mock_access_denied_is_a_setup_error_that_explains_itself() {
    let server = MockS3Server::start(|_request, _sequence| {
        MockResponse::error(403, "AccessDenied", "Access Denied")
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "list", &["s3://mock-bucket", "--no-auto-hints"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    // Credentials/bucket problems are setup errors (3), not retryable network
    // failures (4), and the reason reaches the result and stderr.
    let result = failed_result(code, &stdout, &stderr, 3, "auth.access_denied");
    assert_eq!(result["error"]["retryable"], false);
    assert!(
        result["error"]["message"]
            .as_str()
            .unwrap()
            .contains("AccessDenied"),
        "{}",
        result
    );
    assert!(result["error"]["hint"].is_string(), "{}", result);
    assert!(
        stderr.contains("auth.access_denied") && stderr.contains("AccessDenied"),
        "stderr: {}",
        stderr
    );
    // Not retried for minutes: one request per attempt at most.
    assert!(server.requests().len() <= 3, "{:#?}", server.requests());
}

#[test]
fn local_mock_fatal_segment_fails_the_run_with_its_own_error() {
    // A non-retryable failure in one segment fails the whole run fast. The
    // sibling segment must not die on "channel closed" errors that would
    // replace the real reason.
    let server = MockS3Server::start(|request, _sequence| {
        if is_delimiter_probe(&request) {
            let cps: &[&str] = if query(&request, "prefix").unwrap_or("").is_empty() {
                &["m/"]
            } else {
                &[]
            };
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], cps, false, None));
        }
        if query(&request, "start-after") == Some("m/") {
            return MockResponse::error(404, "NoSuchBucket", "injected fatal");
        }
        // Root segment: several truncated pages so it is still listing when
        // the sibling segment fails.
        thread::sleep(Duration::from_millis(50));
        match query(&request, "continuation-token") {
            None => MockResponse::ok_xml(list_bucket_xml(
                "",
                1000,
                &["a1.txt"],
                &[],
                true,
                Some("r1"),
            )),
            Some("r1") => MockResponse::ok_xml(list_bucket_xml(
                "",
                1000,
                &["a2.txt"],
                &[],
                true,
                Some("r2"),
            )),
            Some("r2") => {
                MockResponse::ok_xml(list_bucket_xml("", 1000, &["a3.txt"], &[], false, None))
            }
            Some(other) => MockResponse::error(400, "InvalidToken", other),
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = failed_result(code, &stdout, &stderr, 3, "config.no_such_bucket");
    assert!(
        result["error"]["message"]
            .as_str()
            .unwrap()
            .contains("NoSuchBucket"),
        "{}",
        result
    );
    assert!(!stderr.contains("channel closed"), "{}", stderr);
    // No partial dataset: temp parts are deleted and the directory the run
    // created is removed again.
    assert!(!out.exists(), "{:?}", std::fs::read_dir(&out).ok());
}

/// Run with no credentials anywhere the SDK looks: no key variables, no
/// profile, an empty HOME (no shared config files), no instance metadata.
fn run_cli_without_credentials(args: &[String], cwd: &Path) -> (i32, String, String) {
    let mut command = mock_command(cwd, &[]);
    for var in [
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    ] {
        command.env_remove(var);
    }
    common::exit_and_output(command.args(args).output().expect("run s3tl"))
}

#[test]
fn local_mock_missing_credentials_is_a_setup_error_without_retries() {
    // The SDK reports no credentials as a dispatch failure, which used to be
    // retried as a network error for minutes and then exit 4.
    let server = MockS3Server::start(|request, _| {
        MockResponse::ok_xml(emulated_list(&["k".to_string()], &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let started = std::time::Instant::now();
    let list = cli(&server, "list", &["s3://b"]);
    let (code, stdout, stderr) = run_cli_without_credentials(&list, dir.path());
    let result = failed_result(code, &stdout, &stderr, 3, "auth.missing_credentials");
    assert!(result["error"]["hint"].is_string());
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "retried for {:?}",
        started.elapsed()
    );

    let check = cli(&server, "check", &["s3://b"]);
    let (code, stdout, stderr) = run_cli_without_credentials(&check, dir.path());
    let result = failed_result(code, &stdout, &stderr, 3, "auth.missing_credentials");
    assert_eq!(result["check"]["credentials"]["found"], false, "{}", result);
    // Nothing left the process.
    assert!(server.requests().is_empty(), "{:?}", server.requests());
}

#[test]
fn local_mock_custom_endpoint_signs_with_aws_region_else_us_east_1() {
    // A custom endpoint has no bucket-region lookup: the run signs with
    // --region, else AWS_REGION, else us-east-1 — it never fails for want
    // of a region, and never sends a HeadBucket to find one.
    let server = MockS3Server::start(|request, _| {
        MockResponse::ok_xml(emulated_list(&["k".to_string()], &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let signing_region = |request: &RecordedRequest| -> String {
        let auth = request
            .headers
            .get("authorization")
            .expect("signed request");
        // Credential=<key>/<date>/<region>/s3/aws4_request
        auth.split("Credential=")
            .nth(1)
            .and_then(|c| c.split('/').nth(2))
            .unwrap()
            .to_string()
    };
    let cases: [(&str, &[&str], Option<&str>); 3] = [
        ("no region anywhere", &[], None),
        ("AWS_REGION", &[], Some("eu-west-1")),
        ("--region", &["--region", "ap-south-1"], Some("eu-west-1")),
    ];
    for (label, extra, env_region) in cases {
        let before = server.requests().len();
        let mut args = cli(&server, "list", &["s3://b", "--no-auto-hints"]);
        args.extend(strings(extra));
        let mut command = mock_command(dir.path(), &[]);
        command
            .env_remove("AWS_REGION")
            .env_remove("AWS_DEFAULT_REGION");
        if let Some(region) = env_region {
            command.env("AWS_REGION", region);
        }
        let (code, stdout, stderr) = common::exit_and_output(command.args(&args).output().unwrap());
        let result = ok_result(code, &stdout, &stderr);
        let expected = match (extra.is_empty(), env_region) {
            (false, _) => "ap-south-1",
            (true, Some(region)) => region,
            (true, None) => "us-east-1",
        };
        assert_eq!(result["source"]["region"], expected, "{}", label);
        let requests = server.requests();
        let new = &requests[before..];
        assert!(!new.is_empty(), "{}", label);
        for request in new {
            assert_eq!(request.method, "GET", "{}", label);
            assert_eq!(signing_region(request), expected, "{}", label);
        }
    }
}

// ── check: the endpoint probe ───────────────────────────────

#[test]
fn local_mock_check_trace_cannot_write_to_stdout() {
    // stdout carries the one result document for `check` too.
    let server =
        MockS3Server::start(|_request, _| panic!("no request: the trace is refused first"));
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "check",
        &["s3://mock-bucket", "--trace", "/dev/stdout"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    failed_result(code, &stdout, &stderr, 2, "usage.invalid_trace");
    assert!(server.requests().is_empty());
}

#[test]
fn local_mock_check_probe_covers_head_list_and_pagination() {
    let server = MockS3Server::start(|request, _sequence| match request.method.as_str() {
        "HEAD" => MockResponse::empty_ok(),
        "GET" => match query(&request, "continuation-token") {
            Some("probe-page-2") => {
                MockResponse::ok_xml(list_bucket_xml("", 3, &["probe/d.txt"], &[], false, None))
            }
            _ if query(&request, "start-after").is_some() => {
                MockResponse::ok_xml(list_bucket_xml("", 1, &["probe/b.txt"], &[], false, None))
            }
            _ if query(&request, "max-keys") == Some("3") => MockResponse::ok_xml(list_bucket_xml(
                "",
                3,
                &["probe/a.txt", "probe/b.txt", "probe/c.txt"],
                &[],
                true,
                Some("probe-page-2"),
            )),
            _ => MockResponse::ok_xml(list_bucket_xml("", 1, &["probe/a.txt"], &[], false, None)),
        },
        _ => MockResponse::error(405, "MethodNotAllowed", "unexpected method"),
    });

    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "check", &["s3://mock-bucket"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["command"], "check");
    assert_eq!(result["warnings"], json!([]));
    let check = &result["check"];
    assert_eq!(check["credentials"]["found"], true);
    assert_eq!(check["region"], "us-east-1");
    assert_eq!(check["path_style"], true);
    assert_eq!(check["endpoint_url"], server.endpoint());
    assert_eq!(check["proxy"], Value::Null);
    let probe = &check["probe"];
    assert_eq!(probe["overall_status"], "compatible", "{}", probe);
    assert_eq!(probe["bucket"], "mock-bucket");
    assert_eq!(probe["addressing_style"], "path");
    assert!(probe["tests"].as_array().unwrap().iter().any(|test| {
        test["test"] == "ListObjectsV2 pagination check" && test["status"] == "ok"
    }));

    let requests = server.requests();
    assert!(requests.iter().any(|request| request.method == "HEAD"));
    // Path style: the bucket is in the request path, not the host.
    assert!(requests.iter().all(|r| r.path.starts_with("/mock-bucket")));
    assert!(
        requests
            .iter()
            .any(|request| query(request, "continuation-token") == Some("probe-page-2"))
    );
}

#[test]
fn local_mock_check_probe_reports_s3_error_metadata() {
    let server = MockS3Server::start(|_request, _sequence| {
        MockResponse::error(501, "NotImplemented", "delimiter is not supported")
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "check", &["s3://mock-bucket"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    // Every operation failed: an incompatible endpoint must not exit 0.
    // NotImplemented is the endpoint's setup, not a transient (since 1.13;
    // it was `net.error`, exit 4, which a retry could never pass).
    let result = failed_result(code, &stdout, &stderr, 3, "endpoint.unsupported");
    let probe = &result["check"]["probe"];
    assert_eq!(probe["overall_status"], "incompatible");
    let tests = probe["tests"].as_array().unwrap();
    assert!(tests.iter().all(|test| test["status"] == "error"));
    let service_error = tests
        .iter()
        .find(|test| test["s3_error_code"] == "NotImplemented")
        .expect("check should expose a modeled S3 service error");
    assert_eq!(service_error["http_status"], 501);
    assert_eq!(service_error["error_kind"], "service");
    assert_eq!(service_error["diagnostic_code"], "operation_not_supported");
    assert!(
        service_error["recommendation"]
            .as_str()
            .unwrap()
            .contains("does not implement")
    );
    assert_eq!(service_error["request_id"], "mock-request");
    assert_eq!(service_error["request_id_2"], "mock-request-2");
    assert!(service_error["error_message"].is_string());
}

#[test]
fn local_mock_check_access_denied_is_a_setup_error() {
    let server = MockS3Server::start(|_request, _sequence| {
        MockResponse::error(403, "AccessDenied", "Access Denied")
    });
    let dir = tempfile::tempdir().unwrap();
    let trace = dir.path().join("trace.jsonl");
    let args = cli(
        &server,
        "check",
        &["s3://mock-bucket", "--trace", trace.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = failed_result(code, &stdout, &stderr, 3, "auth.access_denied");
    assert_eq!(result["check"]["probe"]["overall_status"], "incompatible");
    // --trace records every probe request.
    let requests = server.requests();
    assert!(!requests.is_empty());
    assert!(
        std::fs::read_to_string(&trace).unwrap().lines().count() >= requests.len(),
        "every probe request is traced"
    );
}

#[test]
fn local_mock_check_result_and_trace_carry_the_contract_fields() {
    // stderr carries only the one human line; the result is on stdout, and
    // probe trace events record the prefix as listing events do.
    let server = MockS3Server::start(|_request, _sequence| {
        MockResponse::error(501, "NotImplemented", "not supported")
    });
    let dir = tempfile::tempdir().unwrap();
    let trace = dir.path().join("trace.jsonl");
    let args = cli(
        &server,
        "check",
        &[
            "s3://mock-bucket/probe/",
            "--trace",
            trace.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = failed_result(code, &stdout, &stderr, 3, "endpoint.unsupported");
    assert_eq!(result["schema"], "s3tl.result/2");
    assert_eq!(result["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(result["status"], "failed");
    assert_eq!(result["warnings"], json!([]));
    assert_eq!(stderr.lines().count(), 1, "{}", stderr);
    assert!(
        stderr.starts_with("s3tl: failed (exit 3): endpoint.unsupported"),
        "{}",
        stderr
    );
    let events: Vec<Value> = std::fs::read_to_string(&trace)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(!events.is_empty());
    for event in &events {
        assert_eq!(event["prefix"], "probe/", "{}", event);
        assert_eq!(event["bucket"], "mock-bucket", "{}", event);
    }
}

#[test]
fn local_mock_check_reports_the_proxy_without_credentials() {
    let dir = tempfile::tempdir().unwrap();
    let args = strings(&[
        "check",
        "--endpoint-url",
        "https://storage.example.test",
        "--path-style",
    ]);
    let (code, stdout, stderr) = run_cli_with_env(
        &args,
        dir.path(),
        &[("HTTPS_PROXY", "http://user:secret@proxy.example.test:3128")],
    );
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["check"]["proxy"], "http://proxy.example.test:3128");
    assert_eq!(result["check"]["probe"], Value::Null);
    assert!(!stdout.contains("secret"), "{}", stdout);
    assert!(!stderr.contains("secret"), "{}", stderr);

    let (code, stdout, stderr) = run_cli_with_env(
        &args,
        dir.path(),
        &[
            ("HTTPS_PROXY", "http://proxy.example.test:3128"),
            ("NO_PROXY", "example.test"),
        ],
    );
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["check"]["proxy"], Value::Null, "{}", result);
}

#[test]
fn local_mock_check_resolves_the_proxy_for_the_bucket_host() {
    // Without a path-style endpoint the request host is bucket-qualified
    // and regional, so a NO_PROXY rule for the regional domain decides it.
    // A dry run resolves this without sending anything.
    let dir = tempfile::tempdir().unwrap();
    let args = strings(&[
        "check",
        "s3://mock-bucket",
        "--region",
        "us-west-2",
        "--dry-run",
    ]);
    let (code, stdout, stderr) = run_cli_with_env(
        &args,
        dir.path(),
        &[("HTTPS_PROXY", "http://proxy.example.test:3128")],
    );
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    let result = result_of(&stdout);
    assert_eq!(result["status"], "planned", "{}", result);
    let check = &result["check"];
    assert_eq!(check["path_style"], false);
    assert!(
        check["request_url"]
            .as_str()
            .unwrap()
            .starts_with("https://mock-bucket.s3.us-west-2.amazonaws.com"),
        "{}",
        check
    );
    assert_eq!(check["proxy"], "http://proxy.example.test:3128");
    assert_eq!(check["probe"], Value::Null);

    let (code, stdout, stderr) = run_cli_with_env(
        &args,
        dir.path(),
        &[
            ("HTTPS_PROXY", "http://proxy.example.test:3128"),
            ("NO_PROXY", ".s3.us-west-2.amazonaws.com"),
        ],
    );
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    let result = result_of(&stdout);
    assert_eq!(result["check"]["proxy"], Value::Null, "{}", result);
}

#[test]
fn local_mock_trace_check_and_results_redact_endpoint_userinfo() {
    let server = MockS3Server::start(|request, _| match request.method.as_str() {
        "HEAD" => MockResponse::empty_ok(),
        _ => MockResponse::ok_xml(emulated_list(&["k".to_string()], &request.query)),
    });
    let dir = tempfile::tempdir().unwrap();
    let endpoint = server
        .endpoint()
        .replacen("http://", "http://user:secretpw@", 1);
    let trace = dir.path().join("trace.jsonl");
    let args = strings(&[
        "--endpoint-url",
        &endpoint,
        "check",
        "s3://b",
        "--trace",
        trace.to_str().unwrap(),
    ]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert!(
        result["check"]["endpoint_url"]
            .as_str()
            .unwrap()
            .contains("<redacted>@"),
        "{}",
        result
    );
    let trace_text = std::fs::read_to_string(&trace).unwrap();
    assert!(!trace_text.is_empty());
    for text in [&stdout, &stderr, &trace_text] {
        assert!(!text.contains("secretpw"), "{}", text);
    }

    // A listing run redacts the endpoint in its result, its copy in the
    // dataset and its trace too.
    let out = dir.path().join("out");
    let list_trace = dir.path().join("list-trace.jsonl");
    let args = strings(&[
        "--endpoint-url",
        &endpoint,
        "list",
        "s3://b",
        "--trace",
        list_trace.to_str().unwrap(),
        "-o",
        out.to_str().unwrap(),
    ]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert!(
        result["source"]["endpoint_url"]
            .as_str()
            .unwrap()
            .contains("<redacted>@"),
        "{}",
        result
    );
    let saved = std::fs::read_to_string(out.join("_manifest.json")).unwrap();
    let list_trace_text = std::fs::read_to_string(&list_trace).unwrap();
    assert!(!list_trace_text.is_empty());
    for text in [&stdout, &stderr, &saved, &list_trace_text] {
        assert!(!text.contains("secretpw"), "{}", text);
    }
}

// ── Output failures ─────────────────────────────────────────

#[test]
fn local_mock_unwritable_trace_path_fails_before_any_request() {
    // A path under a regular file cannot be created, even as root.
    let server = MockS3Server::start(|_request, _sequence| {
        panic!("no S3 request should be issued when output setup fails")
    });
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("blocker"), b"a regular file").unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--trace",
            "blocker/trace.jsonl",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = failed_result(code, &stdout, &stderr, 5, "output.write_failed");
    assert!(
        result["error"]["message"]
            .as_str()
            .unwrap()
            .contains("trace.jsonl"),
        "{}",
        result
    );
    assert!(!stderr.contains("panicked"), "{}", stderr);
    assert!(server.requests().is_empty());
    // The output directory the run created is removed again.
    assert!(!out.exists());
}

#[test]
fn local_mock_output_that_is_not_a_directory_fails_before_any_request() {
    let server = MockS3Server::start(|_request, _sequence| {
        panic!("no S3 request should be issued for an unusable output")
    });
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("taken");
    std::fs::write(&file, b"a regular file").unwrap();
    for output in [file.clone(), file.join("below")] {
        let args = cli(
            &server,
            "list",
            &["s3://mock-bucket", "-o", output.to_str().unwrap()],
        );
        let (code, stdout, stderr) = run_cli(&args, dir.path());
        failed_result(code, &stdout, &stderr, 2, "usage.output_not_a_directory");
    }
    assert_eq!(std::fs::read(&file).unwrap(), b"a regular file");
    assert!(server.requests().is_empty(), "{:#?}", server.requests());
}

// ── A malformed ETag costs its object an ETag, never its segment ──

/// A ListObjectsV2 page whose single object carries a caller-supplied raw
/// ETag, as an S3-compatible endpoint might put it on the wire.
fn list_bucket_xml_with_raw_etag(key: &str, raw_etag: &str, next_token: Option<&str>) -> String {
    let next_token_xml = next_token
        .map(|token| format!("<NextContinuationToken>{}</NextContinuationToken>", token))
        .unwrap_or_default();
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>mock-bucket</Name><Prefix></Prefix><KeyCount>1</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>{}</IsTruncated>{}<Contents><Key>{}</Key><LastModified>2026-05-17T00:00:00.000Z</LastModified><ETag>{}</ETag><Size>10</Size><StorageClass>STANDARD</StorageClass></Contents></ListBucketResult>"#,
        next_token.is_some(),
        next_token_xml,
        xml_escape(key),
        xml_escape(raw_etag),
    )
}

/// Regression: slicing a raw ETag at byte 1 panicked when that byte landed
/// inside a multi-byte character, killing the segment task — and its whole
/// key range vanished from a run that still reported success.
#[test]
fn local_mock_non_ascii_etag_keeps_every_key_and_succeeds() {
    // 34 bytes, so it takes the single-part branch, but byte 1 is mid-character.
    let bad_etag = format!("\u{65e5}{}", "a".repeat(31));
    assert_eq!(bad_etag.len(), 34);

    let bad = bad_etag.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        match query(&request, "continuation-token") {
            None => MockResponse::ok_xml(list_bucket_xml_with_raw_etag(
                "a-good.txt",
                "\"d41d8cd98f00b204e9800998ecf8427e\"",
                Some("token-1"),
            )),
            Some("token-1") => MockResponse::ok_xml(list_bucket_xml_with_raw_etag(
                "b-bad-etag.txt",
                &bad,
                Some("token-2"),
            )),
            _ => MockResponse::ok_xml(list_bucket_xml_with_raw_etag(
                "c-good.txt",
                "\"d41d8cd98f00b204e9800998ecf8427e-3\"",
                None,
            )),
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--no-auto-hints",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);
    assert!(!stderr.contains("panicked"), "{}", stderr);
    assert_eq!(
        dataset_keys(&out),
        vec!["a-good.txt", "b-bad-etag.txt", "c-good.txt"],
        "the object with the malformed ETag — and the rest of its segment — must still be listed"
    );
    let etags = dataset_etags(&out, "");
    assert_eq!(
        etags[0].as_deref(),
        Some("d41d8cd98f00b204e9800998ecf8427e")
    );
    // Not an MD5: kept verbatim (another vendor's format), never mangled.
    assert_eq!(etags[1].as_deref(), Some(bad_etag.as_str()), "{:?}", etags);
    assert_eq!(
        etags[2].as_deref(),
        Some("d41d8cd98f00b204e9800998ecf8427e-3")
    );
    assert_eq!(dataset_u64(&out, "size"), vec![Some(10); 3]);
}

// ── Checkpoint and resume ───────────────────────────────────

#[test]
fn local_mock_resume_lists_only_the_checkpoint_ranges_into_the_same_dataset() {
    // An earlier run committed part-00000 (a.txt) and was interrupted with
    // the range after "m/" left. The resume must list exactly that range,
    // append part-00001, and leave a complete dataset and no checkpoint.
    let seed = MockS3Server::start(|_request, _| {
        MockResponse::ok_xml(list_bucket_xml("", 1000, &["a.txt"], &[], false, None))
    });
    let server = MockS3Server::start(|request, _sequence| {
        if query(&request, "start-after") != Some("m/") {
            return MockResponse::error(
                500,
                "UnexpectedSegment",
                "resume should only request the uncompleted m/ range",
            );
        }
        MockResponse::ok_xml(list_bucket_xml("", 1000, &["z-last.txt"], &[], false, None))
    });

    let dir = tempfile::tempdir().unwrap();
    let seed_out = dir.path().join("seed");
    let args = cli(
        &seed,
        "list",
        &["s3://mock-bucket", "-o", seed_out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);

    let out = dir.path().join("out");
    std::fs::create_dir(&out).unwrap();
    let seed_part = part_files(&seed_out)[0].clone();
    let seed_part_name = seed_part
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let seed_tag = seed_part_name
        .strip_prefix("part-")
        .unwrap()
        .split('-')
        .next()
        .unwrap()
        .to_string();
    let seed_bytes = std::fs::metadata(&seed_part).unwrap().len();
    std::fs::copy(&seed_part, out.join(&seed_part_name)).unwrap();
    // A temp part a crashed run left behind is never committed.
    std::fs::write(
        out.join(format!("._part-{seed_tag}-00007.parquet.tmp")),
        b"garbage",
    )
    .unwrap();
    let cp = s3tl::Checkpoint::new(
        seed_tag.clone(),
        s3tl::CheckpointIdentity {
            bucket: "mock-bucket".to_string(),
            prefix: String::new(),
            endpoint_url: Some(server.endpoint()),
            delimiter: String::new(),
            max_keys: None,
            versions: false,
            target: None,
            compare: None,
        },
        vec![
            s3tl::CommittedChunk {
                chunk_id: 1,
                part_index: 0,
                part_name: seed_part_name.clone(),
                rows: 1,
                file_bytes: seed_bytes,
                objects: 1,
                folders: 0,
                data_bytes: 0,
                min_key: Some("a.txt".into()),
                max_key: Some("a.txt".into()),
                diff: Default::default(),
                prefix_sketch: Vec::new(),
                crc32: 0,
            }
            .seal(),
        ],
        vec![s3tl::ResumeRange {
            start_after: "m/".to_string(),
            end: None,
            prefix: None,
            end_exclusive: false,
        }],
    );
    cp.save(&out).unwrap();

    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-o", out.to_str().unwrap(), "--resume"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);

    let requests = server.requests();
    assert_eq!(requests.len(), 1, "{:#?}", requests);
    assert_eq!(query(&requests[0], "start-after"), Some("m/"));

    // The dataset holds both runs' rows, in part order.
    assert_eq!(dataset_keys(&out), vec!["a.txt", "z-last.txt"]);
    let parts: Vec<String> = part_files(&out)
        .iter()
        .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        parts,
        vec![
            format!("part-{seed_tag}-00000.parquet"),
            format!("part-{seed_tag}-00001.parquet")
        ]
    );
    assert!(temp_parts(&out).is_empty(), "{:?}", temp_parts(&out));
    assert_eq!(
        result["output"]["rows"], 2,
        "cumulative rows across dataset"
    );
    assert_eq!(result["output"]["files"].as_array().unwrap().len(), 2);
    assert_eq!(result["resume"]["resumed"], true);
    assert_eq!(result["resume"]["checkpoint"], Value::Null);
    assert_eq!(result["resume"]["remaining_ranges"], 0);
    assert_eq!(result["resume_state"], "resumed");

    // Nothing is left to resume: a completed resume must not leave a
    // checkpoint that a later --resume would trust and skip ranges by.
    assert!(!checkpoint_path(&out).exists());
    // Resuming again reports the finished dataset's result with already_completed and lists nothing.
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let replayed = ok_result(code, &stdout, &stderr);
    assert_eq!(replayed["resume"]["resumed"], true);
    assert_eq!(replayed["resume_state"], "already_completed");
    assert_eq!(server.requests().len(), 1);
}

/// A dataset that an interrupted run left: part 0 holds `a.txt`, the
/// checkpoint holds the range after "m/" (served by `server`: `z-last.txt`).
fn interrupted_dataset(dir: &Path, server: &MockS3Server) -> PathBuf {
    let seed = MockS3Server::start(|_request, _| {
        MockResponse::ok_xml(list_bucket_xml("", 1000, &["a.txt"], &[], false, None))
    });
    let seed_out = dir.join("seed");
    let args = cli(
        &seed,
        "list",
        &["s3://mock-bucket", "-o", seed_out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir);
    ok_result(code, &stdout, &stderr);
    let out = dir.join("out");
    std::fs::create_dir(&out).unwrap();
    let seed_part = part_files(&seed_out)[0].clone();
    let seed_part_name = seed_part
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let seed_tag = seed_part_name
        .strip_prefix("part-")
        .unwrap()
        .split('-')
        .next()
        .unwrap()
        .to_string();
    let seed_bytes = std::fs::metadata(&seed_part).unwrap().len();
    std::fs::copy(&seed_part, out.join(&seed_part_name)).unwrap();
    let cp = s3tl::Checkpoint::new(
        seed_tag,
        s3tl::CheckpointIdentity {
            bucket: "mock-bucket".to_string(),
            prefix: String::new(),
            endpoint_url: Some(server.endpoint()),
            delimiter: String::new(),
            max_keys: None,
            versions: false,
            target: None,
            compare: None,
        },
        vec![
            s3tl::CommittedChunk {
                chunk_id: 1,
                part_index: 0,
                part_name: seed_part_name,
                rows: 1,
                file_bytes: seed_bytes,
                objects: 1,
                folders: 0,
                data_bytes: 0,
                min_key: Some("a.txt".into()),
                max_key: Some("a.txt".into()),
                diff: Default::default(),
                prefix_sketch: Vec::new(),
                crc32: 0,
            }
            .seal(),
        ],
        vec![s3tl::ResumeRange {
            start_after: "m/".to_string(),
            end: None,
            prefix: None,
            end_exclusive: false,
        }],
    );
    cp.save(&out).unwrap();
    out
}

fn last_range_server() -> MockS3Server {
    MockS3Server::start(|request, _sequence| {
        assert_eq!(query(&request, "start-after"), Some("m/"));
        MockResponse::ok_xml(list_bucket_xml("", 1000, &["z-last.txt"], &[], false, None))
    })
}

#[test]
fn local_mock_resume_that_cannot_write_its_result_takes_its_parts_back() {
    // The listing finishes but `_manifest.json` cannot be written. The
    // dataset must stay what the checkpoint describes (1.12 committed the
    // parts and removed the checkpoint first: complete, yet neither reading
    // as complete nor resumable).
    let server = last_range_server();
    let dir = tempfile::tempdir().unwrap();
    let out = interrupted_dataset(dir.path(), &server);
    std::fs::create_dir(out.join("._manifest.json.tmp")).unwrap();
    let before = std::fs::read(checkpoint_path(&out)).unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-o", out.to_str().unwrap(), "--resume"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = failed_result(code, &stdout, &stderr, 5, "output.write_failed");
    assert!(
        result["error"]["hint"]
            .as_str()
            .unwrap()
            .contains("--resume"),
        "{}",
        result
    );
    assert_eq!(std::fs::read(checkpoint_path(&out)).unwrap(), before);
    assert_eq!(dataset_keys(&out), vec!["a.txt"]);

    // Fixed, the same resume completes the dataset.
    std::fs::remove_dir(out.join("._manifest.json.tmp")).unwrap();
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(dataset_keys(&out), vec!["a.txt", "z-last.txt"]);
    assert!(!checkpoint_path(&out).exists());
}

#[test]
fn local_mock_resume_removes_a_part_its_checkpoint_does_not_account_for() {
    // A resume renamed its part into place and was killed before it saved
    // its checkpoint: the part's keys are still in the checkpoint's ranges.
    // The next resume removes the part instead of listing its keys twice.
    let server = last_range_server();
    let dir = tempfile::tempdir().unwrap();
    let out = interrupted_dataset(dir.path(), &server);
    let identity = s3tl::CheckpointIdentity {
        bucket: "mock-bucket".to_string(),
        prefix: String::new(),
        endpoint_url: Some(server.endpoint()),
        delimiter: String::new(),
        max_keys: None,
        versions: false,
        target: None,
        compare: None,
    };
    let checkpoint = s3tl::Checkpoint::load(&out, &identity).unwrap();
    let part0 = checkpoint.committed_part_names()[0].clone();
    let orphan = format!("part-{}-00001.parquet", checkpoint.run_tag);
    // The orphan (a copy of part 0 stands in for the crashed run's part).
    std::fs::copy(out.join(&part0), out.join(&orphan)).unwrap();

    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-o", out.to_str().unwrap(), "--resume"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(dataset_keys(&out), vec!["a.txt", "z-last.txt"]);
    assert_eq!(result["output"]["files"].as_array().unwrap().len(), 2);
}

#[test]
fn local_mock_checkpoint_does_not_keep_endpoint_credentials() {
    // An endpoint URL with userinfo: the result shows it redacted, and the
    // checkpoint (a file in the dataset) must not keep it either.
    let server = MockS3Server::start(|request, _sequence| {
        if query(&request, "start-after").is_some()
            || query(&request, "continuation-token").is_some()
        {
            return MockResponse::error(500, "InternalError", "keeps failing");
        }
        let keys: Vec<String> = (0..10).map(|i| format!("k{:02}", i)).collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        MockResponse::ok_xml(list_bucket_xml("", 10, &keys, &[], true, Some("k09")))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let endpoint = server.endpoint().replacen("://", "://user:s3cret@", 1);
    let args: Vec<String> = [
        "--endpoint-url",
        endpoint.as_str(),
        "list",
        "s3://mock-bucket",
        "--max-keys",
        "10",
        "-o",
        out.to_str().unwrap(),
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let (code, stdout, stderr) = run_cli_with_env(&args, dir.path(), &[("S3TL_MAX_ATTEMPTS", "1")]);
    let result = failed_result(code, &stdout, &stderr, 4, "net.unavailable");
    assert!(result["resume"]["checkpoint"].is_string(), "{}", result);
    let checkpoint = std::fs::read(checkpoint_path(&out)).unwrap();
    assert!(
        !checkpoint.windows(b"s3cret".len()).any(|w| w == b"s3cret"),
        "credential leaked into checkpoint WAL"
    );
}

#[test]
fn local_mock_failed_resume_keeps_the_checkpoint_and_earlier_parts() {
    let server = MockS3Server::start(|request, _sequence| {
        if query(&request, "start-after") == Some("m/") {
            return MockResponse::error(500, "InternalError", "range should fail");
        }
        MockResponse::error(
            500,
            "UnexpectedSegment",
            "resume should only request the uncompleted m/ range",
        )
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    write_checkpoint(
        &out,
        "mock-bucket",
        "",
        &server.endpoint(),
        "",
        &[("m/", None)],
    );
    let before = std::fs::read(checkpoint_path(&out)).unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-o", out.to_str().unwrap(), "--resume"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = failed_result(code, &stdout, &stderr, 4, "net.unavailable");
    assert_eq!(result["error"]["retryable"], true);

    // The range is not recorded as done: the checkpoint is untouched, and
    // no part of the failed attempt was committed or left behind.
    assert_eq!(std::fs::read(checkpoint_path(&out)).unwrap(), before);
    assert_eq!(
        checkpoint_remaining_starts(&out),
        Some(vec!["m/".to_string()])
    );
    assert!(part_files(&out).is_empty());
    assert!(temp_parts(&out).is_empty());
    assert!(
        server
            .requests()
            .iter()
            .any(|request| query(request, "start-after") == Some("m/")),
        "{:#?}",
        server.requests()
    );
}

#[test]
fn local_mock_resume_that_cannot_write_keeps_the_checkpoint() {
    let server = MockS3Server::start(|_request, _sequence| {
        panic!("no S3 request should be issued when output setup fails")
    });
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("blocker"), b"a regular file").unwrap();
    let out = dir.path().join("out");
    write_checkpoint(
        &out,
        "mock-bucket",
        "",
        &server.endpoint(),
        "",
        &[("m/", None)],
    );
    let before = std::fs::read(checkpoint_path(&out)).unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--trace",
            "blocker/trace.jsonl",
            "-o",
            out.to_str().unwrap(),
            "--resume",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    failed_result(code, &stdout, &stderr, 5, "output.write_failed");
    assert_eq!(
        std::fs::read(checkpoint_path(&out)).unwrap(),
        before,
        "a failed run must neither remove nor rewrite the checkpoint"
    );
    assert!(server.requests().is_empty());
}

#[test]
fn local_mock_resumed_delimiter_listing_inside_a_folder_keeps_the_folder_row() {
    // A delimiter range resumed after a/b/c: a/b/d and a/z sort after it and
    // roll up into a/, which the endpoint returns and the run must emit.
    let cases: [(&[&str], &str, &[&str]); 2] = [
        (
            &["a/b/1", "a/b/c", "a/b/d", "a/z", "b.txt"],
            "",
            &["a/", "b.txt"],
        ),
        (&["a/b/1", "a/b/c", "a/b/d", "a/z"], "a/", &["a/b/", "a/z"]),
    ];
    for (keys, prefix, expected) in cases {
        let keys: Vec<String> = keys.iter().map(|s| s.to_string()).collect();
        let server = MockS3Server::start(move |request, _| {
            MockResponse::ok_xml(emulated_list(&keys, &request.query))
        });
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        write_checkpoint(
            &out,
            "b",
            prefix,
            &server.endpoint(),
            "/",
            &[("a/b/c", None)],
        );
        let url = format!("s3://b/{}", prefix);
        let args = cli(
            &server,
            "list",
            &[
                &url,
                "--delimiter",
                "/",
                "-o",
                out.to_str().unwrap(),
                "--resume",
            ],
        );
        let (code, stdout, stderr) = run_cli(&args, dir.path());
        let result = ok_result(code, &stdout, &stderr);
        assert_eq!(dataset_keys(&out), expected, "prefix '{}'", prefix);
        assert_eq!(result["plan"], Value::Null);
    }
}

/// Keys skewed so bisection produces both tiny segments (which complete
/// without splitting) and a dominant tail of `tail` keys (which splits).
fn skewed_keys(tail: usize) -> Vec<String> {
    let mut keys: Vec<String> = Vec::new();
    for i in 0..40 {
        keys.push(format!("a-{:04}", i));
    }
    for i in 0..40 {
        keys.push(format!("m-{:04}", i));
    }
    for i in 0..tail {
        keys.push(format!("z-{:06}", i));
    }
    keys.sort();
    keys
}

/// A flat namespace whose root page is truncated, so the run bisects into
/// several segments. Listing pages hold 4 keys and each takes
/// `page_latency`, so a long segment pages long enough for runtime
/// splitting to act on it.
fn multi_segment_flat_server(keys: Vec<String>, page_latency: Duration) -> MockS3Server {
    MockS3Server::start(move |request, _sequence| {
        let start_after = query(&request, "start-after").unwrap_or("").to_string();
        if is_delimiter_probe(&request) {
            let head: Vec<&str> = keys.iter().take(3).map(String::as_str).collect();
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &head, &[], true, Some("disc")));
        }
        if is_single_key_probe(&request) {
            let first: Vec<&str> = keys
                .iter()
                .find(|k| k.as_str() > start_after.as_str())
                .map(|k| vec![k.as_str()])
                .unwrap_or_default();
            return MockResponse::ok_xml(list_bucket_xml("", 1, &first, &[], false, None));
        }

        thread::sleep(page_latency);
        let start_idx = match query(&request, "continuation-token") {
            Some(token) => token
                .strip_prefix("off-")
                .and_then(|n| n.parse::<usize>().ok())
                .unwrap_or(0),
            None => keys.partition_point(|k| k.as_str() <= start_after.as_str()),
        };
        let page: Vec<&str> = keys[start_idx.min(keys.len())..]
            .iter()
            .take(4)
            .map(String::as_str)
            .collect();
        let truncated = start_idx + page.len() < keys.len() && !page.is_empty();
        let token = truncated.then(|| format!("off-{}", start_idx + page.len()));
        MockResponse::ok_xml(list_bucket_xml(
            "",
            4,
            &page,
            &[],
            truncated,
            token.as_deref(),
        ))
    })
}

#[test]
fn local_mock_completed_run_with_runtime_splits_leaves_no_checkpoint() {
    // Runtime-split segments are tracked like any other range: a run that
    // listed the whole key space must leave nothing to resume — a stale
    // checkpoint would let a later --resume skip ranges and report success
    // over a short dataset. A tail of 960 keys at 5 ms per 4-key page lists
    // for over a second serially: several split-probe ticks in.
    let keys = skewed_keys(960);
    let server = multi_segment_flat_server(keys.clone(), Duration::from_millis(5));

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-c", "8", "-o", out.to_str().unwrap()],
    );
    // Info level names each accepted runtime split.
    let (code, stdout, stderr) = run_cli_with_env(&args, dir.path(), &[("RUST_LOG", "s3tl=info")]);
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    let result = result_of(&stdout);
    assert!(
        stderr.contains("accepted runtime split"),
        "the run did not split at runtime, so it no longer exercises the \
         split-then-complete path: {}",
        stderr
    );
    assert_eq!(sorted(dataset_keys(&out)), keys);
    assert_eq!(dataset_keys(&out).len(), keys.len(), "no duplicates");
    assert!(!checkpoint_path(&out).exists());
    assert_eq!(result["resume"]["checkpoint"], Value::Null);
    assert_eq!(result["resume"]["remaining_ranges"], 0);

    // An unattended job that always passes --resume gets the finished
    // dataset's own result back, and lists nothing (no remainder is
    // listed silently; since 1.6 this is a success, not usage.no_checkpoint).
    let mut resume = args.clone();
    resume.push("--resume".into());
    let requests = server.requests().len();
    let (code, stdout, stderr) = run_cli(&resume, dir.path());
    let again = ok_result(code, &stdout, &stderr);
    assert_eq!(again["stats"]["objects"], result["stats"]["objects"]);
    assert_eq!(server.requests().len(), requests, "nothing listed");
    assert_eq!(sorted(dataset_keys(&out)), keys);
    // A finished dataset of another source is not this run's to report:
    // another bucket, or --versions, finds nothing to resume.
    for other in [
        cli(
            &server,
            "list",
            &[
                "s3://other-bucket",
                "-c",
                "8",
                "-o",
                out.to_str().unwrap(),
                "--resume",
            ],
        ),
        cli(
            &server,
            "list",
            &[
                "s3://mock-bucket",
                "--versions",
                "-c",
                "8",
                "-o",
                out.to_str().unwrap(),
                "--resume",
            ],
        ),
    ] {
        let (code, stdout, stderr) = run_cli(&other, dir.path());
        failed_result(code, &stdout, &stderr, 2, "usage.checkpoint_mismatch");
    }
    assert_eq!(server.requests().len(), requests, "nothing listed");
    // And a fresh run refuses to mix into the finished dataset.
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    failed_result(code, &stdout, &stderr, 2, "usage.output_not_empty");
}

/// Send `signal` to a running child.
#[cfg(unix)]
fn kill(child: &std::process::Child, signal: &str) {
    let status = Command::new("kill")
        .args([signal, &child.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
}

/// Wait up to `limit` for `child` to exit; its exit code.
#[cfg(unix)]
fn wait_with_limit(child: &mut std::process::Child, limit: Duration) -> Option<i32> {
    let started = std::time::Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status.code();
        }
        if started.elapsed() > limit {
            let _ = child.kill();
            panic!("run did not stop within {:?} of the signal", limit);
        }
        thread::sleep(Duration::from_millis(20));
    }
}

#[cfg(unix)]
#[test]
fn local_mock_interrupted_then_resumed_run_lists_every_key_exactly_once() {
    // The checkpoint records exactly the unwritten ranges (unstarted
    // segments, split children, and in-flight segments cut at their last
    // committed key), so interrupt + --resume yields every key once.
    let keys: Vec<String> = (0..6000).map(|i| format!("k{:05}", i)).collect();
    let served = keys.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        thread::sleep(Duration::from_millis(40));
        let after = query(&request, "continuation-token")
            .or_else(|| query(&request, "start-after"))
            .unwrap_or("")
            .to_string();
        let max_keys: usize = query(&request, "max-keys")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1000);
        let page: Vec<&str> = served
            .iter()
            .filter(|k| k.as_str() > after.as_str())
            .take(max_keys + 1)
            .map(String::as_str)
            .collect();
        let truncated = page.len() > max_keys;
        let page = &page[..page.len().min(max_keys)];
        let token = truncated.then(|| page.last().unwrap().to_string());
        MockResponse::ok_xml(list_bucket_xml(
            "",
            max_keys as i32,
            page,
            &[],
            truncated,
            token.as_deref(),
        ))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--max-keys",
            "50",
            "-c",
            "4",
            "-o",
            out.to_str().unwrap(),
        ],
    );

    let child = mock_command(dir.path(), &[])
        .args(&args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // Interrupt once the listing is well under way (not on a timer, which a
    // slow CI runner could hit before any page or a fast one after the last).
    let waited = std::time::Instant::now();
    while server.requests().len() < 40 && waited.elapsed() < Duration::from_secs(20) {
        thread::sleep(Duration::from_millis(10));
    }
    kill(&child, "-TERM");
    let first = child.wait_with_output().unwrap();
    let (code, stdout, stderr) = common::exit_and_output(first);
    let result = failed_result(code, &stdout, &stderr, 130, "interrupted");
    assert_eq!(result["status"], "interrupted");
    assert_eq!(result["error"]["retryable"], true);
    let remaining = result["resume"]["remaining_ranges"].as_u64().unwrap();
    assert!(remaining > 0, "{}", result);
    assert_eq!(
        result["resume"]["checkpoint"],
        checkpoint_path(&out).display().to_string()
    );
    assert_eq!(
        checkpoint_remaining_starts(&out).unwrap().len() as u64,
        remaining
    );
    let first_rows = result["output"]["rows"].as_u64().unwrap() as usize;
    assert!(
        first_rows < keys.len(),
        "the first run must be interrupted mid-listing"
    );
    // What it listed is committed; nothing half-written is left.
    assert!(temp_parts(&out).is_empty());
    let committed = if part_files(&out).is_empty() {
        0
    } else {
        dataset_keys(&out).len()
    };
    assert_eq!(committed, first_rows);

    let mut resume = args.clone();
    resume.push("--resume".to_string());
    let (code, stdout, stderr) = run_cli(&resume, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["resume"]["resumed"], true);
    assert_eq!(
        result["output"]["rows"].as_u64().unwrap() as usize,
        keys.len()
    );
    assert!(!checkpoint_path(&out).exists());

    // The dataset in the directory is complete: every key exactly once.
    let mut listed = dataset_keys(&out);
    let total = listed.len();
    listed.sort_unstable();
    listed.dedup();
    assert_eq!(total, listed.len(), "resume produced duplicate rows");
    assert_eq!(listed, keys);
}

#[cfg(unix)]
#[test]
fn local_mock_interrupt_during_startup_discovery_stops_promptly() {
    // Every probe is slow and the key space looks flat and endless, so
    // startup discovery would run dozens of probe rounds; an interrupt must
    // stop it at once, without a full first fill of segment tasks.
    let server = MockS3Server::start(|_request, _sequence| {
        thread::sleep(Duration::from_millis(1500));
        MockResponse::ok_xml(list_bucket_xml("", 1, &["k0000"], &[], true, Some("t1")))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "list", &["s3://mock-bucket"]);
    let mut child = mock_command(dir.path(), &[])
        .args(&args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let wait_start = std::time::Instant::now();
    while server.requests().is_empty() && wait_start.elapsed() < Duration::from_secs(5) {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        !server.requests().is_empty(),
        "startup discovery did not issue its first probe within 5s"
    );
    let started = std::time::Instant::now();
    kill(&child, "-INT");
    let code = wait_with_limit(&mut child, Duration::from_secs(20));
    assert_eq!(code, Some(130));
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "{:?}",
        started.elapsed()
    );
    let mut stdout = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut stdout)
        .unwrap();
    let result = result_of(&stdout);
    assert_eq!(result["status"], "interrupted");
    assert_eq!(result["exit_code"], 130);
}

/// SIGTERM after the listing finished while stdout is still held: the rows
/// are all written, so the run reports success.
#[cfg(unix)]
#[test]
fn local_mock_interrupt_after_the_listing_finished_reports_success() {
    let keys: Vec<String> = (0..5000)
        .map(|i| format!("key-{:06}-padding-padding-padding", i))
        .collect();
    let served = keys.clone();
    let server = MockS3Server::start(move |request, _| {
        MockResponse::ok_xml(emulated_list(&served, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "list", &["s3://b", "--no-auto-hints", "-o", "-"]);
    let child = mock_command(dir.path(), &[])
        .args(&args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // Five 1000-key pages list everything; stdout is not read yet, so the
    // writer is still busy when the signal arrives.
    let waited = std::time::Instant::now();
    while server.requests().len() < 5 && waited.elapsed() < Duration::from_secs(20) {
        thread::sleep(Duration::from_millis(5));
    }
    thread::sleep(Duration::from_millis(500));
    kill(&child, "-TERM");
    let output = child.wait_with_output().unwrap();
    let (code, stdout, stderr) = common::exit_and_output(output);
    assert_eq!(stdout.lines().count(), keys.len(), "{}", stderr);
    assert_eq!(code, 0, "{}", stderr);
    assert_eq!(stderr_result(&stderr)["status"], "success");
}

// ── Diff ────────────────────────────────────────────────────

/// Keys of the bucket a diff request is for (by its path), or `None`.
fn diff_side<'a>(
    request: &RecordedRequest,
    left: &'a [&'a str],
    right: &'a [&'a str],
) -> Option<&'a [&'a str]> {
    if request.path.starts_with("/left") {
        Some(left)
    } else if request.path.starts_with("/right") {
        Some(right)
    } else {
        None
    }
}

#[test]
fn local_mock_diff_lists_sides_in_parallel_segments() {
    // The left side's startup discovery finds one CommonPrefix ("m/") and
    // lists two segments; the right side is a flat namespace, so the
    // flat-cut bisection (max-keys=1 probes) partitions it instead. The
    // merge must classify across both sides' segment boundaries with every
    // key exactly once, and write only the keys that differ.
    const LEFT: [&str; 3] = ["a.txt", "left-only.txt", "z-extra.txt"];
    const RIGHT: [&str; 3] = ["a.txt", "right-only.txt", "z-extra.txt"];

    let server = MockS3Server::start(move |request, _sequence| {
        let Some(bucket_keys) = diff_side(&request, &LEFT, &RIGHT) else {
            return MockResponse::error(500, "UnexpectedBucket", &request.path);
        };
        let start_after = query(&request, "start-after").unwrap_or("").to_string();
        if is_delimiter_probe(&request) {
            if request.path.starts_with("/left") {
                let prefix = query(&request, "prefix").unwrap_or("");
                let cps: &[&str] = if prefix.is_empty() { &["m/"] } else { &[] };
                return MockResponse::ok_xml(list_bucket_xml_stable(&[], cps, false, None));
            }
            // Flat, and more pages to come: a side worth partitioning.
            return MockResponse::ok_xml(list_bucket_xml_stable(&[], &[], true, Some("token")));
        }
        if is_single_key_probe(&request) {
            let first: Vec<&str> = bucket_keys
                .iter()
                .copied()
                .filter(|k| *k > start_after.as_str())
                .take(1)
                .collect();
            return MockResponse::ok_xml(list_bucket_xml_stable(&first, &[], false, None));
        }
        MockResponse::ok_xml(paced_page(bucket_keys, &request, 1, true))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "diff",
        &["s3://left", "s3://right", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["command"], "diff");
    assert_eq!(
        result["diff"],
        json!({"left_only": 1, "right_only": 1, "changed": 0, "equal": 2, "verified_equal": 0, "unverified": 0})
    );
    assert_eq!(result["target"]["bucket"], "right");
    assert_eq!(result["output"]["rows"], 2);
    // A finished diff into a directory leaves no checkpoint (since 1.13 a
    // diff reports its resume state like a list).
    assert_eq!(
        result["resume"],
        json!({"resumed": false, "checkpoint": null, "remaining_ranges": 0})
    );
    assert_eq!(dataset_keys(&out), vec!["left-only.txt", "right-only.txt"]);
    assert_eq!(
        dataset_strings(&out, "status"),
        vec![
            Some("left_only".to_string()),
            Some("right_only".to_string())
        ]
    );
    assert_eq!(
        schema_tag(&part_files(&out)[0]).as_deref(),
        Some("s3tl.diff/3")
    );

    let requests = server.requests();
    // Left side lists two segments: one chain from the start (its later
    // pages follow the continuation token), one cut off at m/.
    let left_lists: Vec<_> = requests
        .iter()
        .filter(|r| {
            r.path.starts_with("/left")
                && !r.query.contains_key("delimiter")
                && !is_single_key_probe(r)
        })
        .collect();
    let starts: Vec<Option<&str>> = left_lists
        .iter()
        .filter(|r| !r.query.contains_key("continuation-token"))
        .map(|r| query(r, "start-after"))
        .collect();
    // (Runtime splits may add more once the cut segments are idle.)
    assert!(starts.len() >= 2, "{:#?}", left_lists);
    assert!(left_lists.iter().any(|r| query(r, "start-after").is_none()));
    assert!(
        left_lists
            .iter()
            .any(|r| query(r, "start-after") == Some("m/"))
    );
    // Right side: flat-cut bisection probes partition the flat namespace.
    assert!(
        requests
            .iter()
            .any(|r| r.path.starts_with("/right") && is_single_key_probe(r)),
        "expected right-side flat-cut probes to partition the flat namespace",
    );
}

#[test]
fn local_mock_diff_identical_sides_write_no_rows() {
    // Identical contents: the ordered merge pairs every key with its twin,
    // counts it equal, and writes nothing — but still one readable part.
    const KEYS: [&str; 3] = ["a.txt", "m/b.txt", "z.txt"];
    let server = MockS3Server::start(move |request, _sequence| {
        if diff_side(&request, &KEYS, &KEYS).is_none() {
            return MockResponse::error(500, "UnexpectedBucket", &request.path);
        }
        if is_delimiter_probe(&request) {
            return MockResponse::ok_xml(list_bucket_xml_stable(&[], &[], false, None));
        }
        let start_after = query(&request, "start-after").unwrap_or("").to_string();
        let contents: Vec<&str> = KEYS
            .iter()
            .copied()
            .filter(|k| *k > start_after.as_str())
            .collect();
        MockResponse::ok_xml(list_bucket_xml_stable(&contents, &[], false, None))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "diff",
        &["s3://left", "s3://right", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(
        result["diff"],
        json!({"left_only": 0, "right_only": 0, "changed": 0, "equal": 3, "verified_equal": 0, "unverified": 0})
    );
    assert_eq!(result["stats"]["objects"], 3, "distinct keys compared");
    assert_eq!(result["output"]["rows"], 0);
    assert!(dataset_keys(&out).is_empty());
}

#[test]
fn local_mock_diff_changed_rows_carry_both_sides_across_endpoints() {
    // The right side lives on another endpoint (--target-endpoint-url).
    // "same" is identical, "size" and "etag" differ, so both are changed
    // rows with each side's columns filled. The sides use different
    // prefixes: keys are compared, and written, relative to each side's.
    let left = MockS3Server::start(|request, _| {
        assert!(request.path.starts_with("/src"), "{}", request.path);
        let body = r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>src</Name><Prefix>p/</Prefix><KeyCount>3</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated><Contents><Key>p/etag</Key><LastModified>2026-05-17T00:00:00.123Z</LastModified><ETag>&quot;aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa&quot;</ETag><Size>5</Size></Contents><Contents><Key>p/same</Key><LastModified>2026-05-17T00:00:00.000Z</LastModified><ETag>&quot;cccccccccccccccccccccccccccccccc&quot;</ETag><Size>7</Size></Contents><Contents><Key>p/size</Key><LastModified>2026-05-17T00:00:00.000Z</LastModified><ETag>&quot;dddddddddddddddddddddddddddddddd&quot;</ETag><Size>1</Size></Contents></ListBucketResult>"#;
        MockResponse::ok_xml(body.to_string())
    });
    let right = MockS3Server::start(|request, _| {
        assert!(request.path.starts_with("/dst"), "{}", request.path);
        let body = r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>dst</Name><Prefix>q/</Prefix><KeyCount>3</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated><Contents><Key>q/etag</Key><LastModified>2026-05-17T00:00:00.123Z</LastModified><ETag>&quot;bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb&quot;</ETag><Size>5</Size></Contents><Contents><Key>q/same</Key><LastModified>2026-05-17T00:00:00.000Z</LastModified><ETag>&quot;cccccccccccccccccccccccccccccccc&quot;</ETag><Size>7</Size></Contents><Contents><Key>q/size</Key><LastModified>2026-05-17T00:00:00.000Z</LastModified><ETag>&quot;dddddddddddddddddddddddddddddddd&quot;</ETag><Size>2</Size></Contents></ListBucketResult>"#;
        MockResponse::ok_xml(body.to_string())
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &left,
        "diff",
        &[
            "s3://src/p/",
            "s3://dst/q/",
            "--target-endpoint-url",
            &right.endpoint(),
            "--no-auto-hints",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(
        result["diff"],
        json!({"left_only": 0, "right_only": 0, "changed": 2, "equal": 1, "verified_equal": 0, "unverified": 0})
    );
    assert_eq!(result["source"]["endpoint_url"], left.endpoint());
    assert_eq!(result["target"]["endpoint_url"], right.endpoint());
    assert_eq!(result["target"]["bucket"], "dst");
    assert_eq!(dataset_keys(&out), vec!["etag", "size"]);
    assert_eq!(
        dataset_strings(&out, "status"),
        vec![Some("changed".to_string()), Some("changed".to_string())]
    );
    assert_eq!(dataset_u64(&out, "left_size"), vec![Some(5), Some(1)]);
    assert_eq!(dataset_u64(&out, "right_size"), vec![Some(5), Some(2)]);
    assert_eq!(
        dataset_etags(&out, "left_")[0].as_deref(),
        Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
    );
    assert_eq!(
        dataset_etags(&out, "right_")[0].as_deref(),
        Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
    );
}

#[test]
fn local_mock_diff_with_failing_side_writes_no_output() {
    // A side that fails closes its channels mid-listing, which the merge
    // could mistake for that side having ended — every remaining key of
    // the other side would be classified one-sided. No dataset may be left.
    let server = MockS3Server::start(move |request, _sequence| {
        if is_delimiter_probe(&request) {
            return MockResponse::ok_xml(list_bucket_xml_stable(&[], &[], false, None));
        }
        if !request.path.starts_with("/left") {
            return MockResponse::error(403, "AccessDenied", "injected fatal on the right side");
        }
        let start_after = query(&request, "start-after").unwrap_or("").to_string();
        let page: Vec<&str> = ["a.txt", "b.txt", "c.txt"]
            .into_iter()
            .filter(|k| *k > start_after.as_str())
            .collect();
        MockResponse::ok_xml(list_bucket_xml_stable(&page, &[], false, None))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "diff",
        &["s3://left", "s3://right", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    // A side's AccessDenied is the run's error (it used to be reported as an
    // output failure, exit 5).
    let result = failed_result(code, &stdout, &stderr, 3, "auth.access_denied");
    assert!(
        result["error"]["message"]
            .as_str()
            .unwrap()
            .contains("AccessDenied"),
        "{}",
        result
    );
    assert!(
        !out.exists(),
        "a partial diff must not be left behind: {:?}",
        std::fs::read_dir(&out).ok().map(|d| d.count())
    );
}

/// Two prefixes that differ throughout: the left holds `a/k00000`..; the
/// right `b/` lacks every 7th key and adds a key after every 11th.
/// While `refuse_right` is set, the right side answers AccessDenied.
fn diffing_sides_server(delay: Duration, refuse_right: Arc<AtomicBool>) -> MockS3Server {
    let left: Vec<String> = (0..6000).map(|i| format!("a/k{:05}", i)).collect();
    let mut right: Vec<String> = Vec::new();
    for i in 0..6000 {
        if i % 7 != 0 {
            right.push(format!("b/k{:05}", i));
        }
        if i % 11 == 0 {
            right.push(format!("b/k{:05}-r", i));
        }
    }
    MockS3Server::start(move |request, _sequence| {
        thread::sleep(delay);
        if is_delimiter_probe(&request) {
            return MockResponse::ok_xml(list_bucket_xml_stable(&[], &[], false, None));
        }
        let served = if request.path.starts_with("/left") {
            &left
        } else if refuse_right.load(Ordering::SeqCst) {
            return MockResponse::error(403, "AccessDenied", "injected: permission revoked");
        } else {
            &right
        };
        let prefix = query(&request, "prefix").unwrap_or("").to_string();
        let after = query(&request, "continuation-token")
            .or_else(|| query(&request, "start-after"))
            .unwrap_or("")
            .to_string();
        let max_keys: usize = query(&request, "max-keys")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1000);
        let page: Vec<&str> = served
            .iter()
            .filter(|k| k.starts_with(prefix.as_str()) && k.as_str() > after.as_str())
            .take(max_keys + 1)
            .map(String::as_str)
            .collect();
        let truncated = page.len() > max_keys;
        let page = &page[..page.len().min(max_keys)];
        let token = truncated.then(|| page.last().unwrap().to_string());
        // Attributes by key: a resume pages from another key.
        MockResponse::ok_xml(
            PageXml {
                prefix: &prefix,
                max_keys: max_keys as i32,
                objects: page.iter().map(|k| ObjectXml::stable(k)).collect(),
                common_prefixes: &[],
                truncated,
                next_token: token.as_deref(),
                key_count: true,
                url_encoded: false,
            }
            .render(),
        )
    })
}

#[cfg(unix)]
#[test]
fn local_mock_interrupted_then_resumed_diff_writes_every_differing_key_once() {
    let server = diffing_sides_server(Duration::from_millis(40), Arc::default());
    let dir = tempfile::tempdir().unwrap();
    let diff_args = |out: &Path| {
        cli(
            &server,
            "diff",
            &[
                "s3://left/a/",
                "s3://right/b/",
                "--max-keys",
                "50",
                "-c",
                "4",
                "-o",
                out.to_str().unwrap(),
            ],
        )
    };
    // The whole diff, in one run.
    let whole = dir.path().join("whole");
    let (code, stdout, stderr) = run_cli(&diff_args(&whole), dir.path());
    let full = ok_result(code, &stdout, &stderr);
    let expected = dataset_keys(&whole);
    assert!(expected.len() > 1000, "{}", full);

    // Interrupted part-way, then resumed into the same directory.
    let out = dir.path().join("out");
    let args = diff_args(&out);
    // Interrupted once more than half of the left side's pages were
    // served (pages, not probes: they follow a continuation token).
    let left_pages = || {
        server
            .requests()
            .iter()
            .filter(|r| r.path.starts_with("/left") && r.query.contains_key("continuation-token"))
            .count()
    };
    let before = left_pages();
    let child = mock_command(dir.path(), &[])
        .args(&args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let waited = std::time::Instant::now();
    while left_pages() < before + 70 && waited.elapsed() < Duration::from_secs(20) {
        thread::sleep(Duration::from_millis(5));
    }
    kill(&child, "-TERM");
    let (code, stdout, stderr) = common::exit_and_output(child.wait_with_output().unwrap());
    let result = failed_result(code, &stdout, &stderr, 130, "interrupted");
    assert_eq!(
        result["resume"]["checkpoint"],
        checkpoint_path(&out).display().to_string(),
        "{}",
        result
    );
    let starts = checkpoint_remaining_starts(&out).unwrap();
    assert_eq!(starts.len(), 1, "a diff resumes after one key");
    assert!(
        starts[0].is_empty() || starts[0].starts_with("a/"),
        "{:?}",
        starts
    );
    assert!(temp_parts(&out).is_empty());
    let first_rows = result["output"]["rows"].as_u64().unwrap() as usize;
    assert!(
        first_rows < expected.len(),
        "interrupted mid-diff: {}",
        result
    );
    let checkpoint = checkpoint_header(&out);
    assert_eq!(checkpoint["identity"]["target"]["bucket"], "right");
    assert_eq!(checkpoint["identity"]["target"]["prefix"], "b/");
    assert_eq!(checkpoint["identity"]["compare"], "etag");

    // Another target is not this checkpoint's run.
    let mut other = cli(
        &server,
        "diff",
        &[
            "s3://left/a/",
            "s3://right/c/",
            "-o",
            out.to_str().unwrap(),
            "--resume",
        ],
    );
    other.extend(["--max-keys".to_string(), "50".to_string()]);
    let (code, stdout, stderr) = run_cli(&other, dir.path());
    failed_result(code, &stdout, &stderr, 2, "usage.checkpoint_mismatch");

    let mut resume = args.clone();
    resume.push("--resume".to_string());
    let (code, stdout, stderr) = run_cli(&resume, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["resume"]["resumed"], true);
    assert!(!checkpoint_path(&out).exists());
    assert_eq!(
        result["output"]["rows"].as_u64().unwrap() as usize,
        expected.len(),
        "{}",
        result
    );
    // Parts in index order hold every differing key once, in key order.
    assert_eq!(dataset_keys(&out), expected);

    // A retried --resume of the finished diff reports it again.
    let (code, stdout, stderr) = run_cli(&resume, dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(dataset_keys(&out), expected);
}

#[test]
fn local_mock_diff_whose_side_fails_part_way_keeps_its_progress_for_resume() {
    // A permission revoked part-way: the run fails with its own error, and
    // keeps what it compared, as a list run does.
    let refuse = Arc::new(AtomicBool::new(false));
    let server = diffing_sides_server(Duration::from_millis(20), Arc::clone(&refuse));
    let dir = tempfile::tempdir().unwrap();
    let whole = dir.path().join("whole");
    let args = |out: &Path| {
        cli(
            &server,
            "diff",
            &[
                "s3://left/a/",
                "s3://right/b/",
                "--max-keys",
                "50",
                "-c",
                "4",
                "-o",
                out.to_str().unwrap(),
            ],
        )
    };
    let (code, stdout, stderr) = run_cli(&args(&whole), dir.path());
    ok_result(code, &stdout, &stderr);
    let expected = dataset_keys(&whole);

    let out = dir.path().join("out");
    let before = server
        .requests()
        .iter()
        .filter(|r| r.path.starts_with("/right") && r.query.contains_key("continuation-token"))
        .count();
    let flip = {
        let refuse = Arc::clone(&refuse);
        let requests = server.requests.clone();
        thread::spawn(move || {
            let waited = std::time::Instant::now();
            while waited.elapsed() < Duration::from_secs(20) {
                let pages = requests
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|r| {
                        r.path.starts_with("/right") && r.query.contains_key("continuation-token")
                    })
                    .count();
                if pages >= before + 70 {
                    break;
                }
                thread::sleep(Duration::from_millis(2));
            }
            refuse.store(true, Ordering::SeqCst);
        })
    };
    let (code, stdout, stderr) = run_cli(&args(&out), dir.path());
    flip.join().unwrap();
    let result = failed_result(code, &stdout, &stderr, 3, "auth.access_denied");
    assert_eq!(
        result["resume"]["checkpoint"],
        checkpoint_path(&out).display().to_string(),
        "{}",
        result
    );
    assert!(
        result["error"]["hint"]
            .as_str()
            .unwrap()
            .contains("--resume"),
        "{}",
        result
    );
    let first_rows = result["output"]["rows"].as_u64().unwrap() as usize;

    refuse.store(false, Ordering::SeqCst);
    let mut resume = args(&out);
    resume.push("--resume".to_string());
    let (code, stdout, stderr) = run_cli(&resume, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    let _ = first_rows;
    assert_eq!(
        result["output"]["rows"].as_u64().unwrap() as usize,
        expected.len()
    );
    assert_eq!(dataset_keys(&out), expected);
    assert!(!checkpoint_path(&out).exists());
}

#[test]
fn local_mock_diff_side_out_of_order_fails_as_an_inconsistent_listing() {
    let server = MockS3Server::start(move |request, _sequence| {
        let page: &[&str] = if request.path.starts_with("/left") {
            &["a.txt", "b.txt"]
        } else {
            &["b.txt", "a.txt"]
        };
        MockResponse::ok_xml(list_bucket_xml_stable(page, &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left",
            "s3://right",
            "--no-auto-hints",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    failed_result(code, &stdout, &stderr, 3, "endpoint.inconsistent_listing");
    assert!(!out.exists());
}

/// Ctrl-C while diff segments sit in a retry backoff: the exit must not
/// wait out the backoff, and a diff leaves no partial dataset.
#[cfg(unix)]
#[test]
fn local_mock_diff_ctrl_c_during_retry_backoff_exits_promptly() {
    let keys: Vec<String> = (0..50).map(|i| format!("k{:03}", i)).collect();
    let server = MockS3Server::start(move |request, _| {
        if request.query.contains_key("delimiter") || is_single_key_probe(&request) {
            return MockResponse::ok_xml(emulated_list(&keys, &request.query));
        }
        MockResponse::error(500, "InternalError", "flaky")
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "diff", &["s3://left", "s3://right", "-o", "out"]);
    let mut child = mock_command(
        dir.path(),
        &[
            ("S3TL_MAX_ATTEMPTS", "10"),
            ("S3TL_BACKOFF_SECS", "1"),
            ("S3TL_TIMEOUT_SECS", "2"),
        ],
    )
    .args(&args)
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::null())
    .spawn()
    .unwrap();
    // A few failed attempts in: the backoff has grown past several seconds.
    thread::sleep(Duration::from_secs(8));
    let signalled = std::time::Instant::now();
    kill(&child, "-INT");
    let code = wait_with_limit(&mut child, Duration::from_secs(60));
    assert_eq!(code, Some(130));
    assert!(
        signalled.elapsed() < Duration::from_secs(2),
        "exit took {:?} after Ctrl-C",
        signalled.elapsed()
    );
    let mut stdout = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut stdout)
        .unwrap();
    let result = result_of(&stdout);
    assert_eq!(result["status"], "interrupted");
    // Interrupted before it compared anything: no checkpoint, no dataset.
    assert_eq!(result["resume"]["checkpoint"], Value::Null);
    assert!(!dir.path().join("out").exists());
}

// ── Observable parallelism ──────────────────────────────────
//
// With per-request latency and a mock that serves connections concurrently,
// a run that fans out is distinguishable from one that does not — by the
// concurrency the mock actually served.

/// Mock for a flat namespace of `count` keys where every listing request
/// costs `latency`. Bisection probes stay fast so startup is not the thing
/// under measurement.
fn slow_flat_namespace_server(count: usize, page: usize, latency: Duration) -> MockS3Server {
    let keys: Vec<String> = (0..count).map(|i| format!("obj-{:06}", i)).collect();
    MockS3Server::start(move |request, _sequence| {
        let start_after = query(&request, "start-after").unwrap_or("").to_string();
        let max_keys: usize = query(&request, "max-keys")
            .and_then(|value| value.parse().ok())
            .unwrap_or(1000);
        if is_delimiter_probe(&request) {
            // Flat, and more pages to come, so the run pre-partitions.
            return MockResponse::ok_xml(list_bucket_xml_stable(&[], &[], true, Some("t")));
        }
        if max_keys == 1 {
            let first: Vec<&str> = keys
                .iter()
                .find(|key| key.as_str() > start_after.as_str())
                .map(|key| vec![key.as_str()])
                .unwrap_or_default();
            return MockResponse::ok_xml(list_bucket_xml_stable(&first, &[], false, None));
        }
        thread::sleep(latency);
        let start_idx = match query(&request, "continuation-token") {
            Some(token) => token
                .strip_prefix("off-")
                .and_then(|n| n.parse::<usize>().ok())
                .unwrap_or(0),
            None => keys.partition_point(|key| key.as_str() <= start_after.as_str()),
        };
        let page_keys: Vec<&str> = keys[start_idx..]
            .iter()
            .take(max_keys.min(page))
            .map(String::as_str)
            .collect();
        let next = start_idx + page_keys.len();
        let truncated = next < keys.len();
        let token = format!("off-{}", next);
        MockResponse::ok_xml(list_bucket_xml_stable(
            &page_keys,
            &[],
            truncated,
            truncated.then_some(token.as_str()),
        ))
    })
}

#[test]
fn local_mock_list_serves_segments_concurrently() {
    const KEYS: usize = 2000;
    const PAGE: usize = 50;

    // Same bucket and latency twice: once partitioned with 8 workers, once
    // with one worker as a single chain.
    fn run(extra: &[&str]) -> (usize, usize) {
        let server = slow_flat_namespace_server(KEYS, PAGE, Duration::from_millis(20));
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        let mut args = cli(
            &server,
            "list",
            &[
                "s3://mock-bucket",
                "--max-keys",
                &PAGE.to_string(),
                "-o",
                out.to_str().unwrap(),
            ],
        );
        args.extend(strings(extra));
        let (code, stdout, stderr) = run_cli(&args, dir.path());
        ok_result(code, &stdout, &stderr);
        assert_eq!(dataset_keys(&out).len(), KEYS);
        (server.max_in_flight(), server.requests().len())
    }

    let (serial_peak, serial_requests) = run(&["-c", "1", "--no-auto-hints"]);
    let (parallel_peak, parallel_requests) = run(&["-c", "8"]);
    assert!(serial_requests > 0 && parallel_requests > 0);
    assert_eq!(
        serial_peak, 1,
        "a single-segment run has nothing to overlap"
    );
    assert!(
        parallel_peak >= 2,
        "partitioned listing must overlap requests, peak in-flight was {}",
        parallel_peak
    );
}

#[test]
fn local_mock_diff_serves_both_sides_concurrently() {
    let server = slow_flat_namespace_server(600, 50, Duration::from_millis(20));
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "diff",
        &["s3://left", "s3://right", "-c", "8", "--max-keys", "50"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["equal"], 600, "{}", result);
    assert_eq!(result["output"]["format"], "none");
    assert!(
        server.max_in_flight() >= 2,
        "diff sides and their segments must overlap, peak in-flight was {}",
        server.max_in_flight()
    );
}

// The monitor used to sleep a whole heartbeat between checks, so a run held
// the process open for up to that long after the listing had finished.
#[test]
fn local_mock_small_run_exits_without_waiting_for_a_heartbeat() {
    let keys = ["a.txt", "b.txt", "c.txt"];
    let server = MockS3Server::start(move |request, _sequence| {
        let start_after = query(&request, "start-after").unwrap_or("").to_string();
        let page: Vec<&str> = keys
            .iter()
            .copied()
            .filter(|key| *key > start_after.as_str())
            .collect();
        MockResponse::ok_xml(list_bucket_xml("", 1000, &page, &[], false, None))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-o", out.to_str().unwrap()],
    );
    let started = std::time::Instant::now();
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let elapsed = started.elapsed();
    ok_result(code, &stdout, &stderr);
    assert_eq!(dataset_keys(&out).len(), keys.len());
    // Generous: the run itself is milliseconds, and the heartbeat interval it
    // must not wait for is 5s.
    assert!(
        elapsed < Duration::from_secs(4),
        "a three-key listing took {:?} — the process is waiting on a timer, not on work",
        elapsed
    );
}

// ── Proxy routing ───────────────────────────────────────────

#[test]
fn local_mock_list_routes_through_http_proxy_from_environment() {
    // The mock plays the forward proxy: the endpoint host does not resolve,
    // so the listing can only succeed through HTTP_PROXY, and a proxied plain
    // HTTP request names its target in absolute form.
    let server = MockS3Server::start(|_request, _sequence| {
        MockResponse::ok_xml(list_bucket_xml(
            "",
            1000,
            &["a/1.txt", "b/2.txt"],
            &[],
            false,
            None,
        ))
    });
    let dir = tempfile::tempdir().unwrap();
    let endpoint = "http://s3-proxy-only.invalid:9000";
    let args = strings(&[
        "--endpoint-url",
        endpoint,
        "--path-style",
        "list",
        "s3://mock-bucket",
        "--no-auto-hints",
        "-o",
        "-",
    ]);

    let proxy = server.endpoint();
    let (code, stdout, stderr) =
        run_cli_with_env(&args, dir.path(), &[("HTTP_PROXY", proxy.as_str())]);
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    assert_eq!(ndjson_keys(&stdout), vec!["a/1.txt", "b/2.txt"]);
    let requests = server.requests();
    assert!(!requests.is_empty());
    for request in &requests {
        assert!(
            request
                .path
                .starts_with("http://s3-proxy-only.invalid:9000/mock-bucket"),
            "request should reach the proxy in absolute form: {}",
            request.path
        );
    }

    // NO_PROXY exempts the host: the run connects directly, cannot resolve
    // the endpoint, and the proxy sees nothing new.
    let before = server.requests().len();
    let (code, _stdout, stderr) = run_cli_with_env(
        &args,
        dir.path(),
        &[("HTTP_PROXY", proxy.as_str()), ("NO_PROXY", ".invalid")],
    );
    // A host that does not resolve before anything answered is a wrong
    // endpoint, reported at once (since 1.6; it used to retry as net.error).
    assert_eq!(code, 3, "stderr: {}", stderr);
    let failed = stderr_result(&stderr);
    assert_eq!(failed["error"]["code"], "endpoint.unreachable");
    assert_eq!(failed["error"]["retryable"], false);
    assert_eq!(server.requests().len(), before);
}

// ── list --versions (ListObjectVersions) ────────────────────

/// One version or delete marker: `(key, version_id, epoch_secs, latest,
/// delete_marker)`.
type MockVersion = (&'static str, &'static str, u64, bool, bool);

/// Versions of a small bucket in ListObjectVersions order (key ascending,
/// newest first). `b` is deleted (its latest version is a delete marker);
/// `c d` needs URL encoding.
const MOCK_VERSIONS: &[MockVersion] = &[
    ("a", "a-3", 3_000, true, false),
    ("a", "a-2", 2_000, false, false),
    ("a", "a-1", 1_000, false, false),
    ("b", "b-dm", 5_000, true, true),
    ("b", "b-1", 4_000, false, false),
    ("c d", "cd-1", 6_000, true, false),
    ("e", "null", 7_000, true, false),
];

/// A ListObjectVersions response over `MOCK_VERSIONS` honouring
/// `prefix`, `key-marker`, `version-id-marker` and `max-keys`; any other
/// GET is answered as ListObjectsV2 over the current (non-deleted) keys, so
/// startup discovery probes work.
fn emulated_versions(q: &BTreeMap<String, String>) -> String {
    let prefix = q.get("prefix").map(String::as_str).unwrap_or("");
    let max_keys: usize = q
        .get("max-keys")
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000);
    let key_marker = q.get("key-marker").map(String::as_str).unwrap_or("");
    let version_marker = q.get("version-id-marker").map(String::as_str);
    let mut entries: Vec<&MockVersion> = MOCK_VERSIONS
        .iter()
        .filter(|v| v.0.starts_with(prefix))
        .collect();
    let start = match version_marker {
        Some(marker) => entries
            .iter()
            .position(|v| v.0 == key_marker && v.1 == marker)
            .map_or(entries.len(), |i| i + 1),
        None => entries
            .iter()
            .position(|v| v.0 > key_marker)
            .unwrap_or(entries.len()),
    };
    entries.drain(..start);
    let truncated = entries.len() > max_keys;
    entries.truncate(max_keys);
    let mut body = String::new();
    for (key, id, secs, latest, dm) in &entries {
        let modified = format!(
            "2026-01-01T{:02}:{:02}:00.000Z",
            secs / 3600,
            secs / 60 % 60
        );
        if *dm {
            body.push_str(&format!(
                "<DeleteMarker><Key>{}</Key><VersionId>{}</VersionId><IsLatest>{}</IsLatest>\
                 <LastModified>{}</LastModified></DeleteMarker>",
                form_encode(key),
                id,
                latest,
                modified
            ));
        } else {
            body.push_str(&format!(
                "<Version><Key>{}</Key><VersionId>{}</VersionId><IsLatest>{}</IsLatest>\
                 <LastModified>{}</LastModified><ETag>\"{:032x}\"</ETag><Size>{}</Size>\
                 <StorageClass>STANDARD</StorageClass></Version>",
                form_encode(key),
                id,
                latest,
                modified,
                secs,
                secs / 1000
            ));
        }
    }
    let next = match (truncated, entries.last()) {
        (true, Some(last)) => format!(
            "<NextKeyMarker>{}</NextKeyMarker><NextVersionIdMarker>{}</NextVersionIdMarker>",
            form_encode(last.0),
            last.1
        ),
        _ => String::new(),
    };
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListVersionsResult>\
         <Name>mock-bucket</Name><Prefix>{}</Prefix><MaxKeys>{}</MaxKeys>\
         <EncodingType>url</EncodingType><IsTruncated>{}</IsTruncated>{}{}</ListVersionsResult>",
        form_encode(prefix),
        max_keys,
        truncated,
        next,
        body
    )
}

fn versions_server() -> MockS3Server {
    MockS3Server::start(|request, _sequence| {
        if request.query.contains_key("versions") {
            assert_eq!(query(&request, "encoding-type"), Some("url"));
            return MockResponse::ok_xml(emulated_versions(&request.query));
        }
        let mut current: Vec<String> = Vec::new();
        for (key, _, _, latest, dm) in MOCK_VERSIONS {
            if *latest && !*dm {
                current.push(key.to_string());
            }
        }
        MockResponse::ok_xml(emulated_list(&current, &request.query))
    })
}

/// `(key, version_id, is_latest, is_delete_marker)` of every expected row.
fn expected_versions() -> Vec<(String, String, bool, bool)> {
    MOCK_VERSIONS
        .iter()
        .map(|(k, id, _, latest, dm)| (k.to_string(), id.to_string(), *latest, *dm))
        .collect()
}

#[test]
fn local_mock_versions_lists_every_version_across_pages() {
    let server = versions_server();
    let dir = tempfile::tempdir().unwrap();
    // Two entries a page: `a`'s three versions span pages, and the delete
    // marker of `b` shares a page with a version of `a`.
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--versions",
            "--no-auto-hints",
            "--max-keys",
            "2",
            "-o",
            "-",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "{}", stderr);
    let rows = ndjson_rows(&stdout);
    let got: Vec<_> = rows
        .iter()
        .map(|r| {
            (
                r["key"].as_str().unwrap().to_string(),
                r["version_id"].as_str().unwrap().to_string(),
                r["is_latest"].as_bool().unwrap(),
                r["is_delete_marker"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(got, expected_versions());
    // A delete marker has no size, ETag or storage class.
    assert_eq!(rows[3]["size"], 0);
    assert_eq!(rows[3]["etag"], Value::Null);
    assert_eq!(rows[4]["etag"], format!("{:032x}", 4_000));
    let result = stderr_result(&stderr);
    assert_eq!(result["stats"]["objects"], 7);

    let requests = server.requests();
    assert!(requests.iter().all(|r| r.query.contains_key("versions")));
    assert!(requests.iter().all(|r| !r.query.contains_key("list-type")));
    // Each page continues from the markers of the one before.
    assert_eq!(query(&requests[1], "key-marker"), Some("a"));
    assert_eq!(query(&requests[1], "version-id-marker"), Some("a-2"));
}

#[test]
fn local_mock_versions_partitioned_dataset_has_the_versions_schema() {
    let server = versions_server();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--versions",
            "--max-keys",
            "1",
            "-c",
            "4",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["output"]["rows"], 7);
    assert_eq!(
        schema_tag(&part_files(&out)[0]).as_deref(),
        Some("s3tl.list-versions/3")
    );
    let keys = dataset_keys(&out);
    let ids: Vec<String> = dataset_strings(&out, "version_id")
        .into_iter()
        .map(Option::unwrap)
        .collect();
    let mut got: Vec<(String, String)> = keys.into_iter().zip(ids).collect();
    got.sort();
    let mut want: Vec<(String, String)> = expected_versions()
        .into_iter()
        .map(|(k, id, _, _)| (k, id))
        .collect();
    want.sort();
    assert_eq!(got, want);
    let batches = dataset_batches(&out);
    let deleted: usize = batches
        .iter()
        .map(|b| {
            let col = b
                .column_by_name("is_delete_marker")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::BooleanArray>()
                .unwrap()
                .clone();
            (0..col.len()).filter(|i| col.value(*i)).count()
        })
        .sum();
    assert_eq!(deleted, 1);
}

#[test]
fn versions_and_delimiter_are_exclusive() {
    let server = versions_server();
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "--versions", "--delimiter", "/"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    failed_result(code, &stdout, &stderr, 2, "usage.invalid_argument");
    assert!(server.requests().is_empty());
}

// ── -o s3:// (multipart uploads) ────────────────────────────

/// An in-memory bucket for S3 output: objects, open multipart uploads, and
/// the source listing (`src/` keys) served from `keys`.
#[derive(Default)]
struct MockStore {
    objects: BTreeMap<String, Vec<u8>>,
    uploads: BTreeMap<String, (String, BTreeMap<u32, Vec<u8>>)>,
    next_upload: usize,
    aborted: usize,
    /// How `PUT _manifest.json` behaves: 0 stores it, 1 fails without
    /// storing it, 2 stores it and still fails (a lost response).
    result_put: u8,
    /// Number of initial `UploadPart` requests to reject with 503 SlowDown.
    fail_upload_parts: usize,
}

fn store_server(
    store: Arc<Mutex<MockStore>>,
    keys: Vec<String>,
    fail_complete: bool,
) -> MockS3Server {
    MockS3Server::start(move |request, _sequence| {
        let key = request
            .path
            .trim_start_matches('/')
            .split_once('/')
            .map(|(_, k)| percent_decode(k))
            .unwrap_or_default();
        let mut store = store.lock().unwrap();
        match request.method.as_str() {
            "GET" => {
                if !key.is_empty() && !request.query.contains_key("list-type") {
                    return match store.objects.get(&key) {
                        Some(body) => MockResponse::ok_bytes(body.clone()),
                        None => MockResponse::error(404, "NoSuchKey", "no such key"),
                    };
                }
                let prefix = query(&request, "prefix").unwrap_or("");
                if prefix.starts_with("src/") {
                    return MockResponse::ok_xml(emulated_list(&keys, &request.query));
                }
                let existing: Vec<String> = store
                    .objects
                    .keys()
                    .filter(|k| k.starts_with(prefix))
                    .cloned()
                    .collect();
                MockResponse::ok_xml(emulated_list(&existing, &request.query))
            }
            "POST" if request.query.contains_key("uploads") => {
                store.next_upload += 1;
                let id = format!("upload-{}", store.next_upload);
                store
                    .uploads
                    .insert(id.clone(), (key.clone(), BTreeMap::new()));
                MockResponse::ok_xml(format!(
                    "<InitiateMultipartUploadResult><Bucket>out-bucket</Bucket><Key>{}</Key>\
                     <UploadId>{}</UploadId></InitiateMultipartUploadResult>",
                    xml_escape(&key),
                    id
                ))
            }
            "PUT" if request.query.contains_key("partNumber") => {
                if store.fail_upload_parts > 0 {
                    store.fail_upload_parts -= 1;
                    return MockResponse::error(503, "SlowDown", "please reduce your request rate");
                }
                let id = query(&request, "uploadId").unwrap().to_string();
                let number: u32 = query(&request, "partNumber").unwrap().parse().unwrap();
                let upload = store.uploads.get_mut(&id).expect("known upload");
                upload.1.insert(number, request.body.clone());
                MockResponse::empty_ok().with_header("ETag", &format!("\"part-{}\"", number))
            }
            "POST" if request.query.contains_key("uploadId") => {
                if fail_complete {
                    return MockResponse::error(500, "InternalError", "complete failed");
                }
                let id = query(&request, "uploadId").unwrap().to_string();
                let (key, parts) = store.uploads.remove(&id).expect("known upload");
                let body: Vec<u8> = parts.into_values().flatten().collect();
                store.objects.insert(key.clone(), body);
                MockResponse::ok_xml(format!(
                    "<CompleteMultipartUploadResult><Key>{}</Key><ETag>\"x\"</ETag>\
                     </CompleteMultipartUploadResult>",
                    xml_escape(&key)
                ))
            }
            "DELETE" if request.query.contains_key("uploadId") => {
                let id = query(&request, "uploadId").unwrap().to_string();
                store.uploads.remove(&id);
                store.aborted += 1;
                MockResponse::empty_ok()
            }
            "DELETE" => {
                store.objects.remove(&key);
                MockResponse::empty_ok()
            }
            "HEAD" => match store.objects.contains_key(&key) {
                true => MockResponse::empty_ok(),
                false => MockResponse::error(404, "NotFound", "no such key"),
            },
            "PUT" => {
                let marker = key.ends_with("_manifest.json");
                if request.headers.get("if-none-match").map(String::as_str) == Some("*")
                    && store.objects.contains_key(&key)
                {
                    return MockResponse::error(
                        412,
                        "PreconditionFailed",
                        "At least one of the pre-conditions you specified did not hold",
                    );
                }
                if marker && store.result_put == 1 {
                    return MockResponse::error(500, "InternalError", "put failed");
                }
                store.objects.insert(key, request.body.clone());
                if marker && store.result_put == 2 {
                    return MockResponse::error(500, "InternalError", "response lost");
                }
                MockResponse::empty_ok()
            }
            other => panic!("unexpected {} {}", other, request.path),
        }
    })
}

fn parquet_keys(bytes: &[u8]) -> Vec<String> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
        .unwrap()
        .build()
        .unwrap();
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let col = batch
            .column_by_name("key")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone();
        out.extend((0..col.len()).map(|i| col.value(i).to_string()));
    }
    out
}

fn source_keys() -> Vec<String> {
    (0..50).map(|i| format!("src/k{:03}", i)).collect()
}

#[test]
fn local_mock_s3_output_commits_parts_and_result_last() {
    let store = Arc::new(Mutex::new(MockStore::default()));
    let server = store_server(Arc::clone(&store), source_keys(), false);
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "-o",
            "s3://mock-bucket/out/run1",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["output"]["format"], "parquet");
    assert_eq!(result["output"]["path"], "s3://mock-bucket/out/run1/");
    assert_eq!(result["output"]["rows"], 50);
    let files = result["output"]["files"].as_array().unwrap();
    assert!(!files.is_empty());
    assert!(files.iter().all(|f| {
        f["path"]
            .as_str()
            .unwrap()
            .starts_with("s3://mock-bucket/out/run1/part-")
    }));

    let store = store.lock().unwrap();
    assert!(
        store.uploads.is_empty(),
        "every upload completed or aborted"
    );
    let mut keys = Vec::new();
    for (name, body) in &store.objects {
        if name.ends_with(".parquet") {
            assert!(name.starts_with("out/run1/part-"), "{}", name);
            keys.extend(parquet_keys(body));
        }
    }
    keys.sort();
    assert_eq!(keys, source_keys());
    let stored: Value = serde_json::from_slice(&store.objects["out/run1/_manifest.json"]).unwrap();
    assert_eq!(stored["ok"], true);
    assert_eq!(stored["output"]["rows"], 50);
    // Small part uses the 1-RTT PutObject fast path (zero multipart
    // round-trips) and `_manifest.json` is still written last.
    let requests = server.requests();
    assert!(
        !requests
            .iter()
            .any(|r| r.method == "POST" && r.query.contains_key("uploads")),
        "small parts should use single PutObject instead of multipart upload"
    );
    let last_result_put = requests
        .iter()
        .rposition(|r| r.method == "PUT" && r.path.ends_with("_manifest.json"))
        .unwrap();
    let last_part_put = requests
        .iter()
        .rposition(|r| r.method == "PUT" && r.path.ends_with(".parquet"))
        .unwrap();
    assert!(last_part_put < last_result_put);
}

#[test]
fn local_mock_s3_output_refuses_a_non_empty_prefix() {
    let store = Arc::new(Mutex::new(MockStore::default()));
    store
        .lock()
        .unwrap()
        .objects
        .insert("out/old.txt".into(), b"x".to_vec());
    let server = store_server(Arc::clone(&store), source_keys(), false);
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket/src/", "-o", "s3://mock-bucket/out/"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    failed_result(code, &stdout, &stderr, 2, "usage.output_not_empty");
    assert!(server.requests().iter().all(|r| r.method == "GET"));
}

#[test]
fn local_mock_s3_output_bucket_errors_read_like_a_listing() {
    // A missing output bucket on a custom endpoint is `config.no_such_bucket`
    // (exit 3) as on AWS, and refused credentials `auth.access_denied`; 1.12
    // reported both as `output.write_failed` (exit 5).
    for (status, code, expected) in [
        (404, "NoSuchBucket", "config.no_such_bucket"),
        (403, "AccessDenied", "auth.access_denied"),
    ] {
        let server = MockS3Server::start(move |request, _| {
            if request.path.starts_with("/out-bucket") {
                MockResponse::error(status, code, "output bucket")
            } else {
                MockResponse::ok_xml(list_bucket_xml("", 1000, &["a.txt"], &[], false, None))
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let args = cli(
            &server,
            "list",
            &["s3://mock-bucket/", "-o", "s3://out-bucket/inv/"],
        );
        let (exit, stdout, stderr) = run_cli(&args, dir.path());
        let result = failed_result(exit, &stdout, &stderr, 3, expected);
        assert!(
            result["error"]["message"]
                .as_str()
                .unwrap()
                .contains("output"),
            "{}",
            result
        );
    }
}

#[test]
fn local_mock_s3_output_failed_commit_leaves_nothing() {
    let store = Arc::new(Mutex::new(MockStore::default()));
    let keys: Vec<String> = (0..2_000).map(|i| format!("src/k{:05}", i)).collect();
    let server = store_server(Arc::clone(&store), keys, true);
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "-o",
            "s3://mock-bucket/out/",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) =
        run_cli_with_env(&args, dir.path(), &[("S3TL_UPLOAD_PART_BYTES", "1024")]);
    failed_result(code, &stdout, &stderr, 5, "output.write_failed");
    let store = store.lock().unwrap();
    assert!(store.objects.is_empty(), "{:?}", store.objects.keys());
    assert!(store.uploads.is_empty());
    assert!(store.aborted >= 1);
}

#[test]
fn local_mock_s3_output_idempotent_resume_and_3way_concurrent_race() {
    let store = Arc::new(Mutex::new(MockStore::default()));
    let keys: Vec<String> = (0..60).map(|i| format!("src/key-{:04}", i)).collect();
    let server = store_server(Arc::clone(&store), keys.clone(), false);
    let dir = tempfile::tempdir().unwrap();
    let base_args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "-o",
            "s3://mock-bucket/out/run1/",
            "--no-auto-hints",
            "--resume",
        ],
    );

    // 1. Idempotent --resume on an empty S3 prefix starts fresh and completes.
    let (code, stdout, stderr) = run_cli(&base_args, dir.path());
    let r1 = ok_result(code, &stdout, &stderr);
    assert_eq!(r1["resume_state"], "fresh");
    assert_eq!(r1["stats"]["objects"], 60);
    assert_eq!(r1["output"]["rows"], 60);
    assert!(
        r1["output"]["glob"]
            .as_str()
            .unwrap()
            .ends_with("part-*.parquet")
    );
    let reqs_after_first = server
        .requests()
        .iter()
        .filter(|r| query(r, "prefix").unwrap_or("").starts_with("src/"))
        .count();
    assert!(reqs_after_first >= 1);

    // 2. Repeating the exact same --resume on completed S3 prefix returns
    //    `already_completed` with ZERO source-bucket requests!
    let (code2, stdout2, stderr2) = run_cli(&base_args, dir.path());
    let r2 = ok_result(code2, &stdout2, &stderr2);
    assert_eq!(r2["resume_state"], "already_completed");
    assert_eq!(r2["stats"]["objects"], 60);
    let reqs_after_replay = server
        .requests()
        .iter()
        .filter(|r| query(r, "prefix").unwrap_or("").starts_with("src/"))
        .count();
    assert_eq!(
        reqs_after_replay, reqs_after_first,
        "already_completed S3 --resume must issue 0 source requests"
    );

    // 3. Mismatched --resume against the completed S3 prefix fails with usage.checkpoint_mismatch.
    let mismatch_args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "--delimiter",
            "/",
            "-o",
            "s3://mock-bucket/out/run1/",
            "--resume",
        ],
    );
    let (code3, stdout3, stderr3) = run_cli(&mismatch_args, dir.path());
    failed_result(code3, &stdout3, &stderr3, 2, "usage.checkpoint_mismatch");

    // 4. 3-way concurrent `-o s3://` race onto the same empty prefix:
    //    exactly 1 wins (`_manifest.json`), 2 lose on 412/preflight, ZERO part overwrites,
    //    and losers delete ONLY their own `part-<loser_tag>-*` files without touching winner!
    let race_store = Arc::new(Mutex::new(MockStore::default()));
    let race_server = store_server(Arc::clone(&race_store), keys.clone(), false);
    let mut handles = Vec::new();
    for _ in 0..3 {
        let args = cli(
            &race_server,
            "list",
            &[
                "s3://mock-bucket/src/",
                "-o",
                "s3://mock-bucket/race/",
                "--no-auto-hints",
            ],
        );
        let cwd = dir.path().to_path_buf();
        handles.push(thread::spawn(move || run_cli(&args, &cwd)));
    }
    let outcomes: Vec<(i32, String, String)> =
        handles.into_iter().map(|h| h.join().unwrap()).collect();
    let winners: Vec<&(i32, String, String)> =
        outcomes.iter().filter(|(c, _, _)| *c == 0).collect();
    assert_eq!(
        winners.len(),
        1,
        "exactly 1 of 3 concurrent S3 writers must win: {outcomes:?}"
    );
    let win_res = ok_result(winners[0].0, &winners[0].1, &winners[0].2);
    assert_eq!(win_res["stats"]["objects"], 60);
    let st = race_store.lock().unwrap();
    assert!(st.objects.contains_key("race/_manifest.json"));
    let remaining_parts: Vec<&String> = st
        .objects
        .keys()
        .filter(|k| k.starts_with("race/part-") && k.ends_with(".parquet"))
        .collect();
    assert_eq!(
        remaining_parts.len(),
        1,
        "losers must clean up their own run_tag parts and leave only winner's part: {remaining_parts:?}"
    );
    let win_keys = parquet_keys(&st.objects[remaining_parts[0]]);
    assert_eq!(win_keys, keys);
}

#[test]
fn local_mock_s3_output_midrun_resume_fail_closed_403_and_nontty_progress() {
    // 1. Mid-run source 503 on `-o s3://` persists `out/_checkpoint` + part 0,
    //    then `--resume` completes the dataset, removes `_checkpoint`, and writes `_manifest.json`.
    let keys: Vec<String> = (0..120).map(|i| format!("src/k{:04}", i)).collect();
    let store = Arc::new(Mutex::new(MockStore::default()));
    let fail_after_page1 = Arc::new(AtomicBool::new(true));
    let keys_srv = keys.clone();
    let store_srv = Arc::clone(&store);
    let fail_srv = Arc::clone(&fail_after_page1);
    let server = MockS3Server::start(move |request, _seq| {
        let key = request
            .path
            .trim_start_matches('/')
            .split_once('/')
            .map(|(_, k)| percent_decode(k))
            .unwrap_or_default();
        let mut st = store_srv.lock().unwrap();
        match request.method.as_str() {
            "GET" => {
                if !key.is_empty() && !request.query.contains_key("list-type") {
                    return match st.objects.get(&key) {
                        Some(body) => MockResponse::ok_bytes(body.clone()),
                        None => MockResponse::error(404, "NoSuchKey", "no such key"),
                    };
                }
                let prefix = query(&request, "prefix").unwrap_or("");
                if prefix.starts_with("src/") {
                    if fail_srv.load(Ordering::SeqCst)
                        && (query(&request, "continuation-token").is_some()
                            || query(&request, "start-after").is_some())
                    {
                        return MockResponse::error(503, "SlowDown", "transient stop");
                    }
                    return MockResponse::ok_xml(emulated_list(&keys_srv, &request.query));
                }
                let existing: Vec<String> = st
                    .objects
                    .keys()
                    .filter(|k| k.starts_with(prefix))
                    .cloned()
                    .collect();
                MockResponse::ok_xml(emulated_list(&existing, &request.query))
            }
            "HEAD" => match st.objects.contains_key(&key) {
                true => MockResponse::empty_ok(),
                false => MockResponse::error(404, "NotFound", "no such key"),
            },
            "PUT" => {
                if request.headers.get("if-none-match").map(String::as_str) == Some("*")
                    && st.objects.contains_key(&key)
                {
                    return MockResponse::error(412, "PreconditionFailed", "exists");
                }
                st.objects.insert(key, request.body.clone());
                MockResponse::empty_ok()
            }
            "DELETE" => {
                st.objects.remove(&key);
                MockResponse::empty_ok()
            }
            other => panic!("unexpected {other} {}", request.path),
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let trace_path = dir.path().join("trace.jsonl");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "--max-keys",
            "50",
            "--no-auto-hints",
            "-o",
            "s3://mock-bucket/out/",
            "--trace",
            trace_path.to_str().unwrap(),
        ],
    );
    let (c1, out1, err1) = run_cli_with_env(&args, dir.path(), &[("S3TL_MAX_ATTEMPTS", "1")]);
    assert_ne!(c1, 0, "expected mid-run failure: {out1}\n{err1}");
    // Non-TTY stderr must emit 0 ANSI escape bytes.
    assert!(
        !err1.contains('\x1b'),
        "non-TTY stderr must never emit ANSI escapes: {err1:?}"
    );
    let r1 = result_of(&out1);
    assert!(
        r1["resume"]["checkpoint"]
            .as_str()
            .is_some_and(|c| c.ends_with("/_checkpoint")),
        "mid-run S3 failure must persist _checkpoint: {r1}"
    );
    assert!(
        r1["resume_command"]
            .as_str()
            .is_some_and(|c| c.contains("--resume")),
        "mid-run S3 failure must emit resume_command: {r1}"
    );
    assert!(
        store
            .lock()
            .unwrap()
            .objects
            .contains_key("out/_checkpoint")
    );
    assert!(
        !store
            .lock()
            .unwrap()
            .objects
            .contains_key("out/_manifest.json")
    );

    fail_after_page1.store(false, Ordering::SeqCst);
    let mut resume_args = args.clone();
    resume_args.push("--resume".into());
    let (c2, out2, err2) = run_cli(&resume_args, dir.path());
    let r2 = ok_result(c2, &out2, &err2);
    assert!(!err2.contains('\x1b'));
    assert_eq!(r2["resume_state"], "resumed");
    assert_eq!(r2["stats"]["objects"], 120);
    assert_eq!(r2["output"]["rows"], 120);
    let st = store.lock().unwrap();
    assert!(!st.objects.contains_key("out/_checkpoint"));
    assert!(st.objects.contains_key("out/_manifest.json"));
    let mut got_keys = Vec::new();
    for (k, v) in &st.objects {
        if k.starts_with("out/part-") && k.ends_with(".parquet") {
            got_keys.extend(parquet_keys(v));
        }
    }
    got_keys.sort();
    assert_eq!(got_keys, keys);

    // 2. Fail-Closed S3 preflight on write-only bucket (403 on ListObjectsV2):
    //    when HEAD _manifest.json & HEAD _checkpoint both return 404 -> succeeds;
    //    when HEAD _manifest.json returns 200 -> rejects usage.output_not_empty!
    let wo_store = Arc::new(Mutex::new(BTreeMap::<String, Vec<u8>>::new()));
    let wo_srv_store = Arc::clone(&wo_store);
    let wo_server = MockS3Server::start(move |request, _seq| {
        let key = request
            .path
            .trim_start_matches('/')
            .split_once('/')
            .map(|(_, k)| percent_decode(k))
            .unwrap_or_default();
        let prefix = query(&request, "prefix").unwrap_or("");
        let mut st = wo_srv_store.lock().unwrap();
        match request.method.as_str() {
            "GET" if prefix.starts_with("src/") => {
                MockResponse::ok_xml(list_bucket_xml("src/", 1000, &["src/a"], &[], false, None))
            }
            "GET" => MockResponse::error(403, "AccessDenied", "no ListBucket on output"),
            "HEAD" => match st.contains_key(&key) {
                true => MockResponse::empty_ok(),
                false => MockResponse::error(404, "NotFound", "missing"),
            },
            "PUT" => {
                st.insert(key, request.body.clone());
                MockResponse::empty_ok()
            }
            _ => MockResponse::empty_ok(),
        }
    });
    let wo_args = cli(
        &wo_server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "--no-auto-hints",
            "-o",
            "s3://mock-bucket/wo/",
        ],
    );
    let (cw1, ow1, ew1) = run_cli(&wo_args, dir.path());
    ok_result(cw1, &ow1, &ew1);
    let (cw2, ow2, ew2) = run_cli(&wo_args, dir.path());
    failed_result(cw2, &ow2, &ew2, 2, "usage.output_not_empty");
}

#[test]
fn local_mock_s3_output_assembles_multi_part_uploads_in_order() {
    let store = Arc::new(Mutex::new(MockStore::default()));
    let keys: Vec<String> = (0..20_000).map(|i| format!("src/key-{:06}", i)).collect();
    let server = store_server(Arc::clone(&store), keys.clone(), false);
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "-o",
            "s3://mock-bucket/out/",
            "--no-auto-hints",
        ],
    );
    // 1 KiB upload parts: every part file is many upload parts.
    let (code, stdout, stderr) =
        run_cli_with_env(&args, dir.path(), &[("S3TL_UPLOAD_PART_BYTES", "1024")]);
    ok_result(code, &stdout, &stderr);
    let uploads = server
        .requests()
        .iter()
        .filter(|r| r.method == "PUT" && r.query.contains_key("partNumber"))
        .count();
    assert!(uploads > 4, "{} upload parts", uploads);
    let store = store.lock().unwrap();
    let mut got = Vec::new();
    for (name, body) in &store.objects {
        if name.ends_with(".parquet") {
            got.extend(parquet_keys(body));
        }
    }
    got.sort();
    assert_eq!(got, keys);
}

#[test]
fn local_mock_s3_output_failed_result_marker_takes_the_parts_back() {
    let store = Arc::new(Mutex::new(MockStore {
        result_put: 1,
        ..Default::default()
    }));
    let server = store_server(Arc::clone(&store), source_keys(), false);
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "-o",
            "s3://mock-bucket/out/",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = failed_result(code, &stdout, &stderr, 5, "output.write_failed");
    assert_eq!(result["output"]["files"], json!([]));
    let store = store.lock().unwrap();
    assert!(store.objects.is_empty(), "{:?}", store.objects.keys());
}

#[test]
fn local_mock_s3_output_stored_result_marker_with_a_lost_response_commits() {
    let store = Arc::new(Mutex::new(MockStore {
        result_put: 2,
        ..Default::default()
    }));
    let server = store_server(Arc::clone(&store), source_keys(), false);
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "-o",
            "s3://mock-bucket/out/",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    ok_result(code, &stdout, &stderr);
    let store = store.lock().unwrap();
    assert!(store.objects.contains_key("out/_manifest.json"));
    assert!(store.objects.keys().any(|k| k.ends_with(".parquet")));
}

#[test]
fn local_mock_s3_output_retries_transient_upload_part_503() {
    let store = Arc::new(Mutex::new(MockStore {
        fail_upload_parts: 2,
        ..Default::default()
    }));
    let keys: Vec<String> = (0..2_000).map(|i| format!("src/k{:05}", i)).collect();
    let server = store_server(Arc::clone(&store), keys.clone(), false);
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "-o",
            "s3://mock-bucket/out/",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) =
        run_cli_with_env(&args, dir.path(), &[("S3TL_UPLOAD_PART_BYTES", "1024")]);
    ok_result(code, &stdout, &stderr);
    let store = store.lock().unwrap();
    assert_eq!(store.fail_upload_parts, 0, "expected injected 503s to fire");
    assert!(store.objects.contains_key("out/_manifest.json"));
    let part = store
        .objects
        .iter()
        .find(|(k, _)| k.ends_with(".parquet"))
        .expect("committed parquet part");
    assert_eq!(parquet_keys(part.1), keys);
}

// ── Wide namespaces: more top-level prefixes than a page ────

/// An endpoint with 100-entry pages over `keys`: startup discovery has to
/// follow pages, and past its page budget bisect the rest.  Listing pages
/// are paced so the listing (which starts before discovery's cuts arrive)
/// cannot outrun discovery on a slow test runner.
fn small_page_server(keys: Vec<String>) -> MockS3Server {
    MockS3Server::start(move |request, _sequence| {
        if !is_delimiter_probe(&request) && !is_single_key_probe(&request) {
            thread::sleep(Duration::from_millis(20));
        }
        let mut q = request.query.clone();
        let asked: usize = q
            .get("max-keys")
            .and_then(|m| m.parse().ok())
            .unwrap_or(1000);
        q.insert("max-keys".into(), asked.min(100).to_string());
        MockResponse::ok_xml(emulated_list(&keys, &q))
    })
}

fn wide_keys() -> Vec<String> {
    let mut keys: Vec<String> = (0..2500)
        .flat_map(|d| (0..3).map(move |i| format!("d{d:05}/f{i}")))
        .collect();
    keys.sort();
    keys
}

#[test]
fn local_mock_wide_namespace_is_partitioned_past_the_first_page() {
    let keys = wide_keys();
    let server = small_page_server(keys.clone());
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-c", "16", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["stats"]["objects"], keys.len());
    assert_eq!(sorted(dataset_keys(&out)), keys, "every key exactly once");

    let requests = server.requests();
    // The root delimiter probe followed its pages...
    assert!(requests.iter().any(|r| is_delimiter_probe(r)
        && query(r, "prefix").unwrap_or("").is_empty()
        && r.query.contains_key("continuation-token")));
    // ...and the tail past them (8 pages x 100 prefixes) was bisected by
    // single-key probes instead of being left to one segment.
    assert!(
        requests
            .iter()
            .any(|r| is_single_key_probe(r)
                && query(r, "start-after").is_some_and(|s| s > "d00800/"))
    );
    // Listing requests start well past the first 800 prefixes too.
    let starts: Vec<&str> = requests
        .iter()
        .filter(|r| !is_delimiter_probe(r) && !is_single_key_probe(r))
        .filter_map(|r| query(r, "start-after"))
        .filter(|s| *s > "d00900/")
        .collect();
    assert!(starts.len() >= 2, "segments in the tail: {:?}", starts);
}

#[test]
fn local_mock_wide_namespace_diff_matches_key_for_key() {
    let keys = wide_keys();
    let mut right = keys.clone();
    right.retain(|k| !k.ends_with("/f1") || !k.starts_with("d02"));
    let server = small_page_server(keys.clone());
    let other = small_page_server(right.clone());
    let dir = tempfile::tempdir().unwrap();
    let mut args = cli(
        &server,
        "diff",
        &["s3://mock-bucket", "s3://mock-bucket", "-c", "16"],
    );
    args.extend(strings(&["--target-endpoint-url", &other.endpoint()]));
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["left_only"], keys.len() - right.len());
    assert_eq!(result["diff"]["right_only"], 0);
    // Every key on both sides was paired (the emulator's size and ETag
    // depend on a key's position in its page, so pairs may read changed).
    let paired =
        result["diff"]["equal"].as_u64().unwrap() + result["diff"]["changed"].as_u64().unwrap();
    assert_eq!(paired as usize, right.len());
}

#[test]
fn local_mock_diff_against_a_slow_side_hands_ranges_off_and_matches_key_for_key() {
    // A fast left side and a slow right side, 100-key pages: the left
    // side's segments fill their buffers long before the merge reads them,
    // so they wait and hand the rest of their ranges to children. Every key
    // is still paired exactly once, in order.
    let keys: Vec<String> = (0..40_000).map(|i| format!("obj-{i:06}")).collect();
    let mut right = keys.clone();
    right.retain(|k| !k.ends_with('7'));
    let server = small_page_server(keys.clone());
    let slow: Vec<String> = right.clone();
    let other = MockS3Server::start(move |request, _sequence| {
        if !is_delimiter_probe(&request) && !is_single_key_probe(&request) {
            thread::sleep(Duration::from_millis(60));
        }
        let mut q = request.query.clone();
        let asked: usize = q
            .get("max-keys")
            .and_then(|m| m.parse().ok())
            .unwrap_or(1000);
        q.insert("max-keys".into(), asked.min(100).to_string());
        MockResponse::ok_xml(emulated_list(&slow, &q))
    });
    let dir = tempfile::tempdir().unwrap();
    let mut args = cli(
        &server,
        "diff",
        &["s3://mock-bucket", "s3://mock-bucket", "-c", "8"],
    );
    args.extend(strings(&["--target-endpoint-url", &other.endpoint()]));
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["left_only"], keys.len() - right.len());
    assert_eq!(result["diff"]["right_only"], 0);
    let paired =
        result["diff"]["equal"].as_u64().unwrap() + result["diff"]["changed"].as_u64().unwrap();
    assert_eq!(paired as usize, right.len());
}

#[test]
fn local_mock_refused_endpoint_fails_at_once_as_unreachable() {
    // A port nothing listens on: the endpoint never answered, so a refused
    // connection is a wrong endpoint, not a transient to retry for minutes.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let dir = tempfile::tempdir().unwrap();
    let endpoint = format!("http://127.0.0.1:{port}");
    let args = strings(&["--endpoint-url", &endpoint, "list", "s3://mock-bucket"]);
    let started = std::time::Instant::now();
    let (code, stdout, stderr) =
        run_cli_with_env(&args, dir.path(), &[("S3TL_MAX_ATTEMPTS", "10")]);
    let result = failed_result(code, &stdout, &stderr, 3, "endpoint.unreachable");
    assert_eq!(result["error"]["retryable"], false);
    assert!(
        result["error"]["hint"]
            .as_str()
            .unwrap()
            .contains("s3tl check")
    );
    let message = result["error"]["message"].as_str().unwrap();
    assert!(
        !message.contains("DispatchFailure {"),
        "no Debug dump: {message}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn local_mock_listing_does_not_wait_for_startup_discovery() {
    // Startup discovery runs alongside the listing: a slow probe no longer
    // delays the first object, and a listing that finishes first ends the
    // run without waiting for it.
    let server = MockS3Server::start(|request, _sequence| {
        if is_delimiter_probe(&request) || is_single_key_probe(&request) {
            thread::sleep(Duration::from_secs(3));
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &["a/"], false, None));
        }
        MockResponse::ok_xml(list_bucket_xml("", 1000, &["a/1", "a/2"], &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let started = std::time::Instant::now();
    let args = cli(&server, "list", &["s3://mock-bucket", "-o", "-"]);
    let (code, stdout, stderr) =
        run_cli_with_env(&args, dir.path(), &[("S3TL_TIMEOUT_SECS", "10")]);
    assert_eq!(code, 0, "{}", stderr);
    assert_eq!(ndjson_keys(&stdout), vec!["a/1", "a/2"]);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the run waited for discovery: {:?}",
        started.elapsed()
    );
}

#[test]
fn local_mock_root_prefixes_reach_the_listing_before_discovery_ends() {
    // Twenty directories of 300 keys in 100-key pages. The root probe
    // answers at once; every probe below it takes 3 s. Discovery hands the
    // root's CommonPrefixes over as soon as that page is in, so the
    // directories list in parallel and the run ends long before the deeper
    // probes answer (one segment alone would take 60 paced pages).
    let mut keys: Vec<String> = (0..20)
        .flat_map(|d| (0..300).map(move |i| format!("d{d:02}/f{i:04}")))
        .collect();
    keys.sort();
    let listed = keys.clone();
    let server = MockS3Server::start(move |request, _sequence| {
        let root_probe =
            is_delimiter_probe(&request) && query(&request, "prefix").unwrap_or("").is_empty();
        if is_single_key_probe(&request) || (is_delimiter_probe(&request) && !root_probe) {
            thread::sleep(Duration::from_secs(3));
        } else if !root_probe {
            thread::sleep(Duration::from_millis(30));
        }
        let mut q = request.query.clone();
        let asked: usize = q
            .get("max-keys")
            .and_then(|m| m.parse().ok())
            .unwrap_or(1000);
        q.insert("max-keys".into(), asked.min(100).to_string());
        MockResponse::ok_xml(emulated_list(&listed, &q))
    });
    let dir = tempfile::tempdir().unwrap();
    let started = std::time::Instant::now();
    let args = cli(&server, "list", &["s3://mock-bucket", "-o", "-"]);
    let (code, stdout, stderr) =
        run_cli_with_env(&args, dir.path(), &[("S3TL_TIMEOUT_SECS", "10")]);
    assert_eq!(code, 0, "{}", stderr);
    assert_eq!(sorted(ndjson_keys(&stdout)), keys, "every key exactly once");
    assert!(
        started.elapsed() < Duration::from_millis(1500),
        "the directories waited for the whole discovery: {:?}",
        started.elapsed()
    );
    // Segments started at the root's directories (either via start-after or
    // exact-leaf scoped prefix).
    let requests = server.requests();
    assert!(requests.iter().any(|r| !is_delimiter_probe(r)
        && !is_single_key_probe(r)
        && (query(r, "start-after").is_some_and(|s| s.len() == 4 && s.ends_with('/'))
            || query(r, "prefix").is_some_and(|p| p.len() == 4 && p.ends_with('/')))));
}

#[test]
fn local_mock_result_reports_requests_probes_segments_and_concurrency() {
    let keys = wide_keys();
    let server = small_page_server(keys.clone());
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "list", &["s3://mock-bucket", "-c", "8"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    let stats = &result["stats"];
    let all_reqs = server.requests();
    let is_density_probe = |r: &RecordedRequest| {
        !r.query.contains_key("delimiter")
            && query(r, "max-keys") == Some("256")
            && query(r, "start-after").is_some_and(|s| s.ends_with('/'))
    };
    let listed = all_reqs
        .iter()
        .filter(|r| {
            !r.query.contains_key("delimiter") && !is_single_key_probe(r) && !is_density_probe(r)
        })
        .count() as u64;
    let probes_wire = all_reqs.len() as u64 - listed;
    // Every listing request and probe is conserved 1:1 against wire HTTP traffic.
    assert_eq!(stats["requests"].as_u64().unwrap(), listed, "{stats}");
    assert_eq!(stats["probes"].as_u64().unwrap(), probes_wire, "{stats}");
    assert!(listed >= (keys.len() / 100) as u64, "{stats}");
    assert!(stats["probes"].as_u64().unwrap() >= 1, "{stats}");
    assert!(stats["segments"].as_u64().unwrap() >= 2, "{stats}");
    let peak = stats["peak_concurrency"].as_u64().unwrap();
    assert!((1..=8).contains(&peak), "never past -c: {stats}");
    let avg = stats["avg_concurrency"].as_f64().unwrap();
    assert!(avg > 0.0 && avg <= peak as f64, "{stats}");
}

// ── 1.6.1 audit regressions ─────────────────────────────────

/// A server whose listing fails for every request, with `status`/`code`,
/// until `healthy` is set; then it answers from `keys` (emulated, honouring
/// prefix, delimiter, start-after, tokens and max-keys).
fn switchable_server(
    keys: &[&str],
    healthy: Arc<AtomicBool>,
    status: u16,
    code: &'static str,
) -> MockS3Server {
    let keys: Vec<String> = keys.iter().map(|k| k.to_string()).collect();
    MockS3Server::start(move |request, _| {
        if !healthy.load(Ordering::SeqCst) {
            return MockResponse::error(status, code, "injected failure");
        }
        MockResponse::ok_xml(emulated_list(&keys, &request.query))
    })
}

#[test]
fn local_mock_failed_resume_reports_the_checkpoint_it_leaves() {
    // A resume that fails before listing anything (exit 4, then exit 3)
    // keeps the earlier checkpoint on disk: its result, stdout and
    // `_manifest.json` alike, must say so, with the --resume hint, so the
    // agent-usage recipe resumes instead of starting over into
    // `usage.output_not_empty`.
    let healthy = Arc::new(AtomicBool::new(false));
    let server = switchable_server(
        &["a.txt", "n.txt", "z.txt"],
        healthy.clone(),
        503,
        "SlowDown",
    );
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    write_checkpoint(
        &out,
        "mock-bucket",
        "",
        &server.endpoint(),
        "",
        &[("m/", None)],
    );
    let checkpoint = checkpoint_path(&out).display().to_string();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "-o", out.to_str().unwrap(), "--resume"],
    );
    for _ in 0..2 {
        let (code, stdout, stderr) = run_cli(&args, dir.path());
        let result = failed_result(code, &stdout, &stderr, 4, "net.throttled");
        assert_eq!(result["resume"]["resumed"], true);
        assert_eq!(result["resume"]["checkpoint"], checkpoint.as_str());
        assert_eq!(result["resume"]["remaining_ranges"], 1);
        let hint = result["error"]["hint"].as_str().unwrap();
        assert!(hint.contains("--resume (1 key range(s) left)"), "{}", hint);
        assert!(
            result["resume_command"]
                .as_str()
                .is_some_and(|c| c.contains("--resume")),
            "failed resumable run must populate resume_command: {result}"
        );
        assert!(
            !out.join("_manifest.json").exists(),
            "failed resumable run must not write _manifest.json"
        );
        assert_eq!(
            checkpoint_remaining_starts(&out),
            Some(vec!["m/".to_string()])
        );
    }

    // A setup failure (exit 3) keeps it too.
    let denied = switchable_server(&[], Arc::new(AtomicBool::new(false)), 403, "AccessDenied");
    let mut denied_args = args.clone();
    denied_args[1] = denied.endpoint();
    write_checkpoint(
        &out,
        "mock-bucket",
        "",
        &denied.endpoint(),
        "",
        &[("m/", None)],
    );
    let (code, stdout, stderr) = run_cli(&denied_args, dir.path());
    let result = failed_result(code, &stdout, &stderr, 3, "auth.access_denied");
    assert_eq!(result["resume"]["checkpoint"], checkpoint.as_str());
    assert!(
        result["error"]["hint"]
            .as_str()
            .unwrap()
            .contains("then rerun the same command with --resume"),
        "{}",
        result
    );

    // Following the recipe: the endpoint recovers, --resume finishes.
    write_checkpoint(
        &out,
        "mock-bucket",
        "",
        &server.endpoint(),
        "",
        &[("m/", None)],
    );
    healthy.store(true, Ordering::SeqCst);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["resume"]["checkpoint"], Value::Null);
    assert_eq!(dataset_keys(&out), vec!["n.txt", "z.txt"]);
    assert!(!checkpoint_path(&out).exists());
}

#[test]
fn local_mock_delimiter_listing_of_only_folders_keeps_its_progress() {
    // A --delimiter listing whose first page holds only CommonPrefixes,
    // then fails: its folder rows are listed rows, so they are committed
    // with a checkpoint like objects would be, and --resume lists each
    // folder exactly once.
    let healthy = Arc::new(AtomicBool::new(true));
    let fail_after_first = Arc::new(AtomicBool::new(true));
    let keys: Vec<String> = ["a/1", "b/1", "c/1", "d/1"]
        .iter()
        .map(|k| k.to_string())
        .collect();
    let server = {
        let (healthy, fail_after_first) = (healthy.clone(), fail_after_first.clone());
        MockS3Server::start(move |request, _| {
            let later = request.query.contains_key("continuation-token")
                || request.query.contains_key("start-after");
            if later && fail_after_first.load(Ordering::SeqCst) {
                healthy.store(false, Ordering::SeqCst);
            }
            if !healthy.load(Ordering::SeqCst) && later {
                return MockResponse::error(500, "InternalError", "injected failure");
            }
            MockResponse::ok_xml(emulated_list(&keys, &request.query))
        })
    };
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--delimiter",
            "/",
            "--max-keys",
            "2",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = failed_result(code, &stdout, &stderr, 4, "net.unavailable");
    assert_eq!(result["stats"]["objects"], 0);
    assert_eq!(result["stats"]["folders"], 2);
    assert_eq!(
        result["resume"]["checkpoint"],
        checkpoint_path(&out).display().to_string().as_str()
    );
    assert_eq!(dataset_keys(&out), vec!["a/", "b/"]);
    assert_eq!(
        checkpoint_remaining_starts(&out),
        Some(vec!["b/".to_string()])
    );

    fail_after_first.store(false, Ordering::SeqCst);
    healthy.store(true, Ordering::SeqCst);
    let mut resume = args.clone();
    resume.push("--resume".into());
    let (code, stdout, stderr) = run_cli(&resume, dir.path());
    ok_result(code, &stdout, &stderr);
    assert_eq!(sorted(dataset_keys(&out)), vec!["a/", "b/", "c/", "d/"]);
    assert!(!checkpoint_path(&out).exists());
}

/// Rewrite `DIR/_manifest.json` as an incomplete manifest missing `identity` & `source.delimiter`.
fn strip_recorded_delimiter(out: &Path) {
    let path = out.join("_manifest.json");
    let mut value: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    value.as_object_mut().unwrap().remove("identity");
    value["source"].as_object_mut().unwrap().remove("delimiter");
    std::fs::write(&path, serde_json::to_string_pretty(&value).unwrap()).unwrap();
}

#[test]
fn local_mock_resume_replays_only_a_finished_dataset_of_the_same_listing() {
    let keys = ["a/1", "a/2", "b/1", "top.txt"];
    let server = switchable_server(&keys, Arc::new(AtomicBool::new(true)), 500, "x");
    let dir = tempfile::tempdir().unwrap();
    let run = |out: &Path, extra: &[&str]| {
        let mut rest = vec!["s3://mock-bucket", "-o", out.to_str().unwrap()];
        rest.extend_from_slice(extra);
        run_cli(&cli(&server, "list", &rest), dir.path())
    };

    // A finished --delimiter listing records its delimiter.
    let shallow = dir.path().join("shallow");
    let (code, stdout, stderr) = run(&shallow, &["--delimiter", "/"]);
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["source"]["delimiter"], "/");
    let requests = server.requests().len();

    // A recursive --resume is not that listing: refused, nothing listed.
    let (code, stdout, stderr) = run(&shallow, &["--resume"]);
    let refused = failed_result(code, &stdout, &stderr, 2, "usage.checkpoint_mismatch");
    let message = refused["error"]["message"].as_str().unwrap();
    assert!(message.contains("delimiter"), "{}", message);
    // The same listing is replayed (exit 0); a dry run plans it.
    let (code, stdout, stderr) = run(&shallow, &["--delimiter", "/", "--resume"]);
    assert_eq!(ok_result(code, &stdout, &stderr)["stats"]["folders"], 2);
    let (code, stdout, stderr) = run(&shallow, &["--delimiter", "/", "--resume", "--dry-run"]);
    assert_eq!(code, 0, "{}", stderr);
    let planned = result_of(&stdout);
    assert_eq!(planned["status"], "planned");
    assert_eq!(planned["plan"]["already_complete"], true);
    assert_eq!(server.requests().len(), requests, "nothing listed");

    // A `_manifest.json` missing `identity` / `source.delimiter` is never replayed.
    strip_recorded_delimiter(&shallow);
    let (code, stdout, stderr) = run(&shallow, &["--resume"]);
    failed_result(code, &stdout, &stderr, 2, "usage.checkpoint_mismatch");
    let deep = dir.path().join("deep");
    let (code, stdout, stderr) = run(&deep, &[]);
    ok_result(code, &stdout, &stderr);
    // Matching recursive resume replays; mismatched `--versions` or stripped
    // `identity` / `delimiter` is rejected.
    let (code, stdout, stderr) = run(&deep, &["--resume"]);
    assert_eq!(ok_result(code, &stdout, &stderr)["stats"]["objects"], 4);
    let (code, stdout, stderr) = run(&deep, &["--versions", "--resume"]);
    failed_result(code, &stdout, &stderr, 2, "usage.checkpoint_mismatch");
    strip_recorded_delimiter(&deep);
    let (code, stdout, stderr) = run(&deep, &["--resume"]);
    failed_result(code, &stdout, &stderr, 2, "usage.checkpoint_mismatch");
    let (code, stdout, stderr) = run(&deep, &["--delimiter", "/", "--resume"]);
    failed_result(code, &stdout, &stderr, 2, "usage.checkpoint_mismatch");
}

/// One version (or delete marker) of a generated bucket.
#[derive(Clone)]
struct GenVersion {
    key: String,
    id: String,
    latest: bool,
    delete_marker: bool,
}

/// ListObjectVersions over `versions` (key ascending, newest first),
/// honouring prefix, delimiter, key-marker, version-id-marker and max-keys.
fn emulated_versions_of(versions: &[GenVersion], q: &BTreeMap<String, String>) -> String {
    let prefix = q.get("prefix").map(String::as_str).unwrap_or("");
    let delimiter = q.get("delimiter").map(String::as_str).unwrap_or("");
    let max_keys: usize = q
        .get("max-keys")
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000);
    let key_marker = q.get("key-marker").map(String::as_str).unwrap_or("");
    let version_marker = q.get("version-id-marker").map(String::as_str);
    let mut after_marker = version_marker.is_none();
    // (entry, rolled-up prefix)
    let mut entries: Vec<(Option<&GenVersion>, Option<String>)> = Vec::new();
    for v in versions.iter().filter(|v| v.key.starts_with(prefix)) {
        if !after_marker {
            if v.key == key_marker && Some(v.id.as_str()) == version_marker {
                after_marker = true;
            }
            if v.key.as_str() <= key_marker {
                continue;
            }
            after_marker = true;
        }
        if v.key.as_str() <= key_marker && version_marker.is_none() {
            continue;
        }
        let rest = &v.key[prefix.len()..];
        match (!delimiter.is_empty())
            .then(|| rest.find(delimiter))
            .flatten()
        {
            Some(i) => {
                let rolled = format!("{}{}", prefix, &rest[..i + delimiter.len()]);
                if rolled == key_marker
                    || entries
                        .last()
                        .is_some_and(|(_, p)| p.as_deref() == Some(&rolled))
                {
                    continue;
                }
                entries.push((None, Some(rolled)));
            }
            None => entries.push((Some(v), None)),
        }
        if entries.len() > max_keys {
            break;
        }
    }
    let truncated = entries.len() > max_keys;
    entries.truncate(max_keys);
    let mut body = String::new();
    for (v, rolled) in &entries {
        match (v, rolled) {
            (_, Some(p)) => body.push_str(&format!(
                "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                form_encode(p)
            )),
            (Some(v), None) if v.delete_marker => body.push_str(&format!(
                "<DeleteMarker><Key>{}</Key><VersionId>{}</VersionId><IsLatest>{}</IsLatest>\
                 <LastModified>2026-01-01T00:00:02.000Z</LastModified></DeleteMarker>",
                form_encode(&v.key),
                v.id,
                v.latest
            )),
            (Some(v), None) => body.push_str(&format!(
                "<Version><Key>{}</Key><VersionId>{}</VersionId><IsLatest>{}</IsLatest>\
                 <LastModified>2026-01-01T00:00:01.000Z</LastModified><ETag>\"{:032x}\"</ETag>\
                 <Size>1</Size><StorageClass>STANDARD</StorageClass></Version>",
                form_encode(&v.key),
                v.id,
                v.latest,
                1
            )),
            (None, None) => unreachable!(),
        }
    }
    let next = match (truncated, entries.last()) {
        (true, Some((Some(v), _))) => format!(
            "<NextKeyMarker>{}</NextKeyMarker><NextVersionIdMarker>{}</NextVersionIdMarker>",
            form_encode(&v.key),
            v.id
        ),
        (true, Some((None, Some(p)))) => {
            format!("<NextKeyMarker>{}</NextKeyMarker>", form_encode(p))
        }
        _ => String::new(),
    };
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListVersionsResult>\
         <Name>mock-bucket</Name><Prefix>{}</Prefix><MaxKeys>{}</MaxKeys>\
         <EncodingType>url</EncodingType><IsTruncated>{}</IsTruncated>{}{}</ListVersionsResult>",
        form_encode(prefix),
        max_keys,
        truncated,
        next,
        body
    )
}

#[test]
fn local_mock_versions_of_a_deleted_namespace_are_partitioned() {
    // Every key is deleted (a delete marker over one version): ListObjectsV2
    // sees nothing, so probing it would list everything as one segment.
    // Under --versions the probes read ListObjectVersions instead.
    let mut versions = Vec::new();
    for dir in ["d0", "d1", "d2", "d3"] {
        for i in 0..40 {
            let key = format!("{}/obj-{:04}", dir, i);
            versions.push(GenVersion {
                key: key.clone(),
                id: format!("{}-dm", key),
                latest: true,
                delete_marker: true,
            });
            versions.push(GenVersion {
                key: key.clone(),
                id: format!("{}-v1", key),
                latest: false,
                delete_marker: false,
            });
        }
    }
    let all = versions.clone();
    let server = MockS3Server::start(move |request, _| {
        if request.query.contains_key("versions") {
            MockResponse::ok_xml(emulated_versions_of(&all, &request.query))
        } else {
            MockResponse::ok_xml(emulated_list(&[], &request.query))
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--versions",
            "--max-keys",
            "20",
            "-c",
            "8",
            "-o",
            "-",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "{}", stderr);
    let mut got: Vec<(String, String)> = ndjson_rows(&stdout)
        .iter()
        .map(|r| {
            (
                r["key"].as_str().unwrap().to_string(),
                r["version_id"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    got.sort();
    let mut want: Vec<(String, String)> = versions
        .iter()
        .map(|v| (v.key.clone(), v.id.clone()))
        .collect();
    want.sort();
    assert_eq!(got, want, "every version exactly once");
    let result = stderr_result(&stderr);
    assert!(
        result["stats"]["segments"].as_u64().unwrap() > 1,
        "a deleted namespace must still be partitioned: {}",
        result["stats"]
    );
    let requests = server.requests();
    assert!(
        requests.iter().all(|r| r.query.contains_key("versions")),
        "no ListObjectsV2 probe under --versions"
    );
    assert!(requests.iter().any(|r| query(r, "delimiter") == Some("/")));
}

#[test]
fn local_mock_versions_page_repeating_its_markers_fails_instead_of_looping() {
    // A truncated ListObjectVersions page that hands back the markers it
    // was sent would be requested forever (holding its versions again each
    // time): the attempt fails, and with no progress the budget runs out.
    let page = |q: &BTreeMap<String, String>| {
        let _ = q;
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListVersionsResult><Name>mock-bucket</Name>\
         <Prefix></Prefix><MaxKeys>2</MaxKeys><IsTruncated>true</IsTruncated>\
         <NextKeyMarker>a</NextKeyMarker><NextVersionIdMarker>a-2</NextVersionIdMarker>\
         <Version><Key>a</Key><VersionId>a-3</VersionId><IsLatest>true</IsLatest>\
         <LastModified>2026-01-01T00:00:03.000Z</LastModified><ETag>\"x\"</ETag><Size>1</Size></Version>\
         <Version><Key>a</Key><VersionId>a-2</VersionId><IsLatest>false</IsLatest>\
         <LastModified>2026-01-01T00:00:02.000Z</LastModified><ETag>\"x\"</ETag><Size>1</Size></Version>\
         </ListVersionsResult>"
            .to_string()
    };
    let server = MockS3Server::start(move |request, _| {
        assert!(request.query.contains_key("versions"));
        MockResponse::ok_xml(page(&request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--versions",
            "--no-auto-hints",
            "-o",
            "-",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 3, "stdout: {}\nstderr: {}", stdout, stderr);
    let result = stderr_result(&stderr);
    assert_eq!(result["error"]["code"], "compat.pagination_broken");
    assert!(
        result["error"]["message"]
            .as_str()
            .unwrap()
            .contains("repeated the markers"),
        "{}",
        result
    );
    // Three attempts (S3TL_MAX_ATTEMPTS), each a first page and its repeat.
    assert!(server.requests().len() <= 6, "{}", server.requests().len());
    assert!(ndjson_rows(&stdout).is_empty(), "no partial key emitted");
}

#[test]
fn local_mock_versions_of_a_hot_key_survive_intermittent_errors() {
    // One key holds far more versions than a page, and every third request
    // inside it fails. Restarting a failed attempt at the start of the key
    // re-read the same pages and failed at the same distance, so the key
    // never finished; the retry resumes from the markers instead, and the
    // pages read inside the key count as progress for the retry budget.
    let mut versions = vec![GenVersion {
        key: "a".into(),
        id: "a-1".into(),
        latest: true,
        delete_marker: false,
    }];
    for i in (0..40).rev() {
        versions.push(GenVersion {
            key: "hot".into(),
            id: format!("hot-{:02}", i),
            latest: i == 39,
            delete_marker: false,
        });
    }
    versions.push(GenVersion {
        key: "z".into(),
        id: "z-1".into(),
        latest: true,
        delete_marker: false,
    });
    let all = versions.clone();
    let inside = Arc::new(AtomicUsize::new(0));
    let server = MockS3Server::start(move |request, _| {
        assert!(request.query.contains_key("versions"));
        if query(&request, "key-marker") == Some("hot")
            && request.query.contains_key("version-id-marker")
            && inside.fetch_add(1, Ordering::SeqCst) % 3 == 2
        {
            return MockResponse::error(503, "SlowDown", "Please reduce your request rate.");
        }
        MockResponse::ok_xml(emulated_versions_of(&all, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--versions",
            "--no-auto-hints",
            "--max-keys",
            "5",
            "-o",
            "-",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "stdout: {}\nstderr: {}", stdout, stderr);
    let got: Vec<(String, String)> = ndjson_rows(&stdout)
        .iter()
        .map(|r| {
            (
                r["key"].as_str().unwrap().to_string(),
                r["version_id"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    let want: Vec<(String, String)> = versions
        .iter()
        .map(|v| (v.key.clone(), v.id.clone()))
        .collect();
    assert_eq!(got, want, "every version exactly once, in order");
    // No page of the key was read twice: each marker request either failed
    // or moved on.
    let ok_inside: Vec<String> = server
        .requests()
        .iter()
        .filter(|r| query(r, "key-marker") == Some("hot"))
        .filter_map(|r| query(r, "version-id-marker").map(str::to_string))
        .collect();
    assert!(ok_inside.len() <= 12, "{:?}", ok_inside);
}

#[test]
fn local_mock_diff_right_side_discovery_uses_its_own_addressing() {
    // The left side is an IP endpoint (path-style automatically); the right
    // is a named endpoint addressed virtual-host style. Its startup
    // discovery must use its own addressing, not the left side's. The mock
    // is the forward proxy, so it sees each request's absolute target.
    let keys: Vec<String> = ["a/1", "b/1", "c/1"]
        .iter()
        .map(|k| k.to_string())
        .collect();
    let server = MockS3Server::start(move |request, _| {
        // The listing does not wait for startup discovery, and a three-key
        // side could finish before discovery sent its first probe: its
        // listing pages answer late, so the probe always goes out.
        if request.path.contains("right-side.invalid") && !is_delimiter_probe(&request) {
            thread::sleep(Duration::from_millis(300));
        }
        MockResponse::ok_xml(emulated_list(&keys, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left-bucket/",
            "s3://right-bucket/",
            "--target-endpoint-url",
            "http://right-side.invalid:9000",
        ],
    );
    let proxy = server.endpoint();
    let (code, stdout, stderr) =
        run_cli_with_env(&args, dir.path(), &[("HTTP_PROXY", proxy.as_str())]);
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["target"]["path_style"], false);
    // Every key is on both sides. (Whether a pair is `equal` depends on how
    // each side happened to page: `emulated_list` sets sizes by position.)
    assert_eq!(result["stats"]["objects"], 3, "{}", result);
    assert_eq!(result["diff"]["left_only"], 0, "{}", result);
    assert_eq!(result["diff"]["right_only"], 0, "{}", result);
    let right: Vec<RecordedRequest> = server
        .requests()
        .into_iter()
        .filter(|r| r.path.contains("right-side.invalid"))
        .collect();
    assert!(
        right.iter().any(is_delimiter_probe),
        "the right side ran startup discovery: {:#?}",
        right
    );
    for request in &right {
        assert!(
            request
                .path
                .starts_with("http://right-bucket.right-side.invalid:9000/"),
            "right-side request not virtual-host addressed: {}",
            request.path
        );
    }
}

/// A diff of one key whose sides have the same size and different ETags
/// (a changed pair `--compare checksum` settles), and HeadObject answered
/// by `head` (given each side's bucket and the request's sequence number).
fn checksum_diff_server(
    head: impl Fn(&str, &str) -> MockResponse + Send + Sync + 'static,
) -> MockS3Server {
    checksum_diff_server_with(1, head, |_| None)
}

/// `checksum_diff_server` over `keys` changed pairs (`k00000`, ...), with
/// `list` answering a ListObjectsV2 request first when it returns a response
/// (e.g. the one-key listing that checks a refused HeadObject).
/// `head` answers a HeadObject given the side's bucket and the object key.
fn checksum_diff_server_with(
    keys: usize,
    head: impl Fn(&str, &str) -> MockResponse + Send + Sync + 'static,
    list: impl Fn(&RecordedRequest) -> Option<MockResponse> + Send + Sync + 'static,
) -> MockS3Server {
    let names: Vec<String> = if keys == 1 {
        vec!["k".to_string()]
    } else {
        (0..keys).map(|i| format!("k{:05}", i)).collect()
    };
    MockS3Server::start(move |request, _| {
        let (bucket, key) = request
            .path
            .trim_start_matches('/')
            .split_once('/')
            .map_or((request.path.trim_start_matches('/'), ""), |(b, k)| (b, k));
        let bucket = bucket.to_string();
        if request.method == "HEAD" {
            return head(&bucket, key);
        }
        if let Some(response) = list(&request) {
            return response;
        }
        let etag = if bucket == "left" { "a" } else { "b" };
        MockResponse::ok_xml(
            PageXml {
                prefix: "",
                max_keys: 1000,
                objects: names
                    .iter()
                    .map(|key| ObjectXml {
                        key,
                        size: 5,
                        etag: etag.repeat(32),
                        last_modified: "2026-05-17T00:00:00.000Z".to_string(),
                    })
                    .collect(),
                common_prefixes: &[],
                truncated: false,
                next_token: None,
                key_count: true,
                url_encoded: false,
            }
            .render(),
        )
    })
}

fn checksum_diff_args(server: &MockS3Server) -> Vec<String> {
    cli(
        server,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "--compare",
            "checksum",
            "--no-auto-hints",
        ],
    )
}

fn head_with_crc32() -> MockResponse {
    MockResponse::empty_ok()
        .with_header("x-amz-checksum-crc32", "AAAAAA==")
        .with_header("x-amz-checksum-type", "FULL_OBJECT")
}

#[test]
fn local_mock_checksum_compare_retries_throttled_heads() {
    // The first HeadObject of each side is throttled: retried with backoff
    // and counted, the pair is still proven equal (not a false `changed`).
    let throttled = Arc::new(Mutex::new(std::collections::BTreeSet::new()));
    let server = checksum_diff_server(move |bucket, _| {
        if throttled.lock().unwrap().insert(bucket.to_string()) {
            return MockResponse::error(503, "SlowDown", "slow down");
        }
        head_with_crc32()
    });
    let dir = tempfile::tempdir().unwrap();
    let (code, stdout, stderr) = run_cli(&checksum_diff_args(&server), dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["verified_equal"], 1, "{}", result);
    assert_eq!(result["diff"]["unverified"], 0);
    assert_eq!(result["diff"]["changed"], 0);
    assert!(
        result["stats"]["throttled"].as_u64().unwrap() >= 2,
        "{}",
        result
    );
}

#[test]
fn local_mock_checksum_compare_fails_when_heads_are_refused_or_keep_failing() {
    // A bare 403 while the credentials can still list the bucket: that
    // object is refused (its ACL, a policy on its prefix). The run goes on,
    // the pair stays unverified, and the result says why (1.6.1 failed the
    // whole diff here).
    let server = checksum_diff_server(|_, _| MockResponse::error(403, "AccessDenied", "denied"));
    let dir = tempfile::tempdir().unwrap();
    let (code, stdout, stderr) = run_cli(&checksum_diff_args(&server), dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["unverified"], 1, "{}", result);
    let warnings = result["warnings"].to_string();
    assert!(
        // The pair's object on each side.
        warnings.contains("HeadObject was refused for 2 object(s)"),
        "{}",
        warnings
    );
    assert!(
        server
            .requests()
            .iter()
            .any(|r| query(r, "max-keys") == Some("1")),
        "the refusal was checked with a one-key listing"
    );

    // Credentials that expire mid-run: the HEAD gets a bare 400, and the
    // check's listing names the cause, which fails the run (1.6.1 left
    // every remaining pair unverified and exited 0).
    let expired = Arc::new(AtomicBool::new(false));
    let server = {
        let (on_head, on_list) = (Arc::clone(&expired), Arc::clone(&expired));
        checksum_diff_server_with(
            1,
            move |_, _| {
                on_head.store(true, Ordering::SeqCst);
                MockResponse::error(400, "ExpiredToken", "expired")
            },
            move |_| {
                on_list.load(Ordering::SeqCst).then(|| {
                    MockResponse::error(400, "ExpiredToken", "The provided token has expired.")
                })
            },
        )
    };
    let (code, stdout, stderr) = run_cli(&checksum_diff_args(&server), dir.path());
    let result = failed_result(code, &stdout, &stderr, 3, "auth.expired_token");
    let message = result["error"]["message"].as_str().unwrap();
    assert!(message.contains("HeadObject"), "{}", message);
    assert!(message.contains("ExpiredToken"), "{}", message);

    // Throttled past the retry budget: retryable, not a `changed` row.
    let server = checksum_diff_server(|_, _| MockResponse::error(503, "SlowDown", "slow down"));
    let (code, stdout, stderr) = run_cli(&checksum_diff_args(&server), dir.path());
    failed_result(code, &stdout, &stderr, 4, "net.throttled");
    let heads = server
        .requests()
        .iter()
        .filter(|r| r.method == "HEAD")
        .count();
    assert!(heads <= 6, "bounded by the attempts per side: {}", heads);

    // An object gone since it was listed cannot be settled: unverified.
    let server = checksum_diff_server(|_, _| MockResponse::error(404, "NotFound", "gone"));
    let (code, stdout, stderr) = run_cli(&checksum_diff_args(&server), dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["unverified"], 1);
    assert_eq!(result["diff"]["changed"], 1);
}

// ── Hedged pages (1.7) ──────────────────────────────────────

#[test]
fn local_mock_a_slow_page_is_hedged_instead_of_waited_for() {
    // A 40-page chain whose page after `k-01199` stalls 5 s the first time
    // it is asked for (an endpoint's tail latency). The run sends it again
    // once it is well past the pages' typical latency and uses the first
    // answer: it neither waits the 5 s nor times out (the timeout is 30 s
    // here), and every key is listed exactly once.
    let keys: Vec<String> = (0..2000).map(|i| format!("k-{:05}", i)).collect();
    let stalled = Arc::new(AtomicBool::new(false));
    let server = {
        let (keys, stalled) = (keys.clone(), Arc::clone(&stalled));
        MockS3Server::start(move |request, _| {
            if query(&request, "continuation-token") == Some("k-01199")
                && !stalled.swap(true, Ordering::SeqCst)
            {
                thread::sleep(Duration::from_secs(5));
            } else {
                thread::sleep(Duration::from_millis(10));
            }
            MockResponse::ok_xml(emulated_list(&keys, &request.query))
        })
    };
    let dir = tempfile::tempdir().unwrap();
    let trace = dir.path().join("trace.jsonl");
    let args = cli(
        &server,
        "list",
        // A `--delimiter` listing is one chain, never split: every page
        // follows the token chain, the stalled one included. (Split, a
        // child starts with start-after and may never ask for that token.)
        // The keys hold no `/`: it lists the same objects.
        &[
            "s3://mock-bucket",
            "--delimiter",
            "/",
            "--max-keys",
            "50",
            "--trace",
            trace.to_str().unwrap(),
            "-o",
            "-",
        ],
    );
    let started = std::time::Instant::now();
    let (code, stdout, stderr) =
        run_cli_with_env(&args, dir.path(), &[("S3TL_TIMEOUT_SECS", "30")]);
    let elapsed = started.elapsed();
    assert_eq!(code, 0, "{}", stderr);
    assert_eq!(
        ndjson_keys(&stdout),
        keys,
        "every key exactly once, in order"
    );
    let result = stderr_result(&stderr);
    assert_eq!(result["stats"]["hedged"], 1, "{}", result["stats"]);
    assert_eq!(result["stats"]["timeouts"], 0);
    assert!(
        elapsed < Duration::from_millis(3500),
        "the stalled page was waited for: {:?} (run: {} s)\n{}",
        elapsed,
        result["stats"]["elapsed_secs"],
        stderr
    );
    let hedged: Vec<Value> = std::fs::read_to_string(&trace)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|e| e["hedged"] == true)
        .collect();
    assert_eq!(hedged.len(), 1, "{:?}", hedged);
    assert_eq!(hedged[0]["continuation_token"], "k-01199");
}

#[test]
fn local_mock_checksum_compare_heads_stay_within_the_concurrency_cap() {
    // HeadObject takes a slot of its side's request window like a listing
    // page: with -c 2, at most two per side are in flight (1.6.1 sent 32 a
    // side whatever -c said).
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let server = {
        let (in_flight, peak) = (Arc::clone(&in_flight), Arc::clone(&peak));
        checksum_diff_server_with(
            40,
            move |_, _| {
                let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                thread::sleep(Duration::from_millis(20));
                in_flight.fetch_sub(1, Ordering::SeqCst);
                head_with_crc32()
            },
            |_| None,
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let mut args = checksum_diff_args(&server);
    args.extend(strings(&["-c", "2"]));
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["verified_equal"], 40, "{}", result);
    let peak = peak.load(Ordering::SeqCst);
    assert!(peak <= 4, "two sides x -c 2, saw {} HEADs at once", peak);
    assert!(peak >= 2, "HEADs ran concurrently: {}", peak);
}

#[test]
fn local_mock_checksum_compare_hedges_a_stalled_head() {
    // One HeadObject stalls for 6 s; its peers answer in 10 ms. It is sent
    // once more past the side's HEAD latencies, the second answers, and the
    // run does not wait for the first (1.8.0 waited out the stall).
    let stalled = Arc::new(AtomicUsize::new(0));
    let server = {
        let stalled = Arc::clone(&stalled);
        checksum_diff_server_with(
            40,
            move |bucket, key| {
                if bucket == "left"
                    && key == "k00030"
                    && stalled.fetch_add(1, Ordering::SeqCst) == 0
                {
                    thread::sleep(Duration::from_secs(6));
                } else {
                    thread::sleep(Duration::from_millis(10));
                }
                head_with_crc32()
            },
            |_| None,
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let mut args = checksum_diff_args(&server);
    args.extend(strings(&["-c", "4"]));
    let started = std::time::Instant::now();
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let elapsed = started.elapsed();
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["verified_equal"], 40, "{}", result);
    assert!(
        result["stats"]["hedged"].as_u64().unwrap() >= 1,
        "{}",
        result["stats"]
    );
    assert!(
        elapsed < Duration::from_secs(4),
        "the stalled HEAD was waited for: {:?}",
        elapsed
    );
}

#[test]
fn local_mock_checksum_compare_counts_a_throttled_hedge_it_did_not_use() {
    // One HeadObject stalls and its hedge is throttled; a later request
    // answers. The pair is verified, and the 503 the endpoint sent, which
    // the HEAD did not use, is still counted in `stats.throttled`.
    let seen = Arc::new(AtomicUsize::new(0));
    let server = {
        let seen = Arc::clone(&seen);
        checksum_diff_server_with(
            40,
            move |bucket, key| {
                if bucket == "left" && key == "k00030" {
                    match seen.fetch_add(1, Ordering::SeqCst) {
                        0 => thread::sleep(Duration::from_millis(1500)),
                        1 => return MockResponse::error(503, "SlowDown", "slow down"),
                        _ => {}
                    }
                } else {
                    thread::sleep(Duration::from_millis(10));
                }
                head_with_crc32()
            },
            |_| None,
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let mut args = checksum_diff_args(&server);
    args.extend(strings(&["-c", "4"]));
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["verified_equal"], 40, "{}", result);
    assert!(seen.load(Ordering::SeqCst) >= 2, "{}", result["stats"]);
    assert_eq!(result["stats"]["throttled"], 1, "{}", result["stats"]);
}

#[test]
fn local_mock_versions_markers_alternating_within_a_key_fail_instead_of_looping() {
    // Two version markers of one key handed out in turn: each page passes
    // the "moved past the markers it was sent" check, so only noticing a
    // marker seen before for that key ends the loop.
    let page = |q: &BTreeMap<String, String>| {
        let next = match q.get("version-id-marker").map(String::as_str) {
            Some("A") => "B",
            _ => "A",
        };
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListVersionsResult><Name>mock-bucket</Name>\
             <Prefix></Prefix><MaxKeys>1</MaxKeys><IsTruncated>true</IsTruncated>\
             <NextKeyMarker>a</NextKeyMarker><NextVersionIdMarker>{}</NextVersionIdMarker>\
             <Version><Key>a</Key><VersionId>{}</VersionId><IsLatest>false</IsLatest>\
             <LastModified>2026-01-01T00:00:02.000Z</LastModified><ETag>\"x\"</ETag><Size>1</Size></Version>\
             </ListVersionsResult>",
            next, next
        )
    };
    let server = MockS3Server::start(move |request, _| {
        assert!(request.query.contains_key("versions"));
        MockResponse::ok_xml(page(&request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "--versions",
            "--no-auto-hints",
            "-o",
            "-",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 3, "stdout: {}\nstderr: {}", stdout, stderr);
    let result = stderr_result(&stderr);
    assert_eq!(result["error"]["code"], "compat.pagination_broken");
    assert!(
        result["error"]["message"]
            .as_str()
            .unwrap()
            .contains("version marker of this key again"),
        "{}",
        result
    );
    // Three attempts (S3TL_MAX_ATTEMPTS), each a few pages before the cycle.
    assert!(server.requests().len() <= 12, "{}", server.requests().len());
}

// ── --compare checksum refusals, accounting (1.7.1) ─────────

/// One-key listings that checked a refused HeadObject.
fn refusal_checks(server: &MockS3Server) -> usize {
    server
        .requests()
        .iter()
        .filter(|r| r.method == "GET" && query(r, "max-keys") == Some("1"))
        .count()
}

#[test]
fn local_mock_checksum_compare_fails_when_no_object_can_be_read() {
    // Credentials that list the bucket but read no object (no s3:GetObject):
    // every HEAD a bare 403, the one-key listing fine. A refusal of the
    // bucket, not of a few objects: exit 3 (1.7.0 exited 0 with every pair
    // unverified).
    let server = checksum_diff_server_with(
        40,
        |_, _| MockResponse::error(403, "AccessDenied", "denied"),
        |_| None,
    );
    let dir = tempfile::tempdir().unwrap();
    let (code, stdout, stderr) = run_cli(&checksum_diff_args(&server), dir.path());
    let result = failed_result(code, &stdout, &stderr, 3, "auth.access_denied");
    let message = result["error"]["message"].as_str().unwrap();
    assert!(message.contains("allowed for none"), "{}", message);
    assert!(message.contains("s3:GetObject"), "{}", message);
}

#[test]
fn local_mock_checksum_compare_keeps_going_past_objects_refused_on_their_own() {
    // Half the left side's objects refuse HeadObject (an ACL, a policy on
    // their keys), the rest answer: reads are granted, the refusals are per
    // object. The run succeeds; those pairs stay unverified and are counted.
    let server = checksum_diff_server_with(
        40,
        |bucket, key| {
            let even = key
                .trim_start_matches('k')
                .parse::<u32>()
                .is_ok_and(|n| n % 2 == 0);
            if bucket == "left" && even {
                MockResponse::error(403, "AccessDenied", "denied")
            } else {
                head_with_crc32()
            }
        },
        |_| None,
    );
    let dir = tempfile::tempdir().unwrap();
    let (code, stdout, stderr) = run_cli(&checksum_diff_args(&server), dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["unverified"], 20, "{}", result);
    assert_eq!(result["diff"]["verified_equal"], 20);
    assert!(
        result["warnings"]
            .to_string()
            .contains("HeadObject was refused for 20 object(s)"),
        "{}",
        result["warnings"]
    );
}

#[test]
fn local_mock_checksum_refusal_check_that_says_nothing_fails_instead_of_clearing() {
    // A bare 400 on HeadObject, and the one-key listing that checks it keeps
    // being throttled: nothing says the credentials still work. It is
    // retried like a HEAD and fails the run as throttling (1.7.0 cleared the
    // refusal on the first throttled check, kept that 2 s, and exited 0).
    let server = checksum_diff_server_with(
        1,
        |_, _| MockResponse::error(400, "ExpiredToken", "expired"),
        |request| {
            (query(request, "max-keys") == Some("1"))
                .then(|| MockResponse::error(503, "SlowDown", "slow down"))
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let (code, stdout, stderr) = run_cli(&checksum_diff_args(&server), dir.path());
    failed_result(code, &stdout, &stderr, 4, "net.throttled");
    // S3TL_MAX_ATTEMPTS checks, not one; the first side to give up fails
    // the run.
    assert!(refusal_checks(&server) >= 3, "{}", refusal_checks(&server));
}

#[test]
fn local_mock_checksum_refusal_checks_in_flight_are_shared() {
    // Twenty left objects refused at once (fewer than a side needs to be
    // taken for unreadable): one check answers them all, instead of a
    // listing per refusal (1.7.0 sent one for each HEAD that met no answer
    // yet).
    let server = checksum_diff_server_with(
        20,
        |bucket, _| {
            if bucket == "left" {
                MockResponse::error(403, "AccessDenied", "denied")
            } else {
                head_with_crc32()
            }
        },
        |_| None,
    );
    let dir = tempfile::tempdir().unwrap();
    let (code, stdout, stderr) = run_cli(&checksum_diff_args(&server), dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["unverified"], 20, "{}", result);
    assert_eq!(refusal_checks(&server), 1);
}

#[test]
fn local_mock_checksum_heads_are_counted_apart_from_listing_requests() {
    // stats.requests counts listing requests (1.7.0 added every HeadObject
    // to it); HEADs and refusal checks are stats.head_requests.
    let server = checksum_diff_server_with(40, |_, _| head_with_crc32(), |_| None);
    let dir = tempfile::tempdir().unwrap();
    let (code, stdout, stderr) = run_cli(&checksum_diff_args(&server), dir.path());
    let result = ok_result(code, &stdout, &stderr);
    let stats = &result["stats"];
    assert_eq!(stats["head_requests"], 80, "{}", stats);
    let listing = server
        .requests()
        .iter()
        .filter(|r| r.method == "GET")
        .count() as u64;
    assert_eq!(
        stats["requests"].as_u64().unwrap() + stats["probes"].as_u64().unwrap(),
        listing,
        "{}",
        stats
    );
}

#[test]
fn local_mock_a_hedged_page_counts_and_traces_the_request_it_did_not_use() {
    // The page after `k-01199` is throttled 300 ms in the first time, after
    // its hedge went out; the hedge answers 600 ms later. The page uses the
    // hedge, and the throttle is still a request the endpoint refused:
    // counted in stats.throttled and traced (1.7.0 dropped both).
    let keys: Vec<String> = (0..2000).map(|i| format!("k-{:05}", i)).collect();
    let asked = Arc::new(AtomicUsize::new(0));
    let server = {
        let (keys, asked) = (keys.clone(), Arc::clone(&asked));
        MockS3Server::start(move |request, _| {
            if query(&request, "continuation-token") == Some("k-01199") {
                if asked.fetch_add(1, Ordering::SeqCst) == 0 {
                    thread::sleep(Duration::from_millis(300));
                    return MockResponse::error(503, "SlowDown", "slow down");
                }
                thread::sleep(Duration::from_millis(600));
            } else {
                thread::sleep(Duration::from_millis(10));
            }
            MockResponse::ok_xml(emulated_list(&keys, &request.query))
        })
    };
    let dir = tempfile::tempdir().unwrap();
    let trace = dir.path().join("trace.jsonl");
    let args = cli(
        &server,
        "list",
        // One chain (a delimiter listing is never split) whose keys hold no
        // `/`: every page follows the token chain.
        &[
            "s3://mock-bucket",
            "--delimiter",
            "/",
            "--max-keys",
            "50",
            "--trace",
            trace.to_str().unwrap(),
            "-o",
            "-",
        ],
    );
    let (code, stdout, stderr) =
        run_cli_with_env(&args, dir.path(), &[("S3TL_TIMEOUT_SECS", "30")]);
    assert_eq!(code, 0, "{}", stderr);
    assert_eq!(ndjson_keys(&stdout).len(), 2000);
    let result = stderr_result(&stderr);
    // The first hedge is slow too: a second may go out before the throttle.
    assert!(
        result["stats"]["hedged"].as_u64().unwrap() >= 1,
        "{}",
        result["stats"]
    );
    assert_eq!(result["stats"]["throttled"], 1, "{}", result["stats"]);
    let refused: Vec<Value> = std::fs::read_to_string(&trace)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|e| e["http_status"] == 503)
        .collect();
    assert_eq!(refused.len(), 1, "{:?}", refused);
    assert_eq!(refused[0]["hedged"], true);
    assert_eq!(refused[0]["s3_error_code"], "SlowDown");
}

#[test]
fn local_mock_probes_read_a_bare_429_as_throttling() {
    // The root discovery probe is refused with a bare 429 the first time (a
    // gateway's rate limit: no S3 code). Like a page, the probe is
    // throttled: retried, counted, traced with its status (1.7.0 read it as
    // an answer, widened the window, and traced status 0).
    let refused = Arc::new(AtomicBool::new(false));
    let server = {
        let refused = Arc::clone(&refused);
        MockS3Server::start(move |request, _| {
            if is_delimiter_probe(&request) && !refused.swap(true, Ordering::SeqCst) {
                return MockResponse {
                    status: 429,
                    reason: "Too Many Requests",
                    body: Vec::new(),
                    drop_connection: false,
                    headers: Vec::new(),
                };
            }
            // The listing answers late, so discovery runs (it does not
            // wait, and a one-page listing could end the run first).
            if !is_delimiter_probe(&request) {
                thread::sleep(Duration::from_millis(400));
            }
            MockResponse::ok_xml(list_bucket_xml("", 1000, &["a/1", "b/1"], &[], false, None))
        })
    };
    let dir = tempfile::tempdir().unwrap();
    let trace = dir.path().join("trace.jsonl");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket", "--trace", trace.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["stats"]["throttled"], 1, "{}", result["stats"]);
    let probes: Vec<Value> = std::fs::read_to_string(&trace)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|e| e["operation"] == "Probe")
        .collect();
    assert!(
        probes.iter().any(|e| e["http_status"] == 429),
        "{:?}",
        probes
    );
    let root_probes = server
        .requests()
        .iter()
        .filter(|r| is_delimiter_probe(r))
        .count();
    assert!(root_probes >= 2, "the throttled probe was retried");
}

#[test]
fn local_mock_checksum_refusal_check_retries_a_dropped_connection() {
    // The one-key listing that checks a refused HeadObject loses its
    // connection the first time: a transport failure, retried, after which
    // the credentials are seen to list and the refusal stays per object
    // (classified as an unknown error, it failed the diff at once).
    let dropped = Arc::new(AtomicBool::new(false));
    let server = {
        let dropped = Arc::clone(&dropped);
        checksum_diff_server_with(
            1,
            |_, _| MockResponse::error(403, "AccessDenied", "denied"),
            move |request| {
                (query(request, "max-keys") == Some("1") && !dropped.swap(true, Ordering::SeqCst))
                    .then(MockResponse::drop_connection)
            },
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let (code, stdout, stderr) = run_cli(&checksum_diff_args(&server), dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["unverified"], 1, "{}", result);
    assert!(refusal_checks(&server) >= 2, "{}", refusal_checks(&server));
}

#[test]
fn local_mock_diff_right_heavy_splits_and_matches_key_for_key() {
    // Left has only 5 keys (finishes in 1 page), while right has those 5 keys
    // plus 250 right-only keys across 25 pages (max-keys=10, --no-auto-hints
    // so only runtime splitting can fan out). Right-side splitting must split
    // past left's final cursor and still match all 5 shared keys + emit all
    // 250 right_only keys in strict order.
    let left_keys: Vec<String> = (0..5).map(|i| format!("a/{:04}", i)).collect();
    let mut right_keys = left_keys.clone();
    right_keys.extend((0..250).map(|i| format!("z/{:04}", i)));
    let left_keys = Arc::new(left_keys);
    let right_keys = Arc::new(right_keys);

    let server = MockS3Server::start(move |request, _| {
        let keys = if request.path.starts_with("/left-bucket") {
            &left_keys
        } else {
            // Pace right pages slightly so runtime splitting ticks fire.
            if query(&request, "delimiter").is_none() && query(&request, "max-keys") != Some("1") {
                thread::sleep(Duration::from_millis(25));
            }
            &right_keys
        };
        MockResponse::ok_xml(emulated_list(keys, &request.query))
    });

    let dir = tempfile::tempdir().unwrap();
    let out_dir = dir.path().join("diff-out");
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left-bucket/",
            "s3://right-bucket/",
            "-o",
            out_dir.to_str().unwrap(),
            "-c",
            "8",
            "--max-keys",
            "10",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["equal"], 5, "{}", result["diff"]);
    assert_eq!(result["diff"]["left_only"], 0, "{}", result["diff"]);
    assert_eq!(result["diff"]["changed"], 0, "{}", result["diff"]);
    assert_eq!(result["diff"]["right_only"], 250, "{}", result["diff"]);
    assert!(
        result["stats"]["segments"].as_u64().unwrap() > 1,
        "expected right-side runtime splits, got {}",
        result["stats"]
    );
    let keys: Vec<String> = dataset_strings(&out_dir, "key")
        .into_iter()
        .map(Option::unwrap)
        .collect();
    let statuses: Vec<String> = dataset_strings(&out_dir, "status")
        .into_iter()
        .map(Option::unwrap)
        .collect();
    assert_eq!(keys.len(), 250);
    assert!(
        keys.windows(2).all(|w| w[0] < w[1]),
        "diff rows in key order"
    );
    assert_eq!(keys.first().unwrap(), "z/0000");
    assert_eq!(keys.last().unwrap(), "z/0249");
    assert!(statuses.iter().all(|s| s == "right_only"));
}

#[test]
fn local_mock_checksum_compare_skips_heads_for_disjoint_list_algorithms() {
    // Both sides return same-size objects with different ETags, but ListObjectsV2
    // reports disjoint <ChecksumAlgorithm> values (CRC32 vs SHA256). The engine
    // must skip all HeadObject calls and report every pair as unverified.
    let xml_for = |etag: &str, alg: &str| {
        let mut contents = String::new();
        for i in 0..5 {
            contents.push_str(&format!(
                "<Contents><Key>k{:02}</Key><LastModified>2026-05-01T00:00:00.000Z</LastModified>\
                 <ETag>\"{}\"</ETag><Size>42</Size><StorageClass>STANDARD</StorageClass>\
                 <ChecksumAlgorithm>{}</ChecksumAlgorithm></Contents>",
                i, etag, alg
            ));
        }
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
             <Name>b</Name><Prefix></Prefix><KeyCount>5</KeyCount><MaxKeys>1000</MaxKeys>\
             <IsTruncated>false</IsTruncated>{}</ListBucketResult>",
            contents
        )
    };
    let left_xml = xml_for("11111111111111111111111111111111-2", "CRC32");
    let right_xml = xml_for("22222222222222222222222222222222-3", "SHA256");

    let server = MockS3Server::start(move |request, _| {
        assert_ne!(
            request.method, "HEAD",
            "disjoint ChecksumAlgorithm pairs must not issue HeadObject"
        );
        if request.path.starts_with("/left-bucket") {
            MockResponse::ok_xml(left_xml.clone())
        } else {
            MockResponse::ok_xml(right_xml.clone())
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left-bucket/",
            "s3://right-bucket/",
            "--compare",
            "checksum",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["changed"], 5, "{}", result["diff"]);
    assert_eq!(result["diff"]["unverified"], 5, "{}", result["diff"]);
    assert_eq!(result["stats"]["head_requests"], 0, "{}", result["stats"]);
}

#[test]
fn local_mock_list_versions_parquet_matches_ndjson_for_custom_storage_class_delete_markers_and_zero_md5()
 {
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>v-bucket</Name>
  <Prefix></Prefix>
  <MaxKeys>1000</MaxKeys>
  <IsTruncated>false</IsTruncated>
  <Version>
    <Key>a/custom</Key>
    <VersionId>v-custom</VersionId>
    <IsLatest>true</IsLatest>
    <LastModified>2026-05-01T00:00:00.000Z</LastModified>
    <ETag>&quot;00000000000000000000000000000000&quot;</ETag>
    <Size>123</Size>
    <StorageClass>COLDLINE</StorageClass>
  </Version>
  <DeleteMarker>
    <Key>b/deleted</Key>
    <VersionId>v-del</VersionId>
    <IsLatest>true</IsLatest>
    <LastModified>2026-05-02T00:00:00.000Z</LastModified>
  </DeleteMarker>
</ListVersionsResult>"#;

    let server = MockS3Server::start(move |_request, _| MockResponse::ok_xml(xml.to_string()));
    let dir = tempfile::tempdir().unwrap();
    let parquet_dir = dir.path().join("pq");

    // 1. Write Parquet dataset via `-o DIR`.
    let pq_args = cli(
        &server,
        "list",
        &[
            "s3://v-bucket/",
            "--versions",
            "--no-auto-hints",
            "-o",
            parquet_dir.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&pq_args, dir.path());
    ok_result(code, &stdout, &stderr);

    // 2. Write NDJSON via `-o -`.
    let nd_args = cli(
        &server,
        "list",
        &["s3://v-bucket/", "--versions", "--no-auto-hints", "-o", "-"],
    );
    let (code, stdout, stderr) = run_cli(&nd_args, dir.path());
    let result_line = stderr.lines().last().unwrap_or_default();
    let nd_res: Value = serde_json::from_str(result_line).unwrap();
    assert_eq!(code, 0, "{nd_res}");
    let nd_rows = ndjson_rows(&stdout);
    assert_eq!(nd_rows.len(), 2, "{nd_rows:?}");

    // Read Parquet back and verify exact parity with NDJSON.
    let pq_keys = dataset_strings(&parquet_dir, "key");
    let pq_etags = dataset_etags(&parquet_dir, "");
    let pq_sc = dataset_strings(&parquet_dir, "storage_class");
    let pq_dm: Vec<bool> = dataset_batches(&parquet_dir)
        .iter()
        .flat_map(|b| {
            let arr = b
                .column_by_name("is_delete_marker")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::BooleanArray>()
                .unwrap();
            (0..arr.len()).map(|i| arr.value(i)).collect::<Vec<_>>()
        })
        .collect();

    let custom_idx = pq_keys
        .iter()
        .position(|k| k.as_deref() == Some("a/custom"))
        .unwrap();
    let del_idx = pq_keys
        .iter()
        .position(|k| k.as_deref() == Some("b/deleted"))
        .unwrap();

    assert_eq!(
        pq_etags[custom_idx].as_deref(),
        Some("00000000000000000000000000000000"),
        "all-zero MD5 ETag must survive Parquet roundtrip"
    );
    assert_eq!(
        pq_sc[custom_idx].as_deref(),
        Some("COLDLINE"),
        "custom storage class must not be corrupted into empty string"
    );
    assert!(!pq_dm[custom_idx]);

    assert_eq!(pq_etags[del_idx], None, "DeleteMarker etag must be NULL");
    assert_eq!(
        pq_sc[del_idx], None,
        "DeleteMarker storage_class must be NULL"
    );
    assert!(pq_dm[del_idx]);

    // Compare against NDJSON rows.
    let nd_custom = nd_rows.iter().find(|r| r["key"] == "a/custom").unwrap();
    let nd_del = nd_rows.iter().find(|r| r["key"] == "b/deleted").unwrap();
    assert_eq!(nd_custom["etag"], "00000000000000000000000000000000");
    assert_eq!(nd_custom["storage_class"], "COLDLINE");
    assert!(nd_del["etag"].is_null());
    assert!(nd_del["storage_class"].is_null());
}

#[test]
fn local_mock_check_fails_when_pagination_token_is_missing() {
    // HeadBucket and max-keys=1 succeed, but pagination check returns
    // IsTruncated=true without NextContinuationToken. `check` must fail
    // with `compat.pagination_broken` (exit 3) instead of exiting 0.
    let server = MockS3Server::start(|request, _| {
        if request.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        if query(&request, "max-keys") == Some("3") {
            let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>b</Name><KeyCount>3</KeyCount><MaxKeys>3</MaxKeys><IsTruncated>true</IsTruncated>
  <Contents><Key>k1</Key><LastModified>2026-05-01T00:00:00.000Z</LastModified><ETag>"11111111111111111111111111111111"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>
  <Contents><Key>k2</Key><LastModified>2026-05-01T00:00:00.000Z</LastModified><ETag>"22222222222222222222222222222222"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>
  <Contents><Key>k3</Key><LastModified>2026-05-01T00:00:00.000Z</LastModified><ETag>"33333333333333333333333333333333"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>
</ListBucketResult>"#;
            return MockResponse::ok_xml(xml.to_string());
        }
        MockResponse::ok_xml(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>b</Name><KeyCount>1</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated>
  <Contents><Key>k1</Key><LastModified>2026-05-01T00:00:00.000Z</LastModified><ETag>"11111111111111111111111111111111"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>
</ListBucketResult>"#
                .to_string(),
        )
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "check", &["s3://b"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = failed_result(code, &stdout, &stderr, 3, "compat.pagination_broken");
    assert_eq!(result["check"]["probe"]["overall_status"], "partial");
}

#[test]
fn local_mock_s3_output_fails_on_http_200_namespaced_complete_multipart_error() {
    // End-to-end `-o s3://` test: CompleteMultipartUpload returns HTTP 200 OK
    // with a namespaced `<Error xmlns="...">` XML body. `s3tl` must detect it,
    // fail with exit 5 (`output.write_failed`), and NOT write `_manifest.json`.
    let keys: Vec<String> = (0..2_000).map(|i| format!("src/k{:05}", i)).collect();
    let wrote_result = Arc::new(AtomicBool::new(false));
    let wrote_result_srv = Arc::clone(&wrote_result);
    let server = MockS3Server::start(move |request, _| {
        match request.method.as_str() {
        "GET" => {
            let prefix = query(&request, "prefix").unwrap_or("");
            if prefix.starts_with("src/") {
                MockResponse::ok_xml(emulated_list(&keys, &request.query))
            } else {
                MockResponse::ok_xml(emulated_list(&[], &request.query))
            }
        }
        "POST" if request.query.contains_key("uploads") => MockResponse::ok_xml(
            "<InitiateMultipartUploadResult><Bucket>mock-bucket</Bucket><Key>out/part-00000.parquet</Key>\
             <UploadId>upload-200-err</UploadId></InitiateMultipartUploadResult>"
                .to_string(),
        ),
        "PUT" if request.query.contains_key("partNumber") => {
            let n = query(&request, "partNumber").unwrap_or("1");
            MockResponse::empty_ok().with_header("ETag", &format!("\"p-{n}\""))
        }
        "POST" if request.query.contains_key("uploadId") => MockResponse::ok_xml(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<Error xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Code>InternalError</Code><Message>assembly failed</Message><RequestId>req-200-err</RequestId></Error>"#
                .to_string(),
        ),
        "PUT" => {
            if request.path.ends_with("_manifest.json") {
                wrote_result_srv.store(true, Ordering::SeqCst);
            }
            MockResponse::empty_ok()
        }
        "DELETE" => MockResponse::empty_ok(),
        _ => MockResponse::error(400, "BadRequest", "unexpected"),
    }
    });

    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "-o",
            "s3://mock-bucket/out/",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) = run_cli_with_env(
        &args,
        dir.path(),
        &[
            ("S3TL_UPLOAD_PART_BYTES", "1024"),
            ("S3TL_MAX_ATTEMPTS", "2"),
        ],
    );
    let result = failed_result(code, &stdout, &stderr, 5, "output.write_failed");
    assert!(
        result["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("InternalError"),
        "{result}"
    );
    assert!(
        !wrote_result.load(Ordering::SeqCst),
        "_manifest.json must never be written when CompleteMultipartUpload returns HTTP-200 <Error>"
    );
}

#[test]
fn local_mock_list_midrun_wal_sigkill_resume_is_exact() {
    // True mid-run incremental WAL test for `list -o DIR`:
    // 1. Spawn a real `s3tl list` process with `S3TL_WAL_PART_ROWS=300` over 3,000 keys
    //    across 6 prefixes (exercising multi-segment concurrency + splits).
    // 2. Hold late-prefix pages (`e/`, `f/`) on a gate until the test observes
    //    `_manifest.jsonl` + committed `part-*.parquet` mid-run, then send an actual
    //    `SIGKILL` (`child.kill()`) while the run is in flight!
    // 3. Append a torn JSON tail to `_manifest.jsonl` + drop an orphaned `.part-99999.parquet.tmp`
    //    file, release the gate, run `s3tl list ... --resume`, and verify every key is listed
    //    EXACTLY ONCE.
    let mut keys = Vec::with_capacity(3_000);
    for p in ["a", "b", "c", "d", "e", "f"] {
        for i in 0..500 {
            keys.push(format!("{p}/obj-{i:05}"));
        }
    }
    let expected = sorted(keys.clone());
    let release_tail = Arc::new(AtomicBool::new(false));
    let release_tail_srv = Arc::clone(&release_tail);
    let keys_srv = keys.clone();
    let server = MockS3Server::start(move |request, _| {
        let sa = query(&request, "start-after").unwrap_or("");
        let ct = query(&request, "continuation-token").unwrap_or("");
        if (sa >= "e/" || ct >= "e/") && !release_tail_srv.load(Ordering::Relaxed) {
            for _ in 0..1500 {
                if release_tail_srv.load(Ordering::Relaxed) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        MockResponse::ok_xml(emulated_list(&keys_srv, &request.query))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket",
            "-o",
            out.to_str().unwrap(),
            "-c",
            "4",
            "--max-keys",
            "100",
        ],
    );
    let mut child = mock_command(dir.path(), &[("S3TL_WAL_PART_ROWS", "300")])
        .args(&args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn s3tl list");

    let wal_path = out.join("_checkpoint");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut saw_midrun_wal = false;
    while std::time::Instant::now() < deadline {
        if checkpoint_remaining_starts(&out).is_some() {
            saw_midrun_wal = true;
            break;
        }
        if child.try_wait().unwrap().is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    // Simulate hard crash (SIGKILL) mid-flight — no graceful finish().
    let _ = child.kill();
    let _ = child.wait();
    release_tail.store(true, Ordering::Relaxed);
    assert!(
        saw_midrun_wal,
        "expected mid-run `_checkpoint` commit before listing completed"
    );

    assert!(wal_path.exists(), "_checkpoint must exist after SIGKILL");
    assert!(
        !out.join("_manifest.json").exists(),
        "_manifest.json must not exist after SIGKILL"
    );
    let pre_resume_parts = part_files(&out);
    assert!(
        !pre_resume_parts.is_empty(),
        "at least one Parquet part must already be durably committed mid-run"
    );

    // Inject power-loss artifacts: torn WAL tail + orphaned `.tmp` part.
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&wal_path)
            .unwrap();
        f.write_all(b"\xff\x00\x00\x00\xde\xad\xbe\xef{\"type\":\"commit\",\"torn")
            .unwrap();
    }
    std::fs::write(out.join("._part-a1b2c3d4-99999.parquet.tmp"), b"torn-tmp").unwrap();

    // Resume from the mid-run WAL to completion.
    let mut resume_args = args.clone();
    resume_args.push("--resume".to_string());
    let (code, stdout, stderr) =
        run_cli_with_env(&resume_args, dir.path(), &[("S3TL_WAL_PART_ROWS", "300")]);
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["resume"]["resumed"], true);
    assert!(!wal_path.exists(), "_checkpoint must be removed on success");
    assert!(
        temp_parts(&out).is_empty(),
        "orphaned .tmp parts must be cleaned up on resume"
    );

    let got = dataset_keys(&out);
    assert_eq!(
        got.len(),
        expected.len(),
        "resumed dataset must have exact row count (no duplicates, no holes)"
    );
    assert_eq!(sorted(got), expected);
}

#[test]
fn local_mock_diff_midrun_wal_sigkill_resume_is_exact() {
    // True mid-run incremental WAL test for `diff -o DIR`:
    // Compare two buckets where 1,500 keys differ, rotate every 300 rows, hold
    // the final tail (`>= k/01500`) until `_manifest.jsonl` commits mid-run,
    // `SIGKILL` mid-flight, inject a torn WAL tail, resume with `--resume`, and
    // assert every differing key is written EXACTLY ONCE in sorted key order.
    let left_keys: Vec<String> = (0..2_000).map(|i| format!("k/{i:05}")).collect();
    let mut right_keys: Vec<String> = (0..2_000)
        .filter(|i| i % 4 == 0)
        .map(|i| format!("k/{i:05}"))
        .collect();
    // Also add right-only keys interleaved after `k/` so left_only, right_only,
    // changed, and equal rows are all exercised across the SIGKILL boundary.
    right_keys.extend((0..200).map(|i| format!("k/{i:05}.right")));
    right_keys.sort();

    let render_stable_page = |keys: &[String], q: &BTreeMap<String, String>, is_right: bool| {
        let prefix = q.get("prefix").cloned().unwrap_or_default();
        let delim = q.get("delimiter").cloned().unwrap_or_default();
        let max: usize = q
            .get("max-keys")
            .and_then(|m| m.parse().ok())
            .unwrap_or(1000);
        let after = q
            .get("continuation-token")
            .cloned()
            .or_else(|| q.get("start-after").cloned())
            .unwrap_or_default();
        let mut entries: Vec<(String, bool)> = Vec::new();
        for k in keys
            .iter()
            .filter(|k| k.starts_with(&prefix) && k.as_str() > after.as_str())
        {
            let rest = &k[prefix.len()..];
            let entry = match (!delim.is_empty()).then(|| rest.find(&delim)).flatten() {
                Some(i) => (format!("{}{}", prefix, &rest[..i + delim.len()]), true),
                None => (k.clone(), false),
            };
            if entries.last() != Some(&entry) {
                entries.push(entry);
                if entries.len() > max {
                    break;
                }
            }
        }
        let truncated = entries.len() > max;
        entries.truncate(max);
        let contents: Vec<&str> = entries
            .iter()
            .filter(|e| !e.1)
            .map(|e| e.0.as_str())
            .collect();
        let prefixes: Vec<&str> = entries
            .iter()
            .filter(|e| e.1)
            .map(|e| e.0.as_str())
            .collect();
        let token = truncated.then(|| entries.last().unwrap().0.clone());
        let objects: Vec<ObjectXml> = contents
            .iter()
            .map(|&k| {
                // Stable per-key metadata: keys divisible by 8 are equal across
                // sides; keys with (n % 8 == 4) have a different ETag on right.
                let num: usize = k
                    .strip_prefix("k/")
                    .and_then(|s| s.split('.').next())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                let tag_salt = if is_right && num % 8 == 4 {
                    999_999
                } else {
                    num
                };
                ObjectXml {
                    key: k,
                    size: 100 + (num as u64 % 50),
                    etag: format!("{:032x}", tag_salt),
                    last_modified: "2026-01-01T00:00:00.000Z".to_string(),
                }
            })
            .collect();
        PageXml {
            prefix: &prefix,
            max_keys: max as i32,
            objects,
            common_prefixes: &prefixes,
            truncated,
            next_token: token.as_deref(),
            key_count: true,
            url_encoded: false,
        }
        .render()
    };

    let release_tail = Arc::new(AtomicBool::new(false));
    let release_tail_srv = Arc::clone(&release_tail);
    let server = MockS3Server::start(move |request, _| {
        let sa = query(&request, "start-after").unwrap_or("");
        let ct = query(&request, "continuation-token").unwrap_or("");
        if (sa >= "k/01500" || ct >= "k/01500") && !release_tail_srv.load(Ordering::Relaxed) {
            for _ in 0..1500 {
                if release_tail_srv.load(Ordering::Relaxed) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        let is_right = !request.path.starts_with("/left-bkt");
        let keys = if is_right { &right_keys } else { &left_keys };
        MockResponse::ok_xml(render_stable_page(keys, &request.query, is_right))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left-bkt",
            "s3://right-bkt",
            "-o",
            out.to_str().unwrap(),
            "-c",
            "4",
            "--max-keys",
            "100",
        ],
    );
    let mut child = mock_command(dir.path(), &[("S3TL_WAL_PART_ROWS", "300")])
        .args(&args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn s3tl diff");

    let wal_path = out.join("_checkpoint");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut saw_midrun_wal = false;
    while std::time::Instant::now() < deadline {
        if checkpoint_remaining_starts(&out).is_some() {
            saw_midrun_wal = true;
            break;
        }
        if child.try_wait().unwrap().is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let _ = child.kill();
    let _ = child.wait();
    release_tail.store(true, Ordering::Relaxed);
    assert!(
        saw_midrun_wal,
        "expected mid-run `_checkpoint` commit during diff before completion"
    );

    assert!(wal_path.exists());
    assert!(!part_files(&out).is_empty());

    // Append torn WAL tail to simulate power loss mid-append.
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&wal_path)
            .unwrap();
        f.write_all(b"\xff\x00\x00\x00\xde\xad\xbe\xef{\"type\":\"commit\",\"torn")
            .unwrap();
    }

    let mut resume_args = args.clone();
    resume_args.push("--resume".to_string());
    let (code, stdout, stderr) =
        run_cli_with_env(&resume_args, dir.path(), &[("S3TL_WAL_PART_ROWS", "300")]);
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["resume"]["resumed"], true);
    assert!(!wal_path.exists());
    assert!(temp_parts(&out).is_empty());

    // Compare row-for-row against a clean uninterrupted diff over the same mock buckets.
    let ref_out = dir.path().join("ref_out");
    let ref_args = cli(
        &server,
        "diff",
        &[
            "s3://left-bkt",
            "s3://right-bkt",
            "-o",
            ref_out.to_str().unwrap(),
            "-c",
            "4",
            "--max-keys",
            "100",
        ],
    );
    let (rc, rs, re) = run_cli(&ref_args, dir.path());
    ok_result(rc, &rs, &re);

    assert_eq!(
        dataset_keys(&out),
        dataset_keys(&ref_out),
        "resumed diff dataset must match uninterrupted diff key-for-key in sorted order"
    );
    assert_eq!(
        dataset_strings(&out, "status"),
        dataset_strings(&ref_out, "status"),
        "resumed diff dataset must match uninterrupted diff status-for-status"
    );
}

#[test]
fn local_mock_check_capabilities_report_start_after_and_versions() {
    // 1. Fully compliant endpoint: start-after advances strictly and
    //    ListObjectVersions succeeds.
    let keys: Vec<String> = (0..5).map(|i| format!("cap/k{i}.txt")).collect();
    let keys_srv = keys.clone();
    let full_server = MockS3Server::start(move |request, _| {
        match request.method.as_str() {
        "HEAD" => MockResponse::empty_ok(),
        "GET" if request.query.contains_key("versions") => MockResponse::ok_xml(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>cap-bkt</Name><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated>
  <Version><Key>cap/k0.txt</Key><VersionId>v1</VersionId><IsLatest>true</IsLatest><LastModified>2026-05-01T00:00:00.000Z</LastModified><ETag>"11111111111111111111111111111111"</ETag><Size>10</Size><StorageClass>STANDARD</StorageClass></Version>
</ListVersionsResult>"#
                .to_string(),
        ),
        "GET" => MockResponse::ok_xml(emulated_list(&keys_srv, &request.query)),
        _ => MockResponse::error(405, "MethodNotAllowed", "unexpected"),
    }
    });

    let dir = tempfile::tempdir().unwrap();
    let args = cli(&full_server, "check", &["s3://cap-bkt"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    let caps = &result["check"]["probe"]["capabilities"];
    assert_eq!(caps["start_after"]["status"], "supported", "{}", caps);
    assert_eq!(caps["versions"]["status"], "supported", "{}", caps);

    // 2. Endpoint that denies ListObjectVersions (403) and ignores start-after:
    //    [P2-CHECK-START-AFTER-BROKEN] `check` must surface `overall_status: "partial"`,
    //    `capabilities.start_after.status: "broken"`, and fail with exit 3 (`compat.start_after_broken`).
    let partial_server = MockS3Server::start(|request, _| match request.method.as_str() {
        "HEAD" => MockResponse::empty_ok(),
        "GET" if request.query.contains_key("versions") => {
            MockResponse::error(403, "AccessDenied", "ListBucketVersions denied")
        }
        "GET" => {
            if query(&request, "max-keys") == Some("3") {
                MockResponse::ok_xml(list_bucket_xml(
                    "",
                    3,
                    &["a.txt", "b.txt"],
                    &[],
                    false,
                    None,
                ))
            } else {
                // Ignores start-after and always returns "a.txt".
                MockResponse::ok_xml(list_bucket_xml("", 1, &["a.txt"], &[], false, None))
            }
        }
        _ => MockResponse::error(405, "MethodNotAllowed", "unexpected"),
    });

    let args2 = cli(&partial_server, "check", &["s3://cap-bkt"]);
    let (code2, stdout2, stderr2) = run_cli(&args2, dir.path());
    let result2 = failed_result(code2, &stdout2, &stderr2, 3, "compat.start_after_broken");
    assert_eq!(result2["check"]["probe"]["overall_status"], "partial");
    let caps2 = &result2["check"]["probe"]["capabilities"];
    assert_eq!(caps2["start_after"]["status"], "broken", "{}", caps2);
    assert_eq!(caps2["versions"]["status"], "unsupported", "{}", caps2);
    assert_eq!(caps2["versions"]["s3_error_code"], "AccessDenied");
}

#[test]
fn local_mock_whitespace_endpoint_and_control_char_region_never_panic() {
    let server = MockS3Server::start(|_, _| {
        MockResponse::ok_xml(list_bucket_xml("", 1, &["a.txt"], &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let sv = |xs: &[&str]| -> Vec<String> { xs.iter().map(|s| (*s).to_string()).collect() };

    // 1. Endpoint with leading/trailing spaces: trimmed consistently in dry-run and real run.
    let padded_ep = format!("  {}  ", server.endpoint());
    let (code, stdout, stderr) = run_cli(
        &sv(&[
            "list",
            "s3://mock-bucket",
            "--endpoint-url",
            &padded_ep,
            "--dry-run",
        ]),
        dir.path(),
    );
    assert_eq!(code, 0, "stdout={stdout} stderr={stderr}");
    let plan: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(plan["ok"], true);
    assert_eq!(plan["status"], "planned");
    assert_eq!(plan["source"]["endpoint_url"], server.endpoint());
    assert_eq!(plan["source"]["path_style"], true);

    let (code, stdout, stderr) = run_cli(
        &sv(&["list", "s3://mock-bucket", "--endpoint-url", &padded_ep]),
        dir.path(),
    );
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["stats"]["objects"], 1);
    assert_eq!(res["source"]["endpoint_url"], server.endpoint());

    // 2. Control-char `--region` must fail with exit code 2 (`usage.invalid_region`)
    // in BOTH `--dry-run` and real `list`/`diff`/`check` — never exit 1 (`internal.panic`).
    for args in [
        sv(&[
            "list",
            "s3://mock-bucket",
            "--region",
            "us-east-1\n",
            "--dry-run",
        ]),
        sv(&["list", "s3://mock-bucket", "--region", "us-east-1\n"]),
        sv(&[
            "diff",
            "s3://left-bkt",
            "s3://right-bkt",
            "--region",
            "us-east-1\n",
            "--dry-run",
        ]),
        sv(&["check", "s3://mock-bucket", "--region", "us-east-1\n"]),
    ] {
        let (code, stdout, stderr) = run_cli(&args, dir.path());
        assert_eq!(
            code, 2,
            "args={args:?} must return usage exit 2, got code={code} stdout={stdout} stderr={stderr}"
        );
        let doc: Value = serde_json::from_str(&stdout).unwrap();
        assert_eq!(doc["error"]["code"], "usage.invalid_region");
    }

    // 3. Control-char `AWS_REGION` env var also fails cleanly with exit code 2.
    let (code, stdout, stderr) = run_cli_with_env(
        &sv(&["list", "s3://mock-bucket", "--dry-run"]),
        dir.path(),
        &[("AWS_REGION", "us-east-1\n")],
    );
    assert_eq!(code, 2, "stdout={stdout} stderr={stderr}");
    let doc: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(doc["error"]["code"], "usage.invalid_region");
}

#[test]
fn local_mock_diff_s3_output_commits_cleanly_without_self_abort() {
    // Regression test for v2.1.0 bug where normal completion triggered `g_state.quit()`
    // before `S3Output::commit()` and aborted `-o s3://` with exit code 5.
    let left_keys = vec![
        "a/001".to_string(),
        "a/002".to_string(),
        "b/001".to_string(),
    ];
    let right_keys = vec!["a/001".to_string(), "b/002".to_string()];
    type UploadParts = BTreeMap<i32, Vec<u8>>;
    let stored: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let uploads: Arc<Mutex<BTreeMap<String, UploadParts>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let stored_srv = Arc::clone(&stored);
    let uploads_srv = Arc::clone(&uploads);
    let server = MockS3Server::start(move |request, _| {
        if request.method == "GET"
            && request.query.get("list-type").map(String::as_str) == Some("2")
        {
            if request.path.starts_with("/out-bkt") {
                return MockResponse::ok_xml(list_bucket_xml("", 1, &[], &[], false, None));
            }
            let keys = if request.path.starts_with("/left-bkt") {
                &left_keys
            } else {
                &right_keys
            };
            return MockResponse::ok_xml(emulated_list(keys, &request.query));
        }
        if request.method == "POST" && request.query.contains_key("uploads") {
            let id = format!("u-{}", uploads_srv.lock().unwrap().len() + 1);
            uploads_srv
                .lock()
                .unwrap()
                .insert(id.clone(), BTreeMap::new());
            return MockResponse::ok_xml(format!(
                "<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
            ));
        }
        if request.method == "PUT" {
            if let (Some(id), Some(pn)) = (
                request.query.get("uploadId"),
                request
                    .query
                    .get("partNumber")
                    .and_then(|s| s.parse::<i32>().ok()),
            ) {
                uploads_srv
                    .lock()
                    .unwrap()
                    .entry(id.clone())
                    .or_default()
                    .insert(pn, request.body.clone());
                return MockResponse::empty_ok().with_header("ETag", &format!("\"p-{pn}\""));
            }
            stored_srv
                .lock()
                .unwrap()
                .insert(request.path.clone(), request.body.clone());
            return MockResponse::empty_ok().with_header("ETag", "\"put\"");
        }
        if request.method == "POST" && request.query.contains_key("uploadId") {
            let id = request.query.get("uploadId").unwrap();
            let parts = uploads_srv.lock().unwrap().remove(id).unwrap_or_default();
            let assembled: Vec<u8> = parts.into_values().flatten().collect();
            stored_srv
                .lock()
                .unwrap()
                .insert(request.path.clone(), assembled);
            return MockResponse::ok_xml(
                "<CompleteMultipartUploadResult><ETag>\"done\"</ETag></CompleteMultipartUploadResult>"
                    .to_string(),
            );
        }
        MockResponse::empty_ok()
    });

    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left-bkt",
            "s3://right-bkt",
            "-o",
            "s3://out-bkt/diff-out/",
            "-c",
            "2",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["ok"], true);
    assert!(
        !res["output"]["files"].as_array().unwrap().is_empty(),
        "expected committed S3 parquet part"
    );
    let objects = stored.lock().unwrap();
    assert!(
        objects.contains_key("/out-bkt/diff-out/_manifest.json"),
        "expected _manifest.json to be committed to S3: keys={:?}",
        objects.keys().collect::<Vec<_>>()
    );
}

#[test]
fn local_mock_check_rejects_empty_or_ignored_pagination_token_and_407_proxy() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Endpoint emits `<IsTruncated>true</IsTruncated><NextContinuationToken/>` (empty token).
    let empty_tok_srv = MockS3Server::start(|request, _| {
        if request.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        MockResponse::ok_xml(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <ListBucketResult><Name>b</Name><IsTruncated>true</IsTruncated>\
             <NextContinuationToken/><KeyCount>3</KeyCount>\
             <Contents><Key>a</Key><Size>1</Size><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>\"1\"</ETag></Contents>\
             <Contents><Key>b</Key><Size>1</Size><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>\"2\"</ETag></Contents>\
             <Contents><Key>c</Key><Size>1</Size><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>\"3\"</ETag></Contents>\
             </ListBucketResult>"
                .to_string(),
        )
    });
    let args = cli(&empty_tok_srv, "check", &["s3://mock-bucket"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 3, "stdout={stdout} stderr={stderr}");
    let doc: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(doc["error"]["code"], "compat.pagination_broken");

    // 2. Endpoint ignores `continuation-token` and repeats page 1 keys on page 2.
    let ignored_tok_srv = MockS3Server::start(|request, _| {
        if request.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        MockResponse::ok_xml(list_bucket_xml(
            "",
            3,
            &["k1", "k2", "k3"],
            &[],
            true,
            Some("tok-page-2"),
        ))
    });
    let args = cli(&ignored_tok_srv, "check", &["s3://mock-bucket"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 3, "stdout={stdout} stderr={stderr}");
    let doc: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(doc["error"]["code"], "compat.pagination_broken");

    // 3. Plain HTTP via authenticating proxy returning HTTP 407 must exit 3 (`proxy_config`).
    let proxy_srv = MockS3Server::start(|_, _| MockResponse {
        status: 407,
        reason: "Proxy Authentication Required",
        body: Vec::new(),
        drop_connection: false,
        headers: vec![("Proxy-Authenticate".into(), "Basic realm=\"p\"".into())],
    });
    let args: Vec<String> = [
        "check",
        "s3://mock-bucket",
        "--endpoint-url",
        "http://s3.remote.example:9000",
        "--path-style",
    ]
    .iter()
    .map(|s| (*s).to_string())
    .collect();
    let (code, stdout, stderr) = run_cli_with_env(
        &args,
        dir.path(),
        &[("HTTP_PROXY", &proxy_srv.endpoint()), ("NO_PROXY", "")],
    );
    assert_eq!(code, 3, "stdout={stdout} stderr={stderr}");
    let doc: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(doc["ok"], false);
    assert_eq!(doc["exit_code"], 3);
}

#[test]
fn local_mock_exact_leaf_prefix_scoping_preserves_zero_byte_dir_markers_without_duplicates() {
    // 20 exact top-level leaf prefixes `p00/`..`p19/`, each containing a 0-byte
    // directory marker `pNN/` plus 50 objects `pNN/obj-XX`. Under `-c 10`
    // (structural target 20 <= 20), depth-0 completes immediately and exact
    // leaf-prefix scoping activates: parent stops exclusively before `p01/` and
    // children query `prefix=pNN/` with `start_after=None`, preserving every
    // 0-byte marker with zero duplicates and zero boundary overshoot.
    let mut keys = Vec::new();
    for p in 0..20usize {
        keys.push(format!("p{p:02}/"));
        for k in 0..50usize {
            keys.push(format!("p{p:02}/obj-{k:03}"));
        }
    }
    let expected = sorted(keys.clone());
    let keys_srv = expected.clone();
    let scoped_requests = Arc::new(AtomicUsize::new(0));
    let scoped_srv = Arc::clone(&scoped_requests);
    let probe_seen = Arc::new(AtomicBool::new(false));
    let probe_srv = Arc::clone(&probe_seen);
    let server = MockS3Server::start(move |request, _| {
        let p = query(&request, "prefix").unwrap_or("");
        let sa = query(&request, "start-after");
        let delim = query(&request, "delimiter");
        if delim == Some("/") && p.is_empty() {
            probe_srv.store(true, Ordering::Release);
        } else if delim.is_none() && p.is_empty() {
            // Let the root delimiter probe reach the reactor before segment 0
            // finishes `p00/`, preventing a fast runner from completing the
            // tiny mock bucket in one unsplit chain before discovery arrives.
            for _ in 0..200 {
                if probe_srv.load(Ordering::Acquire) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            std::thread::sleep(Duration::from_millis(20));
        } else if delim.is_none() && p.starts_with('p') && p.ends_with('/') && sa.is_none() {
            scoped_srv.fetch_add(1, Ordering::Relaxed);
        }
        MockResponse::ok_xml(emulated_list(&keys_srv, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://leaf/",
            "-o",
            out.to_str().unwrap(),
            "-c",
            "10",
            "--max-keys",
            "20",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["stats"]["objects"], expected.len() as u64);

    let got = dataset_keys(&out);
    assert_eq!(got, expected);
    assert!(
        scoped_requests.load(Ordering::Relaxed) >= 18,
        "expected exact leaf-prefix scoped child requests, got {}",
        scoped_requests.load(Ordering::Relaxed)
    );
}

#[test]
fn local_mock_check_dry_run_is_strictly_offline_and_dotted_bucket_reports_path_style() {
    let server = MockS3Server::start(|_, _| MockResponse::error(500, "Unexpected", "no network"));
    let dir = tempfile::tempdir().unwrap();

    // 1. `check --dry-run` with a bucket URL must not make any network call.
    let args = cli(&server, "check", &["s3://offline-bucket/p/", "--dry-run"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 0, "stderr={stderr}");
    let result: Value = serde_json::from_str(&stdout).expect("valid JSON");
    assert_eq!(result["ok"], true);
    assert_eq!(result["status"], "planned");
    assert_eq!(result["command"], "check");
    assert_eq!(result["source"]["bucket"], "offline-bucket");
    assert!(result["check"].is_object());
    assert!(result["check"]["probe"].is_null());
    assert_eq!(
        server.requests().len(),
        0,
        "check --dry-run must not contact the S3 endpoint"
    );

    // 2. Dotted bucket over HTTPS must report `path_style: true` in `source` and `check`.
    let https_args = vec![
        "check".to_string(),
        "s3://my.dotted.bucket/data/".to_string(),
        "--endpoint-url".to_string(),
        "https://s3.example.com".to_string(),
        "--region".to_string(),
        "us-east-1".to_string(),
        "--dry-run".to_string(),
    ];
    let (code2, stdout2, stderr2) = run_cli(&https_args, dir.path());
    assert_eq!(code2, 0, "stderr={stderr2}");
    let result2: Value = serde_json::from_str(&stdout2).expect("valid JSON");
    assert_eq!(result2["ok"], true);
    assert_eq!(result2["status"], "planned");
    assert_eq!(result2["source"]["path_style"], true);
    assert_eq!(result2["check"]["path_style"], true);

    // 3. `check` early failure preserves `source` and full `check` report skeleton.
    let bad_args = vec![
        "check".to_string(),
        "s3://bad-ep-bucket/".to_string(),
        "--endpoint-url".to_string(),
        "ftp://invalid.example".to_string(),
    ];
    let (code3, stdout3, _stderr3) = run_cli(&bad_args, dir.path());
    assert_eq!(code3, 2);
    let result3: Value = serde_json::from_str(&stdout3).expect("valid error JSON");
    assert_eq!(result3["command"], "check");
    assert_eq!(result3["error"]["code"], "usage.invalid_endpoint");
    assert_eq!(result3["source"]["bucket"], "bad-ep-bucket");
    assert!(
        result3["check"].is_object(),
        "check early error must preserve check report skeleton: {result3}"
    );
}

#[test]
fn local_mock_diff_resume_rejects_finished_list_dataset() {
    let keys = sorted((0..30).map(|i| format!("k-{i:04}")).collect());
    let keys_srv = keys.clone();
    let server = MockS3Server::start(move |request, _| {
        MockResponse::ok_xml(emulated_list(&keys_srv, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("ds");

    // Finish a `list` dataset first.
    let list_args = cli(&server, "list", &["s3://bkt/", "-o", out.to_str().unwrap()]);
    let (code, stdout, stderr) = run_cli(&list_args, dir.path());
    let _ = ok_result(code, &stdout, &stderr);

    // Running `diff --resume` against the finished `list` dataset must fail with
    // `usage.no_checkpoint` (exit 2), never falsely replay the `list` result.
    let diff_args = cli(
        &server,
        "diff",
        &[
            "s3://bkt/",
            "s3://bkt/",
            "-o",
            out.to_str().unwrap(),
            "--resume",
        ],
    );
    let (code2, stdout2, _stderr2) = run_cli(&diff_args, dir.path());
    assert_eq!(code2, 2, "stdout={stdout2}");
    let result2: Value = serde_json::from_str(&stdout2).expect("valid error JSON");
    assert_eq!(result2["error"]["code"], "usage.checkpoint_mismatch");
}

#[test]
fn local_mock_diff_disjoint_flat_key_spans_cover_both_sides() {
    let left_keys = sorted((0..400).map(|i| format!("a-{i:06}")).collect());
    let right_keys = sorted((0..400).map(|i| format!("z-{i:06}")).collect());
    let left_srv = left_keys.clone();
    let right_srv = right_keys.clone();
    let server = MockS3Server::start(move |request, _| {
        let bucket = request
            .path
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("");
        let keys = if bucket == "left" {
            &left_srv
        } else {
            &right_srv
        };
        MockResponse::ok_xml(emulated_list(keys, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("diff-out");
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "-o",
            out.to_str().unwrap(),
            "--max-keys",
            "25",
            "-c",
            "8",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["left_only"], 400);
    assert_eq!(result["diff"]["right_only"], 400);
    assert_eq!(result["diff"]["changed"], 0);
    assert_eq!(result["diff"]["equal"], 0);
    assert_eq!(result["output"]["rows"], 800);
    let got = dataset_keys(&out);
    let mut expected = left_keys;
    expected.extend(right_keys);
    assert_eq!(got, expected);
}

#[test]
fn local_mock_verbose_logs_include_millisecond_timestamps() {
    let server = MockS3Server::start(|_request, _| {
        MockResponse::ok_xml(list_bucket_xml("", 1000, &["a.txt"], &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "list", &["s3://mock-bucket/", "-v"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let _ = ok_result(code, &stdout, &stderr);
    // env_logger `humantime` must format `[YYYY-MM-DDTHH:MM:SS.mmmZ ...` timestamps.
    assert!(
        stderr.contains("T") && stderr.contains("Z INFO"),
        "expected millisecond ISO timestamp in -v stderr, got:\n{stderr}"
    );
}

#[test]
fn local_mock_http_400_and_405_classify_as_setup_errors_exit_3() {
    let server_400 = MockS3Server::start(|_request, _| {
        MockResponse::error(400, "InvalidArgument", "Invalid max-keys argument")
    });
    let dir = tempfile::tempdir().unwrap();
    let args_400 = cli(
        &server_400,
        "list",
        &["s3://mock-bucket/", "--no-auto-hints"],
    );
    let (code, stdout, stderr) = run_cli(&args_400, dir.path());
    let res_400 = failed_result(code, &stdout, &stderr, 3, "endpoint.bad_request");
    assert_eq!(res_400["error"]["retryable"], false);

    let server_405 = MockS3Server::start(|_request, _| {
        MockResponse::error(405, "MethodNotAllowed", "Method Not Allowed")
    });
    let args_405 = cli(
        &server_405,
        "list",
        &["s3://mock-bucket/", "--no-auto-hints"],
    );
    let (code2, stdout2, stderr2) = run_cli(&args_405, dir.path());
    let res_405 = failed_result(code2, &stdout2, &stderr2, 3, "endpoint.unsupported");
    assert_eq!(res_405["error"]["retryable"], false);
}

#[test]
fn local_mock_check_prioritizes_list_throttled_over_head_403() {
    let server = MockS3Server::start(|request, _| {
        if request.method == "HEAD" {
            return MockResponse::error(403, "AccessDenied", "HeadBucket forbidden");
        }
        MockResponse::error(429, "TooManyRequests", "Rate exceeded")
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "check", &["s3://mock-bucket/"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = failed_result(code, &stdout, &stderr, 4, "net.throttled");
    assert_eq!(res["error"]["retryable"], true);
}

#[test]
fn local_mock_short_flag_cluster_vo_dash_routes_usage_error_to_stderr() {
    let dir = tempfile::tempdir().unwrap();
    let args: Vec<String> = ["list", "s3://mock-bucket/", "-vo", "-", "--bogus-flag"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    assert_eq!(code, 2, "stdout={stdout}\nstderr={stderr}");
    assert!(
        stdout.trim().is_empty(),
        "stdout must stay empty on `-vo -` usage error, got: {stdout}"
    );
    let last_line = stderr.lines().last().unwrap_or("");
    let res: Value = serde_json::from_str(last_line).expect("last line of stderr must be JSON");
    assert_eq!(res["command"], "list");
    assert_eq!(res["exit_code"], 2);
    assert_eq!(res["error"]["code"], "usage.invalid_argument");
}

#[test]
fn local_mock_diff_skewed_secondary_tail_partitions_and_covers_all_keys() {
    let left_keys = sorted((0..120).map(|i| format!("obj-{i:06}")).collect());
    let right_keys = sorted((0..600).map(|i| format!("obj-{i:06}")).collect());
    let left_srv = left_keys.clone();
    let right_srv = right_keys.clone();
    let server = MockS3Server::start(move |request, _| {
        let bucket = request
            .path
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("");
        let keys = if bucket == "left" {
            &left_srv
        } else {
            &right_srv
        };
        MockResponse::ok_xml(emulated_list(keys, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("diff-skewed");
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "-o",
            out.to_str().unwrap(),
            "--max-keys",
            "25",
            "-c",
            "8",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["left_only"], 0);
    assert_eq!(result["diff"]["right_only"], 480);
    assert_eq!(result["diff"]["changed"], 0);
    assert_eq!(result["diff"]["equal"], 120);
    assert_eq!(result["output"]["rows"], 480);
    let got = dataset_keys(&out);
    let expected: Vec<String> = (120..600).map(|i| format!("obj-{i:06}")).collect();
    assert_eq!(got, expected);
}

#[test]
fn local_mock_connect_failure_redacts_endpoint_password() {
    // Bind and immediately drop a loopback listener to obtain a guaranteed closed port.
    let closed_port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let secret = "SuperSecretEndpointPass9876";
    let ep = format!("http://alice:{secret}@127.0.0.1:{closed_port}");
    let dir = tempfile::tempdir().unwrap();
    let args: Vec<String> = [
        "list",
        "s3://mock-bucket/",
        "--endpoint-url",
        &ep,
        "--region",
        "us-east-1",
        "--path-style",
        "--no-auto-hints",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let (code, stdout, stderr) = run_cli_with_env(&args, dir.path(), &[("S3TL_MAX_ATTEMPTS", "1")]);
    assert_eq!(code, 3, "stdout={stdout}\nstderr={stderr}");
    assert!(
        !stdout.contains(secret) && !stderr.contains(secret),
        "endpoint password leaked!\nstdout={stdout}\nstderr={stderr}"
    );
    let res = result_of(&stdout);
    assert_eq!(res["error"]["code"], "endpoint.unreachable");
    assert!(
        res["error"]["message"]
            .as_str()
            .unwrap()
            .contains("<redacted>@"),
        "expected redacted URL in connect error: {res}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn local_mock_stdout_write_failure_exits_5_without_panic() {
    let keys = sorted(vec!["a/1".into(), "a/2".into()]);
    let server = MockS3Server::start(move |request, _| {
        MockResponse::ok_xml(emulated_list(&keys, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "list", &["s3://mock-bucket/", "--no-auto-hints"]);
    let dev_full = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .expect("open /dev/full");
    let output = mock_command(dir.path(), &[])
        .args(&args)
        .stdout(std::process::Stdio::from(dev_full))
        .output()
        .expect("run s3tl with stdout=/dev/full");
    let code = output.status.code().unwrap_or(-1);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        code, 5,
        "expected exit 5 (output error), got {code}, stderr={stderr}"
    );
    assert!(
        !stderr.contains("panicked"),
        "stdout write failure must not panic: {stderr}"
    );
}

#[cfg(unix)]
#[test]
fn local_mock_stdout_broken_pipe_cancels_remaining_listing_requests() {
    use std::io::{BufRead, BufReader};

    // 40 pages (40,000 keys, 1,000/page) with a small per-page delay so a
    // single-line pipe consumer (`| head -n 1`) triggers BrokenPipe well before
    // the bucket could be drained.
    let keys = sorted((0..40_000).map(|i| format!("k/{i:06}")).collect());
    let req_count = Arc::new(AtomicUsize::new(0));
    let req_count_srv = Arc::clone(&req_count);
    let server = MockS3Server::start(move |request, _| {
        let n = req_count_srv.fetch_add(1, Ordering::SeqCst);
        if n >= 1 {
            std::thread::sleep(Duration::from_millis(15));
        }
        MockResponse::ok_xml(emulated_list(&keys, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket/", "-o", "-", "--no-auto-hints", "-c", "1"],
    );
    let mut child = mock_command(dir.path(), &[])
        .args(&args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn s3tl list -o -");

    let stdout = child.stdout.take().expect("piped stdout");
    let mut reader = BufReader::new(stdout);
    let mut first_line = String::new();
    let n = reader.read_line(&mut first_line).expect("read first line");
    assert!(n > 0, "expected at least one NDJSON row on stdout");
    let row: Value = serde_json::from_str(first_line.trim()).expect("valid NDJSON row");
    assert_eq!(row["key"], "k/000000");

    // Simulate `| head -n 1`: close stdout read end immediately after line 1.
    drop(reader);

    let output = child.wait_with_output().expect("wait s3tl");
    let code = output.status.code().unwrap_or(-1);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(code, 5, "expected exit 5 on BrokenPipe, stderr={stderr}");
    assert!(
        !stderr.contains("panicked"),
        "BrokenPipe must not panic: {stderr}"
    );
    let total_reqs = req_count.load(Ordering::SeqCst);
    assert!(
        total_reqs <= 6,
        "BrokenPipe should cancel remaining listing pages immediately (got {total_reqs} HTTP requests out of 40 pages)"
    );
}

#[cfg(unix)]
#[test]
fn local_mock_trace_path_rejects_stdout_aliases_and_symlinks() {
    let server = MockS3Server::start(|_, _| {
        MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let link_path = dir.path().join("stdout-link.jsonl");
    std::os::unix::fs::symlink("/dev/stdout", &link_path).unwrap();

    for bad_trace in ["/dev//stdout", link_path.to_str().unwrap()] {
        let args = cli(
            &server,
            "list",
            &["s3://mock-bucket/", "--trace", bad_trace, "--no-auto-hints"],
        );
        let (code, stdout, stderr) = run_cli(&args, dir.path());
        let res = failed_result(code, &stdout, &stderr, 2, "usage.invalid_trace");
        assert_eq!(res["ok"], false);
    }
    assert!(
        server.requests().is_empty(),
        "rejected --trace paths must fail before issuing any S3 request"
    );
}

#[test]
fn local_mock_versions_returning_list_bucket_result_fails_fast_unsupported() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_srv = Arc::clone(&calls);
    let server = MockS3Server::start(move |_, _| {
        calls_srv.fetch_add(1, Ordering::SeqCst);
        // Server ignores `?versions` and responds with HTTP 200 ListBucketResult.
        MockResponse::ok_xml(list_bucket_xml("", 1000, &["k1"], &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket/", "--versions", "--no-auto-hints"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = failed_result(code, &stdout, &stderr, 3, "endpoint.unsupported");
    assert_eq!(res["error"]["retryable"], false);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "unsupported --versions response must fail fast without retrying"
    );
}

#[test]
fn local_mock_check_classifies_invalid_bucket_name_and_pagination_probes() {
    let find_pagination_test = |res: &Value| -> Value {
        res["check"]["probe"]["tests"]
            .as_array()
            .expect("probe tests array")
            .iter()
            .find(|t| t["test"] == "ListObjectsV2 pagination check")
            .expect("pagination check entry")
            .clone()
    };

    // 1. InvalidBucketName -> config.no_such_bucket
    let bad_server = MockS3Server::start(|_, _| {
        MockResponse::error(
            400,
            "InvalidBucketName",
            "The specified bucket is not valid.",
        )
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&bad_server, "check", &["s3://mock-bucket/"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = failed_result(code, &stdout, &stderr, 3, "config.no_such_bucket");
    assert_eq!(res["error"]["retryable"], false);

    // 2. Bucket with exact 3 objects -> pagination cannot be exercised -> "skipped" (not "ok")
    let exact3 = sorted(vec!["a".into(), "b".into(), "c".into()]);
    let exact3_server = MockS3Server::start(move |request, _| {
        if request.method == "HEAD" {
            return MockResponse::ok_xml(String::new());
        }
        MockResponse::ok_xml(emulated_list(&exact3, &request.query))
    });
    let args = cli(&exact3_server, "check", &["s3://mock-bucket/"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    let pag = find_pagination_test(&res);
    assert_eq!(
        pag["status"], "skipped",
        "exact 3 objects never tests page 2 and must report skipped: {res}"
    );

    // 3. Broken endpoint that ignores max-keys=3 and returns 5 objects untruncated -> error!
    let broken_server = MockS3Server::start(|request, _| {
        if request.method == "HEAD" {
            return MockResponse::ok_xml(String::new());
        }
        MockResponse::ok_xml(list_bucket_xml(
            "",
            3,
            &["k1", "k2", "k3", "k4", "k5"],
            &[],
            false,
            None,
        ))
    });
    let args = cli(&broken_server, "check", &["s3://mock-bucket/"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = failed_result(code, &stdout, &stderr, 3, "compat.pagination_broken");
    let pag = find_pagination_test(&res);
    assert_eq!(pag["status"], "error");
}

#[test]
fn local_mock_blank_aws_region_and_blackhole_imds_resolve_fast() {
    // Open a TCP listener that accepts and stalls forever (blackhole IMDS).
    let blackhole = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let bh_port = blackhole.local_addr().unwrap().port();
    let _bh_thread = std::thread::spawn(move || {
        let mut held = Vec::new();
        while let Ok((stream, _)) = blackhole.accept() {
            held.push(stream);
        }
    });

    let keys = sorted(vec!["k1".into(), "k2".into()]);
    let server = MockS3Server::start(move |request, _| {
        MockResponse::ok_xml(emulated_list(&keys, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let ep = server.endpoint();
    let args: Vec<String> = [
        "list",
        "s3://mock-bucket/",
        "--endpoint-url",
        &ep,
        "--path-style",
        "--no-auto-hints",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let imds_url = format!("http://127.0.0.1:{bh_port}");
    let started = std::time::Instant::now();
    let (code, stdout, stderr) = run_cli_with_env(
        &args,
        dir.path(),
        &[
            ("AWS_REGION", "   "),
            ("AWS_DEFAULT_REGION", "eu-west-1"),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", &imds_url),
        ],
    );
    let elapsed = started.elapsed();
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(
        res["source"]["region"], "eu-west-1",
        "blank AWS_REGION must fall through to AWS_DEFAULT_REGION: {res}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "explicit/local region must never stall on IMDS (took {:?})",
        elapsed
    );
}

#[test]
fn local_mock_resume_reports_cumulative_stats_and_diff_counts() {
    // List --resume cumulative stats: 6 keys, max-keys=2, fail subsequent pages in Run 1.
    let keys = sorted((0..6).map(|i| format!("k{i:02}")).collect());
    let fail_enabled = Arc::new(AtomicBool::new(true));
    let fail_srv = Arc::clone(&fail_enabled);
    let keys_srv = keys.clone();
    let server = MockS3Server::start(move |request, _| {
        let is_subsequent = request.query.contains_key("continuation-token")
            || request.query.contains_key("start-after");
        if is_subsequent && fail_srv.load(Ordering::SeqCst) {
            return MockResponse::error(500, "InternalError", "injected failure");
        }
        MockResponse::ok_xml(emulated_list(&keys_srv, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("list-cum");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/",
            "-o",
            out.to_str().unwrap(),
            "--max-keys",
            "2",
            "--no-auto-hints",
        ],
    );
    let (code1, stdout1, stderr1) =
        run_cli_with_env(&args, dir.path(), &[("S3TL_MAX_ATTEMPTS", "1")]);
    assert_ne!(code1, 0, "stdout1={stdout1}\nstderr1={stderr1}");
    assert!(checkpoint_path(&out).exists());

    fail_enabled.store(false, Ordering::SeqCst);
    let mut resume_args = args.clone();
    resume_args.push("--resume".into());
    let (code2, stdout2, stderr2) = run_cli(&resume_args, dir.path());
    let res2 = ok_result(code2, &stdout2, &stderr2);
    assert_eq!(
        res2["stats"]["objects"], 6,
        "resumed list stats.objects must be cumulative across runs: {res2}"
    );
    assert_eq!(
        res2["output"]["rows"], 6,
        "output.rows is cumulative across committed chunks: {res2}"
    );
    assert_eq!(dataset_keys(&out), keys);
    let stored: Value =
        serde_json::from_slice(&std::fs::read(out.join("_manifest.json")).unwrap()).unwrap();
    assert_eq!(stored["stats"]["objects"], 6);
}

#[test]
fn local_mock_sparse_diff_interrupted_saves_progress_checkpoint() {
    // 10,000 identical keys across left and right (0 diffs), with right failing
    // after 9,000 keys (well past the 4,096 equal-key progress marker interval)
    // so the run fails mid-way with 0 differing rows written while still
    // persisting a resumable checkpoint.
    let all_keys = sorted((0..10_000).map(|i| format!("eq-{i:06}")).collect());
    let left_keys = all_keys.clone();
    let right_keys = all_keys.clone();
    let server = MockS3Server::start(move |request, _| {
        let bucket = request
            .path
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("");
        if bucket == "right" {
            let sa = request
                .query
                .get("start-after")
                .or_else(|| request.query.get("continuation-token"))
                .map(String::as_str)
                .unwrap_or("");
            if sa >= "eq-008900" {
                return MockResponse::error(500, "InternalError", "injected late failure");
            }
            return MockResponse::ok_xml(emulated_list(&right_keys, &request.query));
        }
        MockResponse::ok_xml(emulated_list(&left_keys, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("sparse-diff");
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "-o",
            out.to_str().unwrap(),
            "--max-keys",
            "500",
            "--no-auto-hints",
            "-c",
            "1",
        ],
    );
    let (code, stdout, stderr) = run_cli_with_env(&args, dir.path(), &[("S3TL_MAX_ATTEMPTS", "1")]);
    assert_ne!(code, 0, "stdout={stdout}\nstderr={stderr}");
    assert!(
        checkpoint_path(&out).exists(),
        "sparse 0-diff run interrupted after >4,096 equal keys must leave a checkpoint"
    );
    let res = result_of(&stdout);
    assert_eq!(res["resume"]["remaining_ranges"], 1);
}

#[test]
fn local_mock_s3_output_rotates_multi_part_objects_for_list_and_diff() {
    let store = Arc::new(Mutex::new(MockStore::default()));
    let server = store_server(Arc::clone(&store), source_keys(), false);
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "-o",
            "s3://mock-bucket/out/rot-list",
            "--max-keys",
            "10",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) =
        run_cli_with_env(&args, dir.path(), &[("S3TL_S3_PART_ROWS", "15")]);
    let res = ok_result(code, &stdout, &stderr);
    let files = res["output"]["files"].as_array().unwrap();
    assert!(
        files.len() >= 2,
        "expected S3 output to rotate into multiple part objects, got: {files:?}"
    );
    assert_eq!(res["output"]["rows"], 50);
    let mut keys = Vec::new();
    {
        let st = store.lock().unwrap();
        for (name, body) in &st.objects {
            if name.starts_with("out/rot-list/part-") && name.ends_with(".parquet") {
                keys.extend(parquet_keys(body));
            }
        }
    }
    keys.sort();
    assert_eq!(keys, source_keys());
}

#[test]
fn local_mock_wide_hex_prefixes_discover_fast_and_cover_all_keys() {
    // 2,048 hex top-level prefixes (`0000/`..`07ff/`), 1 object each:
    // Page 1 returns 1,000 CommonPrefixes (`0000/`..`03e7/`, truncated=true),
    // triggering the Page-1 wide RunScale fast path instead of walking 8 root pages.
    let keys = sorted((0..2048u32).map(|i| format!("{i:04x}/obj.bin")).collect());
    let keys_srv = keys.clone();
    let root_delim_pages = Arc::new(AtomicUsize::new(0));
    let root_delim_srv = Arc::clone(&root_delim_pages);
    let server = MockS3Server::start(move |request, _| {
        if request.query.get("delimiter").map(String::as_str) == Some("/")
            && request
                .query
                .get("prefix")
                .map(String::as_str)
                .unwrap_or("")
                .is_empty()
        {
            root_delim_srv.fetch_add(1, Ordering::SeqCst);
        }
        MockResponse::ok_xml(emulated_list(&keys_srv, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("hex-out");
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket/", "-o", out.to_str().unwrap(), "-c", "16"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["stats"]["objects"], 2048);
    assert_eq!(dataset_keys(&out), keys);
    assert_eq!(
        root_delim_pages.load(Ordering::SeqCst),
        1,
        "wide hex prefix root discovery must stop at Page 1 instead of paging sequentially"
    );
}

#[test]
fn local_mock_diff_unreachable_right_side_fails_fast_as_unreachable() {
    // Left side is a healthy local mock server (answers immediately); right side
    // points to a closed loopback port. Even though left answered on shared
    // `g_state`, right's initial connect error must fail fast as
    // `endpoint.unreachable` (exit 3), not retry as a generic client error.
    let left_keys = sorted((0..50u32).map(|i| format!("k{i:04}")).collect());
    let left_srv = MockS3Server::start(move |request, _| {
        MockResponse::ok_xml(emulated_list(&left_keys, &request.query))
    });
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_port = closed.local_addr().unwrap().port();
    drop(closed);

    let dir = tempfile::tempdir().unwrap();
    let args = strings(&[
        "diff",
        "s3://left-bucket/",
        "s3://right-bucket/",
        "--endpoint-url",
        &left_srv.endpoint(),
        "--target-endpoint-url",
        &format!("http://127.0.0.1:{dead_port}"),
        "--region",
        "us-east-1",
        "--path-style",
        "--no-auto-hints",
    ]);
    let started = std::time::Instant::now();
    let (code, stdout, stderr) = run_cli_with_env(&args, dir.path(), &[]);
    let elapsed = started.elapsed();
    failed_result(code, &stdout, &stderr, 3, "endpoint.unreachable");
    assert!(
        elapsed < Duration::from_secs(10),
        "unreachable right side must fail fast instead of retrying, took {elapsed:?}"
    );
}

#[test]
fn local_mock_versions_self_closing_list_bucket_result_fails_fast_unsupported() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_srv = Arc::clone(&calls);
    let server = MockS3Server::start(move |_, _| {
        calls_srv.fetch_add(1, Ordering::SeqCst);
        MockResponse::ok_xml(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"/>"
                .to_string(),
        )
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket/", "--versions", "--no-auto-hints"],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    failed_result(code, &stdout, &stderr, 3, "endpoint.unsupported");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "self-closing unexpected root element must fail fast on first attempt"
    );
}

#[test]
fn local_mock_list_delimiter_midrun_wal_preserves_folder_counts() {
    // 10 root objects + 20 folder prefixes (`d00/`..`d19/`), max-keys=5 so we
    // get 6 pages. Inject a fatal 503 on the 4th page (after 15 rows have
    // triggered a mid-run WAL rotation with S3TL_WAL_PART_ROWS=10), then
    // `--resume` and verify cumulative `objects == 10` and `folders == 20`.
    let mut keys: Vec<String> = (0..10u32).map(|i| format!("a-file-{i:02}.txt")).collect();
    for i in 0..20u32 {
        keys.push(format!("d{i:02}/inside.bin"));
    }
    keys.sort();
    let reqs = Arc::new(AtomicUsize::new(0));
    let reqs_srv = Arc::clone(&reqs);
    let fail_run1 = Arc::new(AtomicBool::new(true));
    let fail_srv = Arc::clone(&fail_run1);
    let keys_srv = keys.clone();
    let server = MockS3Server::start(move |request, _| {
        let n = reqs_srv.fetch_add(1, Ordering::SeqCst) + 1;
        if n >= 4 && fail_srv.load(Ordering::SeqCst) {
            return MockResponse::error(503, "SlowDown", "injected mid-run failure");
        }
        MockResponse::ok_xml(emulated_list(&keys_srv, &request.query))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("delim-wal");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/",
            "--delimiter",
            "/",
            "--max-keys",
            "5",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let env = [
        ("S3TL_WAL_PART_ROWS", "10"),
        ("S3TL_MAX_ATTEMPTS", "1"),
        ("S3TL_BACKOFF_SECS", "0"),
    ];
    let (code1, stdout1, stderr1) = run_cli_with_env(&args, dir.path(), &env);
    failed_result(code1, &stdout1, &stderr1, 4, "net.throttled");
    fail_run1.store(false, Ordering::SeqCst);

    let mut resume_args = args.clone();
    resume_args.push("--resume".to_string());
    let (code2, stdout2, stderr2) = run_cli_with_env(&resume_args, dir.path(), &env);
    let res = ok_result(code2, &stdout2, &stderr2);
    assert_eq!(
        res["stats"]["objects"], 10,
        "delimiter mid-run WAL resume must keep exact object count: {res}"
    );
    assert_eq!(
        res["stats"]["folders"], 20,
        "delimiter mid-run WAL resume must keep exact folder count: {res}"
    );
}

#[test]
fn local_mock_diff_checksum_resume_all_verified_equal_no_dupes_and_preserves_equal() {
    // Keys `k0000`..`k1499` (1,500 keys):
    // - 0000..0099 (100): equal by ETag directly
    // - 0100..1199 (1,100): differing ETag, HeadObject CRC32C matches -> verified_equal!
    //   Exceeds `DIFF_RANGE_FLUSH_ROWS = 1024`, so an ENTIRE batch settles to
    //   `n == 0` (all verified_equal) and must still advance `DiffProgress`.
    // - 1200..1249 (50): left-only
    // - 1250..1499 (250): equal by ETag directly
    // Fail right side on `after >= "k1350"` during run 1 (after the all-verified-equal
    // batch + left-only keys have been flushed and committed), then `--resume`
    // finishes and asserts zero duplicate rows and exact `equal` / `verified_equal`.
    let left_keys: Vec<String> = (0..1500u32).map(|i| format!("k{i:04}")).collect();
    let right_keys: Vec<String> = (0..1500u32)
        .filter(|i| !(1200..1250).contains(i))
        .map(|i| format!("k{i:04}"))
        .collect();
    let fail_run1 = Arc::new(AtomicBool::new(true));
    let fail_srv = Arc::clone(&fail_run1);
    let head_done = Arc::new(AtomicUsize::new(0));
    let head_srv = Arc::clone(&head_done);

    let server = MockS3Server::start(move |request, _| {
        let is_right = request.path.starts_with("/right");
        if request.method == "HEAD" {
            let key = request.path.rsplit('/').next().unwrap_or("");
            let idx: u32 = key
                .strip_prefix('k')
                .and_then(|s| s.parse().ok())
                .unwrap_or(9999);
            let mut headers = Vec::new();
            if (100..1200).contains(&idx) {
                headers.push(("x-amz-checksum-crc32c".to_string(), "AAAAAA==".to_string()));
                headers.push(("x-amz-checksum-type".to_string(), "FULL_OBJECT".to_string()));
            }
            head_srv.fetch_add(1, Ordering::SeqCst);
            return MockResponse {
                status: 200,
                reason: "OK",
                headers,
                body: Vec::new(),
                drop_connection: false,
            };
        }
        let max_keys: usize = request
            .query
            .get("max-keys")
            .and_then(|s| s.parse().ok())
            .unwrap_or(1000);
        let after = request
            .query
            .get("continuation-token")
            .or_else(|| request.query.get("start-after"))
            .map(String::as_str)
            .unwrap_or("");
        if is_right && after >= "k1350" && fail_srv.load(Ordering::SeqCst) {
            // Wait until the first 1,024-row all-verified-equal batch (2,048 HEADs)
            // has completed and settled in the writer before injecting the failure.
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while head_srv.load(Ordering::SeqCst) < 2048 && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
            std::thread::sleep(Duration::from_millis(120));
            return MockResponse::error(503, "SlowDown", "injected mid-diff failure");
        }
        let keys = if is_right { &right_keys } else { &left_keys };
        let start = keys.partition_point(|k| k.as_str() <= after);
        let end = (start + max_keys).min(keys.len());
        let page = &keys[start..end];
        let truncated = end < keys.len();
        let next_tok = truncated.then(|| page.last().unwrap().as_str());
        let mut xml = String::from(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        );
        xml.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
        xml.push_str(&format!("<KeyCount>{}</KeyCount>", page.len()));
        if let Some(t) = next_tok {
            xml.push_str(&format!(
                "<NextContinuationToken>{t}</NextContinuationToken>"
            ));
        }
        for k in page {
            let idx: u32 = k.strip_prefix('k').unwrap().parse().unwrap();
            let etag = if (100..1200).contains(&idx) {
                if is_right {
                    "22222222222222222222222222222222"
                } else {
                    "11111111111111111111111111111111"
                }
            } else {
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            };
            xml.push_str(&format!(
                "<Contents><Key>{k}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>&quot;{etag}&quot;</ETag><Size>42</Size><StorageClass>STANDARD</StorageClass></Contents>"
            ));
        }
        xml.push_str("</ListBucketResult>");
        MockResponse::ok_xml(xml)
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("diff-cksum-wal");
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "--target-endpoint-url",
            &server.endpoint(),
            "--compare",
            "checksum",
            "-c",
            "16",
            "--max-keys",
            "100",
            "--no-auto-hints",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let env = [
        ("S3TL_WAL_PART_ROWS", "20"),
        ("S3TL_MAX_ATTEMPTS", "1"),
        ("S3TL_BACKOFF_SECS", "0"),
        ("S3TL_TIMEOUT_SECS", "15"),
    ];
    let (code1, stdout1, stderr1) = run_cli_with_env(&args, dir.path(), &env);
    let res1 = failed_result(code1, &stdout1, &stderr1, 4, "net.throttled");
    assert!(
        res1["resume"]["checkpoint"].is_string(),
        "run 1 must save a resumable checkpoint after flushing the all-verified-equal batch: {res1}"
    );
    fail_run1.store(false, Ordering::SeqCst);

    let mut resume_args = args.clone();
    resume_args.push("--resume".to_string());
    let (code2, stdout2, stderr2) = run_cli_with_env(&resume_args, dir.path(), &env);
    let res = ok_result(code2, &stdout2, &stderr2);
    let rows = dataset_keys(&out);
    let expected_diff: Vec<String> = (1200..1250u32).map(|i| format!("k{i:04}")).collect();
    assert_eq!(
        rows, expected_diff,
        "resumed checksum diff must write each differing key exactly once with zero duplicates"
    );
    assert_eq!(res["diff"]["left_only"], 50);
    assert_eq!(res["diff"]["right_only"], 0);
    assert_eq!(res["diff"]["changed"], 0);
    assert_eq!(res["diff"]["verified_equal"], 1100);
    assert_eq!(
        res["diff"]["equal"], 1450,
        "cumulative equal must preserve pre-resume equal + verified_equal counts: {res}"
    );
}

#[test]
fn local_mock_dir_lock_rejects_concurrent_run_and_resume() {
    let keys: Vec<String> = (0..10).map(|i| format!("k{i:03}")).collect();
    let server = MockS3Server::start(move |request, _seq| {
        if request.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
        MockResponse::ok_xml(list_bucket_xml("", 1000, &refs, &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("locked_out");
    std::fs::create_dir_all(&out).unwrap();

    // Hold the exclusive advisory lock on `out/._s3tl.lock` to simulate an active run.
    let lock = s3tl::DirLock::acquire(&out).unwrap();

    // Fresh run into the locked directory must fail fast with exit 2 (`usage.output_locked`).
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket/", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    failed_result(code, &stdout, &stderr, 2, "usage.output_locked");

    // Seed an active WAL + temp part and verify `--resume` also fails with `usage.output_locked`
    // without touching the active run's temp part.
    let tmp_part = out.join(".part-00000.parquet.tmp");
    std::fs::write(&tmp_part, b"in-flight-part").unwrap();
    let mut resume_args = args.clone();
    resume_args.push("--resume".to_string());
    let (code_r, stdout_r, stderr_r) = run_cli(&resume_args, dir.path());
    failed_result(code_r, &stdout_r, &stderr_r, 2, "usage.output_locked");
    assert!(
        tmp_part.exists(),
        "rejected --resume must not delete the active process's temp part"
    );

    // Release lock and remove temp part; a fresh run now succeeds and cleans up `._s3tl.lock`.
    std::fs::remove_file(&tmp_part).unwrap();
    lock.release_and_remove();
    let (code_ok, stdout_ok, stderr_ok) = run_cli(&args, dir.path());
    let res = ok_result(code_ok, &stdout_ok, &stderr_ok);
    assert_eq!(res["stats"]["objects"], 10);
    assert!(
        !out.join(s3tl::DIR_LOCK_FILE).exists(),
        "completed run must clean up ._s3tl.lock"
    );
}

#[test]
fn local_mock_check_bare_http_505_503_and_page2_looping_token() {
    // 1) Bare HTTP 505 (no S3 XML body) -> exit 3, endpoint.unsupported
    let srv_505 = MockS3Server::start(|_req, _seq| MockResponse {
        status: 505,
        reason: "HTTP Version Not Supported",
        body: b"HTTP version not supported".to_vec(),
        drop_connection: false,
        headers: Vec::new(),
    });
    let dir = tempfile::tempdir().unwrap();
    let args_505 = cli(&srv_505, "check", &["s3://mock-bucket/"]);
    let (c505, out505, err505) = run_cli(&args_505, dir.path());
    failed_result(c505, &out505, &err505, 3, "endpoint.unsupported");

    // 2) Bare HTTP 503 (no S3 XML body) -> exit 4, net.throttled (not net.server_error)
    let srv_503 = MockS3Server::start(|_req, _seq| MockResponse {
        status: 503,
        reason: "Service Unavailable",
        body: b"slow down".to_vec(),
        drop_connection: false,
        headers: Vec::new(),
    });
    let args_503 = cli(&srv_503, "check", &["s3://mock-bucket/"]);
    let (c503, out503, err503) = run_cli(&args_503, dir.path());
    failed_result(c503, &out503, &err503, 4, "net.throttled");

    // 3) Page 2 returns IsTruncated=true with the SAME NextContinuationToken as page 1
    //    -> exit 3, compat.pagination_broken
    let srv_loop = MockS3Server::start(|req, _seq| {
        if req.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        if req.query.get("continuation-token").map(String::as_str) == Some("tok-1") {
            return MockResponse::ok_xml(list_bucket_xml(
                "",
                1,
                &["k002"],
                &[],
                true,
                Some("tok-1"),
            ));
        }
        MockResponse::ok_xml(list_bucket_xml("", 1, &["k001"], &[], true, Some("tok-1")))
    });
    let args_loop = cli(&srv_loop, "check", &["s3://mock-bucket/"]);
    let (cloop, outloop, errloop) = run_cli(&args_loop, dir.path());
    failed_result(cloop, &outloop, &errloop, 3, "compat.pagination_broken");
}

#[test]
fn local_mock_completed_resume_at_sign_in_base_path_does_not_collide() {
    let server = MockS3Server::start(|req, _seq| {
        if req.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        MockResponse::ok_xml(list_bucket_xml("", 1000, &["a", "b"], &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("at_path_out");
    let base_with_at = format!("{}/tenant@other.example/s3", server.endpoint());

    let args = vec![
        "list".to_string(),
        "s3://mock-bucket/".to_string(),
        "--endpoint-url".to_string(),
        base_with_at.clone(),
        "--region".to_string(),
        "us-east-1".to_string(),
        "--path-style".to_string(),
        "-o".to_string(),
        out.to_str().unwrap().to_string(),
    ];
    let (c1, out1, err1) = run_cli(&args, dir.path());
    let res1 = ok_result(c1, &out1, &err1);
    assert_eq!(res1["source"]["endpoint_url"], base_with_at);
    assert_eq!(res1["stats"]["objects"], 2);

    // Resuming with the same base-path endpoint is idempotent (exit 0).
    let mut same_resume = args.clone();
    same_resume.push("--resume".to_string());
    let (c2, out2, err2) = run_cli(&same_resume, dir.path());
    let res2 = ok_result(c2, &out2, &err2);
    assert_eq!(res2["stats"]["objects"], 2);

    // Resuming with a different host (`http://other.example/s3`) that naive `@`
    // redaction previously collapsed to the same string must be rejected!
    let other_args = vec![
        "list".to_string(),
        "s3://mock-bucket/".to_string(),
        "--endpoint-url".to_string(),
        "http://other.example/s3".to_string(),
        "--region".to_string(),
        "us-east-1".to_string(),
        "--path-style".to_string(),
        "-o".to_string(),
        out.to_str().unwrap().to_string(),
        "--resume".to_string(),
    ];
    let (c3, out3, err3) = run_cli(&other_args, dir.path());
    failed_result(c3, &out3, &err3, 2, "usage.checkpoint_mismatch");
}

#[test]
fn local_mock_fresh_dir_reports_output_locked_even_with_temp_part_present() {
    let server = MockS3Server::start(|_req, _seq| {
        MockResponse::ok_xml(list_bucket_xml("", 1000, &["a"], &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("busy_out");
    std::fs::create_dir_all(&out).unwrap();

    // Hold the advisory directory lock AND drop a `.part-00000.parquet.tmp` file
    // like an active in-progress run: a concurrent fresh `list -o DIR` must report
    // `usage.output_locked` (NOT `usage.output_not_empty` with "delete this one").
    let lock = s3tl::DirLock::acquire(&out).expect("acquire test lock");
    std::fs::write(out.join(".part-00000.parquet.tmp"), b"in-flight").unwrap();

    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket/", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = failed_result(code, &stdout, &stderr, 2, "usage.output_locked");
    assert!(
        !res["error"]["hint"]
            .as_str()
            .unwrap_or("")
            .contains("delete"),
        "locked dir must never suggest deleting the directory: {res}"
    );
    assert!(
        out.join(".part-00000.parquet.tmp").exists(),
        "concurrent locked check must not touch active temp files"
    );
    lock.release_and_remove();
}

#[test]
fn local_mock_check_and_trace_preserve_at_sign_in_endpoint_base_path() {
    let server = MockS3Server::start(|req, _seq| {
        if req.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        if query(&req, "start-after").is_some() {
            return MockResponse::ok_xml(list_bucket_xml("", 1, &[], &[], false, None));
        }
        MockResponse::ok_xml(list_bucket_xml("", 1, &["a"], &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let trace_path = dir.path().join("check.trace.jsonl");
    let base_with_at = format!("{}/tenant@org.example/s3", server.endpoint());

    let args = vec![
        "check".to_string(),
        "s3://mock-bucket/".to_string(),
        "--endpoint-url".to_string(),
        base_with_at.clone(),
        "--region".to_string(),
        "us-east-1".to_string(),
        "--path-style".to_string(),
        "--trace".to_string(),
        trace_path.to_str().unwrap().to_string(),
    ];
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["check"]["endpoint_url"], base_with_at);
    assert_eq!(res["check"]["probe"]["endpoint_url"], base_with_at);

    let trace_text = std::fs::read_to_string(&trace_path).unwrap();
    assert!(!trace_text.trim().is_empty());
    for line in trace_text.lines() {
        let evt: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(
            evt["endpoint_url"], base_with_at,
            "trace endpoint_url must not falsely redact @ in base path: {evt}"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn local_mock_ndjson_stderr_write_failure_exits_5_without_panic() {
    let keys = sorted(vec!["a/1".into(), "a/2".into()]);
    let server = MockS3Server::start(move |request, _| {
        MockResponse::ok_xml(emulated_list(&keys, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket/", "-o", "-", "--no-auto-hints"],
    );
    let dev_full = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .expect("open /dev/full");
    let output = mock_command(dir.path(), &[])
        .args(&args)
        .stderr(std::process::Stdio::from(dev_full))
        .output()
        .expect("run s3tl -o - with stderr=/dev/full");
    let code = output.status.code().unwrap_or(-1);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(
        code, 5,
        "expected exit 5 when required s3tl.result/2 JSON cannot be written to stderr in -o - mode, got {code}"
    );
    let rows: Vec<serde_json::Value> = stdout
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid NDJSON row on stdout"))
        .collect();
    assert_eq!(rows.len(), 2);
}

#[cfg(unix)]
#[test]
fn local_mock_trace_dev_null_allowed_when_stdout_is_dev_null_while_symlink_rejected() {
    let server = MockS3Server::start(|_, _| {
        MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();

    // 1) `--trace /dev/null >/dev/null` must succeed (exit 0).
    let args_ok = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/",
            "--trace",
            "/dev/null",
            "--no-auto-hints",
        ],
    );
    let dev_null_out = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/null")
        .unwrap();
    let out_ok = mock_command(dir.path(), &[])
        .args(&args_ok)
        .stdout(std::process::Stdio::from(dev_null_out))
        .output()
        .unwrap();
    assert_eq!(
        out_ok.status.code(),
        Some(0),
        "--trace /dev/null >/dev/null must succeed; stderr={}",
        String::from_utf8_lossy(&out_ok.stderr)
    );

    // 2) `--trace stdout-link.jsonl >/dev/null` (symlink -> /dev/stdout) must STILL fail with exit 2.
    let link_path = dir.path().join("stdout-link.jsonl");
    std::os::unix::fs::symlink("/dev/stdout", &link_path).unwrap();
    let args_bad = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/",
            "--trace",
            link_path.to_str().unwrap(),
            "--no-auto-hints",
        ],
    );
    let dev_null_out2 = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/null")
        .unwrap();
    let out_bad = mock_command(dir.path(), &[])
        .args(&args_bad)
        .stdout(std::process::Stdio::from(dev_null_out2))
        .output()
        .unwrap();
    assert_eq!(
        out_bad.status.code(),
        Some(2),
        "symlink to /dev/stdout must still be rejected even when stdout is /dev/null; stderr={}",
        String::from_utf8_lossy(&out_bad.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out_bad.stderr).contains("usage.invalid_trace"),
        "expected usage.invalid_trace in stderr"
    );
}

/// Oracle 2: End-to-end multi-stage Interrupt/Part-Rotation + `--resume`
/// Equivalence Oracle across `list` and `diff` (`size`, `etag`, `checksum`,
/// including all-equal, sparse-change, dense-change, and small WAL part
/// rotation). Zero wall-clock sleeps: deterministic mock page-budget failures
/// (`S3TL_MAX_ATTEMPTS=1`, `S3TL_BACKOFF_SECS=0`, `S3TL_WAL_PART_ROWS=17`).
#[test]
fn oracle2_interrupt_resume_equivalence_across_list_and_diff_modes() {
    fn splitmix64(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    #[derive(Clone)]
    struct MockObj {
        key: String,
        size: u64,
        etag: String,
        sha256: String,
    }

    fn render_list_xml(objs: &[MockObj], q: &BTreeMap<String, String>) -> String {
        let prefix = q.get("prefix").map(String::as_str).unwrap_or("");
        let max_keys: usize = q
            .get("max-keys")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1000)
            .max(1);
        let cursor = q
            .get("continuation-token")
            .or_else(|| q.get("start-after"))
            .map(String::as_str);
        let matching: Vec<&MockObj> = objs
            .iter()
            .filter(|o| o.key.starts_with(prefix))
            .filter(|o| cursor.is_none_or(|c| o.key.as_str() > c))
            .collect();
        let truncated = matching.len() > max_keys;
        let page = &matching[..matching.len().min(max_keys)];
        let next_tok = truncated.then(|| page.last().unwrap().key.clone());
        let mut xml = String::from(
            r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#,
        );
        xml.push_str(&format!(
            "<Name>mock</Name><Prefix>{prefix}</Prefix><MaxKeys>{max_keys}</MaxKeys>"
        ));
        xml.push_str(&format!("<KeyCount>{}</KeyCount>", page.len()));
        xml.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
        if let Some(tok) = next_tok {
            xml.push_str(&format!(
                "<NextContinuationToken>{tok}</NextContinuationToken>"
            ));
        }
        for o in page {
            xml.push_str(&format!(
                "<Contents><Key>{}</Key><LastModified>2026-05-17T00:00:00.000Z</LastModified><ETag>\"{}\"</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                o.key, o.etag, o.size
            ));
        }
        xml.push_str("</ListBucketResult>");
        xml
    }

    fn read_dataset_rows(dir: &Path) -> Vec<Vec<String>> {
        let mut part_files: Vec<std::path::PathBuf> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("part-") && n.ends_with(".parquet"))
            })
            .collect();
        part_files.sort();
        let mut rows = Vec::new();
        for p in part_files {
            let bytes = std::fs::read(&p).unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
                .unwrap()
                .build()
                .unwrap();
            for batch in reader {
                let batch = batch.unwrap();
                let key_col = batch
                    .column_by_name("key")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let status_col = batch
                    .column_by_name("status")
                    .and_then(|c| c.as_any().downcast_ref::<StringArray>());
                for r in 0..batch.num_rows() {
                    let mut row = vec![key_col.value(r).to_string()];
                    if let Some(sc) = status_col {
                        row.push(sc.value(r).to_string());
                    }
                    rows.push(row);
                }
            }
        }
        rows
    }

    // Scenarios cover list + diff (size / etag / checksum) × {all-equal, sparse, dense}.
    // Extra seeds via S3TL_ORACLE_SEEDS multiply randomized scenarios locally.
    let base_scenarios: &[(&str, &str, &str)] = &[
        ("list", "", "dense"),
        ("diff", "size", "sparse"),
        ("diff", "etag", "dense"),
        ("diff", "checksum", "all_equal"),
        ("diff", "checksum", "sparse"),
    ];
    let total_runs = std::env::var("S3TL_ORACLE_SEEDS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(base_scenarios.len());

    let mut rng = 0x4F52_4143_4C45_0002u64;
    for run_idx in 0..total_runs {
        let (cmd, compare_mode, pattern) = base_scenarios[run_idx % base_scenarios.len()];
        // `all_equal` / `sparse` diffs need >= 4,096 equal keys before an interrupt
        // to cross `DIFF_PROGRESS_MARKER_INTERVAL` and emit a progress-only WAL marker;
        // `dense` / `list` use small pages + `S3TL_WAL_PART_ROWS=17` to force frequent
        // multi-part rotations.
        let is_diff = cmd == "diff";
        let large_equal = is_diff && (pattern == "all_equal" || pattern == "sparse");
        let all_equal_checksum =
            large_equal && compare_mode == "checksum" && pattern == "all_equal";
        // For `all_equal` + `checksum`, place 2,100 multipart keys in `0..2100` so
        // `emit_ranges` flushes TWO full `DIFF_RANGE_FLUSH_ROWS` (1,024) batches
        // (4,096 HEADs total) strictly before `c1 = 2_200` without needing range EOF.
        // Waiting for `min_heads = 2_400` (Batch 1's 2,048 HEADs + 352 HEADs into
        // Batch 2) guarantees Batch 1 settled `finished_batch()` before 503 with
        // zero sleeps and zero deadlock regardless of runtime splitting.
        let n_keys = if all_equal_checksum {
            2_500usize
        } else if large_equal {
            9_500usize
        } else if is_diff {
            5_500usize
        } else {
            95usize
        };
        let max_keys_str = if all_equal_checksum {
            "200"
        } else if is_diff {
            "500"
        } else {
            "10"
        };
        let mut left_objs = Vec::with_capacity(n_keys);
        let mut right_objs = Vec::with_capacity(n_keys);
        for i in 0..n_keys {
            let k = format!("k/{:05}", i);
            let sz = 100 + (splitmix64(&mut rng) % 4096);
            let md5_hex = format!("{:032x}", (run_idx as u128 + 1) * 100_000 + i as u128);
            let sha_l = format!("sha-{run_idx}-{i}");
            let r = splitmix64(&mut rng) % 100;
            let (keep_l, keep_r, diff_sz, diff_etag, diff_sha, multipart_same_sha) = match pattern {
                "all_equal" => (
                    true,
                    true,
                    false,
                    false,
                    false,
                    if all_equal_checksum {
                        i < 2_100
                    } else if large_equal {
                        matches!(i, 500 | 1500 | 5000)
                    } else {
                        i.is_multiple_of(5)
                    },
                ),
                "sparse" => {
                    let is_rare = if large_equal {
                        (i < 800 && i.is_multiple_of(15)) || (i > 8_800 && i.is_multiple_of(100))
                    } else {
                        true
                    };
                    (
                        !(is_rare && r.is_multiple_of(5)),
                        !(is_rare && r % 5 == 1),
                        is_rare && r % 5 == 2,
                        is_rare && r % 5 == 3,
                        is_rare && r % 5 == 4,
                        if large_equal {
                            matches!(i, 500 | 1500 | 5000)
                        } else {
                            i.is_multiple_of(7) && r > 10
                        },
                    )
                }
                _ => (
                    r >= 10,
                    r < 85,
                    r.is_multiple_of(5),
                    r.is_multiple_of(4),
                    r.is_multiple_of(3),
                    i.is_multiple_of(6),
                ),
            };
            if keep_l {
                let etag = if multipart_same_sha {
                    format!("{md5_hex}-2")
                } else {
                    md5_hex.clone()
                };
                left_objs.push(MockObj {
                    key: k.clone(),
                    size: sz,
                    etag,
                    sha256: sha_l.clone(),
                });
            }
            if keep_r {
                let r_sz = if diff_sz { sz + 1 } else { sz };
                let r_etag = if multipart_same_sha {
                    format!("{:032x}-3", (run_idx as u128 + 99) * 100_000 + i as u128)
                } else if diff_etag {
                    format!("{:032x}", (run_idx as u128 + 55) * 100_000 + i as u128)
                } else {
                    md5_hex
                };
                let r_sha = if diff_sha {
                    format!("sha-diff-{run_idx}-{i}")
                } else {
                    sha_l
                };
                right_objs.push(MockObj {
                    key: k,
                    size: r_sz,
                    etag: r_etag,
                    sha256: r_sha,
                });
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let base_dir = dir.path().join("baseline");
        let res_dir = dir.path().join("resumed");
        let wal_file = checkpoint_path(&res_dir);

        let left_arc = Arc::new(left_objs);
        let right_arc = Arc::new(right_objs);
        // Deterministic key threshold + barrier on the interrupted side:
        // - part-rotating runs (`list`, `dense` diff, `checksum/sparse` diff)
        //   yield until `_checkpoint` grows past `prev_wal_len` before 503;
        // - `checksum/all_equal` diffs yield until `min_heads` HeadObjects run
        //   (well into Batch 2 after Batch 1's 2,048 HEADs);
        // - `size/sparse` diffs return 503 immediately and commit on shutdown.
        let cut_state: Arc<Mutex<Option<(String, u64, usize)>>> = Arc::new(Mutex::new(None));
        let head_count = Arc::new(AtomicUsize::new(0));
        let cut_srv = Arc::clone(&cut_state);
        let head_srv = Arc::clone(&head_count);
        let wal_srv = wal_file.clone();
        let l_srv = Arc::clone(&left_arc);
        let r_srv = Arc::clone(&right_arc);
        let fail_on_right = cmd == "diff";
        let wait_wal = !large_equal || (compare_mode == "checksum" && pattern == "sparse");

        let server = MockS3Server::start(move |req, _| {
            let is_right = req.path.starts_with("/right");
            let side = if is_right { &r_srv } else { &l_srv };
            if req.method == "HEAD" {
                let key = req
                    .path
                    .trim_start_matches("/left/")
                    .trim_start_matches("/right/");
                if let Ok(idx) = side.binary_search_by(|o| o.key.as_str().cmp(key)) {
                    let obj = &side[idx];
                    head_srv.fetch_add(1, Ordering::SeqCst);
                    return MockResponse::empty_ok()
                        .with_header("Content-Length", &obj.size.to_string())
                        .with_header("ETag", &format!("\"{}\"", obj.etag))
                        .with_header("x-amz-checksum-sha256", &obj.sha256);
                }
                return MockResponse::error(404, "NoSuchKey", "missing");
            }
            if is_right == fail_on_right {
                let cut_opt = cut_srv.lock().unwrap().clone();
                if let Some((limit, prev_wal_len, min_heads)) = cut_opt {
                    let cursor = req
                        .query
                        .get("continuation-token")
                        .or_else(|| req.query.get("start-after"))
                        .map(String::as_str)
                        .unwrap_or("");
                    if cursor >= limit.as_str() {
                        let deadline = std::time::Instant::now() + Duration::from_secs(10);
                        if wait_wal {
                            while std::fs::metadata(&wal_srv).map(|m| m.len()).unwrap_or(0)
                                <= prev_wal_len
                                && std::time::Instant::now() < deadline
                            {
                                thread::yield_now();
                            }
                        } else if min_heads > 0 {
                            while head_srv.load(Ordering::SeqCst) < min_heads
                                && std::time::Instant::now() < deadline
                            {
                                thread::yield_now();
                            }
                        }
                        return MockResponse::error(503, "SlowDown", "injected oracle interrupt");
                    }
                }
            }
            MockResponse::ok_xml(render_list_xml(side, &req.query))
        });

        let fast_env = [
            ("S3TL_MAX_ATTEMPTS", "1"),
            ("S3TL_BACKOFF_SECS", "0"),
            ("S3TL_WAL_PART_ROWS", "17"),
            ("S3TL_TIMEOUT_SECS", "15"),
        ];

        let make_args = |out_dir: &Path, resume: bool| {
            let mut extra: Vec<&str> = if cmd == "list" {
                vec![
                    "s3://left/k/",
                    "--no-auto-hints",
                    "--max-keys",
                    max_keys_str,
                    "-c",
                    "1",
                    "-o",
                    out_dir.to_str().unwrap(),
                ]
            } else {
                let conc = if all_equal_checksum {
                    "16"
                } else if large_equal && compare_mode == "checksum" {
                    "4"
                } else {
                    "1"
                };
                vec![
                    "s3://left/k/",
                    "s3://right/k/",
                    "--compare",
                    compare_mode,
                    "--no-auto-hints",
                    "--max-keys",
                    max_keys_str,
                    "-c",
                    conc,
                    "-o",
                    out_dir.to_str().unwrap(),
                ]
            };
            if resume {
                extra.push("--resume");
            }
            cli(&server, cmd, &extra)
        };

        // 1) Uninterrupted baseline run.
        *cut_state.lock().unwrap() = None;
        let (code, stdout, stderr) =
            run_cli_with_env(&make_args(&base_dir, false), dir.path(), &fast_env);
        let base_res = ok_result(code, &stdout, &stderr);
        let base_rows = read_dataset_rows(&base_dir);

        // 2) Multi-stage interrupted + `--resume` run (1-2 deterministic mid-run cuts, then finish).
        let cuts: Vec<Option<String>> = if all_equal_checksum {
            let c1 = 2_150 + (splitmix64(&mut rng) as usize % 150);
            vec![Some(format!("k/{c1:05}")), None]
        } else if large_equal {
            let c1 = 8_400 + (splitmix64(&mut rng) as usize % 300);
            vec![Some(format!("k/{c1:05}")), None]
        } else if is_diff {
            let c1 = 2_400 + (splitmix64(&mut rng) as usize % 200);
            let c2 = 4_700 + (splitmix64(&mut rng) as usize % 200);
            vec![Some(format!("k/{c1:05}")), Some(format!("k/{c2:05}")), None]
        } else {
            let c1 = 35 + (splitmix64(&mut rng) as usize % 15);
            let c2 = 70 + (splitmix64(&mut rng) as usize % 15);
            vec![Some(format!("k/{c1:05}")), Some(format!("k/{c2:05}")), None]
        };
        let mut resumed_flag = false;
        let mut final_res = None;
        let min_heads = if all_equal_checksum { 2_400 } else { 0 };
        for limit in cuts {
            head_count.store(0, Ordering::SeqCst);
            let prev_wal_len = std::fs::metadata(&wal_file).map(|m| m.len()).unwrap_or(0);
            *cut_state.lock().unwrap() = limit.map(|l| (l, prev_wal_len, min_heads));
            let (c, so, se) =
                run_cli_with_env(&make_args(&res_dir, resumed_flag), dir.path(), &fast_env);
            if c == 0 {
                final_res = Some(ok_result(c, &so, &se));
                break;
            }
            let failed = failed_result(c, &so, &se, 4, "net.throttled");
            assert!(
                failed["resume"]["checkpoint"].is_string(),
                "run={run_idx} ({cmd}/{compare_mode}/{pattern}) must save checkpoint on mid-run interrupt: {failed}"
            );
            resumed_flag = true;
        }
        assert!(
            resumed_flag,
            "run={run_idx} ({cmd}/{compare_mode}/{pattern}) must have resumed at least once"
        );
        let res_res = final_res.expect("oracle2 resumed run must complete");
        let res_rows = read_dataset_rows(&res_dir);

        // 3) Exact equivalence assertions on `_manifest.json` stats, diff counts, and Parquet rows.
        let base_disk: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(base_dir.join("_manifest.json")).unwrap(),
        )
        .unwrap();
        let res_disk: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(res_dir.join("_manifest.json")).unwrap())
                .unwrap();
        assert_eq!(base_res["stats"]["objects"], base_disk["stats"]["objects"]);

        assert_eq!(
            res_disk["stats"]["objects"], base_disk["stats"]["objects"],
            "run={run_idx} ({cmd}/{compare_mode}/{pattern}) stats.objects mismatch"
        );
        assert_eq!(
            res_disk["stats"]["bytes"], base_disk["stats"]["bytes"],
            "run={run_idx} ({cmd}/{compare_mode}/{pattern}) stats.bytes mismatch"
        );
        assert_eq!(
            res_disk["diff"], base_disk["diff"],
            "run={run_idx} ({cmd}/{compare_mode}/{pattern}) diff counts mismatch"
        );
        if cmd == "diff" {
            let eq = res_res["diff"]["equal"].as_u64().unwrap();
            let veq = res_res["diff"]["verified_equal"].as_u64().unwrap();
            assert!(
                veq <= eq,
                "run={run_idx} invariant verified_equal ({veq}) <= equal ({eq}) violated"
            );
        }
        assert_eq!(
            res_rows, base_rows,
            "run={run_idx} ({cmd}/{compare_mode}/{pattern}) re-read Parquet rows mismatch"
        );
        assert!(
            !checkpoint_path(&res_dir).exists(),
            "completed resumed dataset must remove _checkpoint"
        );
    }
}

/// Oracle 2 extension: end-to-end interrupt + `--resume` equivalence WITH
/// `auto-hints` and runtime dynamic `split` enabled across modern topologies
/// (RFC 9562 UUIDv7 flat bucket, wide-prefix Hive `dt=YYYY-MM-DD/` bucket)
/// AND `list --versions` (multi-version keys + delete markers). Zero wall-clock
/// sleeps; deterministic request-count/WAL barriers.
#[test]
fn oracle2_auto_hints_split_and_versions_interrupt_resume_equivalence() {
    fn render_v2_with_delimiter(
        keys: &[(String, u64, String)],
        q: &BTreeMap<String, String>,
    ) -> String {
        let prefix = q.get("prefix").map(String::as_str).unwrap_or("");
        let delimiter = q.get("delimiter").map(String::as_str).unwrap_or("");
        let max_keys: usize = q
            .get("max-keys")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1000)
            .max(1);
        let cursor = q
            .get("continuation-token")
            .or_else(|| q.get("start-after"))
            .map(String::as_str);

        let mut contents: Vec<&(String, u64, String)> = Vec::new();
        let mut prefixes: Vec<String> = Vec::new();
        let mut count = 0usize;
        let mut truncated = false;
        let mut last_token: Option<String> = None;

        for item in keys {
            let k = item.0.as_str();
            if !k.starts_with(prefix) {
                continue;
            }
            if let Some(c) = cursor
                && k <= c
            {
                continue;
            }
            let rest = &k[prefix.len()..];
            if !delimiter.is_empty()
                && let Some(pos) = rest.find(delimiter)
            {
                let cp = format!("{}{}", prefix, &rest[..pos + delimiter.len()]);
                if let Some(c) = cursor
                    && cp.as_str() <= c
                {
                    continue;
                }
                if prefixes.last().is_some_and(|p| p == &cp) {
                    continue;
                }
                if count >= max_keys {
                    truncated = true;
                    break;
                }
                last_token = Some(cp.clone());
                prefixes.push(cp);
                count += 1;
            } else {
                if count >= max_keys {
                    truncated = true;
                    break;
                }
                last_token = Some(item.0.clone());
                contents.push(item);
                count += 1;
            }
        }

        let mut xml = String::from(
            r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#,
        );
        xml.push_str(&format!(
            "<Name>mock</Name><Prefix>{prefix}</Prefix><MaxKeys>{max_keys}</MaxKeys><KeyCount>{count}</KeyCount><IsTruncated>{truncated}</IsTruncated>"
        ));
        if truncated && let Some(tok) = last_token {
            xml.push_str(&format!(
                "<NextContinuationToken>{tok}</NextContinuationToken>"
            ));
        }
        for (k, sz, etag) in contents {
            xml.push_str(&format!(
                "<Contents><Key>{k}</Key><LastModified>2026-05-17T00:00:00.000Z</LastModified><ETag>\"{etag}\"</ETag><Size>{sz}</Size><StorageClass>STANDARD</StorageClass></Contents>"
            ));
        }
        for cp in prefixes {
            xml.push_str(&format!(
                "<CommonPrefixes><Prefix>{cp}</Prefix></CommonPrefixes>"
            ));
        }
        xml.push_str("</ListBucketResult>");
        xml
    }

    fn read_sorted_list_rows(dir: &Path, versions: bool) -> Vec<Vec<String>> {
        let mut part_files: Vec<std::path::PathBuf> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("part-") && n.ends_with(".parquet"))
            })
            .collect();
        part_files.sort();
        let mut rows = Vec::new();
        for p in part_files {
            let bytes = std::fs::read(&p).unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
                .unwrap()
                .build()
                .unwrap();
            for batch in reader {
                let batch = batch.unwrap();
                let key_col = batch
                    .column_by_name("key")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                if versions {
                    let ver_col = batch
                        .column_by_name("version_id")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    let latest_col = batch
                        .column_by_name("is_latest")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<arrow::array::BooleanArray>()
                        .unwrap();
                    let del_col = batch
                        .column_by_name("is_delete_marker")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<arrow::array::BooleanArray>()
                        .unwrap();
                    for r in 0..batch.num_rows() {
                        rows.push(vec![
                            key_col.value(r).to_string(),
                            ver_col.value(r).to_string(),
                            latest_col.value(r).to_string(),
                            del_col.value(r).to_string(),
                        ]);
                    }
                } else {
                    let size_col = batch
                        .column_by_name("size")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<arrow::array::UInt64Array>()
                        .unwrap();
                    for r in 0..batch.num_rows() {
                        rows.push(vec![
                            key_col.value(r).to_string(),
                            size_col.value(r).to_string(),
                        ]);
                    }
                }
            }
        }
        rows.sort();
        rows
    }

    let fast_env = [
        ("S3TL_MAX_ATTEMPTS", "1"),
        ("S3TL_BACKOFF_SECS", "0"),
        ("S3TL_WAL_PART_ROWS", "17"),
        ("S3TL_TIMEOUT_SECS", "15"),
    ];

    // 1) Auto-hints + runtime dynamic split topologies: UUIDv7 flat & Hive wide-prefix.
    let uuidv7_keys: Vec<(String, u64, String)> = (0..320usize)
        .map(|i| {
            let ts_ms: u64 = 0x0193_c5a0_0000 + (i as u64) * 512;
            let hi = (ts_ms >> 16) as u32;
            let lo = (ts_ms & 0xffff) as u16;
            (
                format!("{hi:08x}-{lo:04x}-7000-8000-{i:012x}"),
                100 + (i as u64 * 17) % 1024,
                format!("{:032x}", i + 1),
            )
        })
        .collect();

    let mut hive_keys: Vec<(String, u64, String)> = Vec::with_capacity(300);
    for day in 1..=60usize {
        let month = 1 + (day - 1) / 28;
        let dom = 1 + (day - 1) % 28;
        for j in 0..5usize {
            let idx = (day - 1) * 5 + j;
            hive_keys.push((
                format!("dt=2025-{month:02}-{dom:02}/part-{j:03}.parquet"),
                200 + (idx as u64 * 31) % 2048,
                format!("{:032x}", 10_000 + idx),
            ));
        }
    }
    hive_keys.sort_by(|a, b| a.0.cmp(&b.0));

    for (label, dataset) in [
        ("uuidv7_auto_split", uuidv7_keys),
        ("hive_wide_auto_split", hive_keys),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let base_dir = dir.path().join("baseline");
        let res_dir = dir.path().join("resumed");
        let wal_file = checkpoint_path(&res_dir);

        let data_arc = Arc::new(dataset);
        // Trigger 503 on a non-delimiter, non-probe listing page once WAL grows
        // past `prev_wal_len` and `fail_after_pages` listing pages have succeeded.
        let inject: Arc<Mutex<Option<(usize, u64)>>> = Arc::new(Mutex::new(None));
        let list_pages = Arc::new(AtomicUsize::new(0));
        let d_srv = Arc::clone(&data_arc);
        let inj_srv = Arc::clone(&inject);
        let lp_srv = Arc::clone(&list_pages);
        let wal_srv = wal_file.clone();

        let server = MockS3Server::start(move |req, _| {
            let is_probe = req.query.contains_key("delimiter")
                || req.query.get("max-keys").map(String::as_str) == Some("1");
            if !is_probe {
                let n = lp_srv.fetch_add(1, Ordering::SeqCst) + 1;
                let guard = *inj_srv.lock().unwrap();
                if let Some((limit_pages, prev_wal_len)) = guard
                    && n >= limit_pages
                {
                    let deadline = std::time::Instant::now() + Duration::from_secs(5);
                    while std::fs::metadata(&wal_srv).map(|m| m.len()).unwrap_or(0) <= prev_wal_len
                        && std::time::Instant::now() < deadline
                    {
                        thread::yield_now();
                    }
                    return MockResponse::error(503, "SlowDown", "injected auto-hints interrupt");
                }
            }
            MockResponse::ok_xml(render_v2_with_delimiter(&d_srv, &req.query))
        });

        let make_args = |out_dir: &Path, resume: bool| {
            let mut extra = vec![
                "s3://mock-bucket/",
                "--max-keys",
                "15",
                "-c",
                "8",
                "-o",
                out_dir.to_str().unwrap(),
            ];
            if resume {
                extra.push("--resume");
            }
            cli(&server, "list", &extra)
        };

        // Baseline uninterrupted run (with auto-hints + runtime splitting enabled).
        *inject.lock().unwrap() = None;
        let (code, stdout, stderr) =
            run_cli_with_env(&make_args(&base_dir, false), dir.path(), &fast_env);
        let _base_res = ok_result(code, &stdout, &stderr);
        let base_disk: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(base_dir.join("_manifest.json")).unwrap(),
        )
        .unwrap();
        let base_rows = read_sorted_list_rows(&base_dir, false);
        assert_eq!(
            base_rows.len(),
            data_arc.len(),
            "{label} baseline row count"
        );

        // Multi-stage interrupted + resumed run (2 cuts then completion).
        let mut resumed_flag = false;
        let mut completed = false;
        for cut_pages in [Some(5usize), Some(5usize), None] {
            list_pages.store(0, Ordering::SeqCst);
            let prev_wal = std::fs::metadata(&wal_file).map(|m| m.len()).unwrap_or(0);
            *inject.lock().unwrap() = cut_pages.map(|p| (p, prev_wal));
            let (c, so, se) =
                run_cli_with_env(&make_args(&res_dir, resumed_flag), dir.path(), &fast_env);
            if c == 0 {
                ok_result(c, &so, &se);
                completed = true;
                break;
            }
            let failed = failed_result(c, &so, &se, 4, "net.throttled");
            assert!(
                failed["resume"]["checkpoint"].is_string(),
                "{label} must preserve checkpoint on mid-run interrupt: {failed}"
            );
            resumed_flag = true;
        }
        assert!(resumed_flag, "{label} must have resumed at least once");
        assert!(completed, "{label} resumed run must complete");

        let res_disk: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(res_dir.join("_manifest.json")).unwrap())
                .unwrap();
        let res_rows = read_sorted_list_rows(&res_dir, false);
        assert_eq!(
            res_disk["stats"]["objects"], base_disk["stats"]["objects"],
            "{label} objects"
        );
        assert_eq!(
            res_disk["stats"]["bytes"], base_disk["stats"]["bytes"],
            "{label} bytes"
        );
        assert_eq!(res_rows, base_rows, "{label} re-read Parquet rows mismatch");
        assert!(!checkpoint_path(&res_dir).exists());
    }

    // 2) `list --versions` multi-stage interrupt + `--resume` with auto-hints enabled.
    let mut versions: Vec<GenVersion> = Vec::new();
    for dir_idx in 0..6usize {
        for key_idx in 0..18usize {
            let key = format!("d{dir_idx:02}/k{key_idx:03}");
            if key_idx % 5 == 0 {
                versions.push(GenVersion {
                    key: key.clone(),
                    id: format!("dm-{dir_idx}-{key_idx}"),
                    latest: true,
                    delete_marker: true,
                });
                versions.push(GenVersion {
                    key,
                    id: format!("v1-{dir_idx}-{key_idx}"),
                    latest: false,
                    delete_marker: false,
                });
            } else {
                versions.push(GenVersion {
                    key: key.clone(),
                    id: format!("v2-{dir_idx}-{key_idx}"),
                    latest: true,
                    delete_marker: false,
                });
                if key_idx % 2 == 0 {
                    versions.push(GenVersion {
                        key,
                        id: format!("v1-{dir_idx}-{key_idx}"),
                        latest: false,
                        delete_marker: false,
                    });
                }
            }
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let base_dir = dir.path().join("ver_baseline");
    let res_dir = dir.path().join("ver_resumed");
    let wal_file = checkpoint_path(&res_dir);

    let ver_arc = Arc::new(versions);
    let inject: Arc<Mutex<Option<(usize, u64)>>> = Arc::new(Mutex::new(None));
    let ver_pages = Arc::new(AtomicUsize::new(0));
    let v_srv = Arc::clone(&ver_arc);
    let inj_srv = Arc::clone(&inject);
    let vp_srv = Arc::clone(&ver_pages);
    let wal_srv = wal_file.clone();

    let server = MockS3Server::start(move |req, _| {
        let is_probe = req.query.contains_key("delimiter")
            || req.query.get("max-keys").map(String::as_str) == Some("1");
        if !is_probe {
            let n = vp_srv.fetch_add(1, Ordering::SeqCst) + 1;
            let guard = *inj_srv.lock().unwrap();
            if let Some((limit_pages, prev_wal_len)) = guard
                && n >= limit_pages
            {
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                while std::fs::metadata(&wal_srv).map(|m| m.len()).unwrap_or(0) <= prev_wal_len
                    && std::time::Instant::now() < deadline
                {
                    thread::yield_now();
                }
                return MockResponse::error(503, "SlowDown", "injected versions interrupt");
            }
        }
        MockResponse::ok_xml(emulated_versions_of(&v_srv, &req.query))
    });

    let make_ver_args = |out_dir: &Path, resume: bool| {
        let mut extra = vec![
            "s3://mock-bucket/",
            "--versions",
            "--max-keys",
            "12",
            "-c",
            "4",
            "-o",
            out_dir.to_str().unwrap(),
        ];
        if resume {
            extra.push("--resume");
        }
        cli(&server, "list", &extra)
    };

    *inject.lock().unwrap() = None;
    let (code, stdout, stderr) =
        run_cli_with_env(&make_ver_args(&base_dir, false), dir.path(), &fast_env);
    let _base_ver = ok_result(code, &stdout, &stderr);
    let base_ver_disk: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(base_dir.join("_manifest.json")).unwrap())
            .unwrap();
    let base_ver_rows = read_sorted_list_rows(&base_dir, true);
    assert_eq!(base_ver_rows.len(), ver_arc.len());

    let mut resumed_flag = false;
    let mut completed = false;
    for cut_pages in [Some(4usize), Some(4usize), None] {
        ver_pages.store(0, Ordering::SeqCst);
        let prev_wal = std::fs::metadata(&wal_file).map(|m| m.len()).unwrap_or(0);
        *inject.lock().unwrap() = cut_pages.map(|p| (p, prev_wal));
        let (c, so, se) = run_cli_with_env(
            &make_ver_args(&res_dir, resumed_flag),
            dir.path(),
            &fast_env,
        );
        if c == 0 {
            ok_result(c, &so, &se);
            completed = true;
            break;
        }
        let failed = failed_result(c, &so, &se, 4, "net.throttled");
        assert!(
            failed["resume"]["checkpoint"].is_string(),
            "list --versions must save checkpoint on interrupt: {failed}"
        );
        resumed_flag = true;
    }
    assert!(
        resumed_flag,
        "list --versions must have resumed at least once"
    );
    assert!(completed, "list --versions resumed run must complete");

    let res_ver_disk: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(res_dir.join("_manifest.json")).unwrap())
            .unwrap();
    let res_ver_rows = read_sorted_list_rows(&res_dir, true);
    assert_eq!(
        res_ver_disk["stats"]["objects"],
        base_ver_disk["stats"]["objects"]
    );
    assert_eq!(
        res_ver_disk["stats"]["bytes"],
        base_ver_disk["stats"]["bytes"]
    );
    assert_eq!(
        res_ver_disk["stats"]["delete_markers"],
        base_ver_disk["stats"]["delete_markers"]
    );
    assert_eq!(res_ver_rows, base_ver_rows);
    assert!(!checkpoint_path(&res_dir).exists());
}

/// Dual-dimensional Oracle (Functional + Work-Amplification Contract):
/// verifies both 100% key equivalence AND tight asymptotic non-data probe
/// bounds across four real-world data-lake topologies (8,760-prefix hourly Hive,
/// all-digit-endpoint 36-byte UUIDv7, cross-window short-tail UUIDv7, and flat
/// numeric), preventing >1,000-probe regressions from slipping past functional tests.
#[test]
fn oracle_work_amplification_and_monotonic_cuts_across_topologies() {
    let days_in_month = [31u32, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

    // 1) 8,760-prefix 1-year hourly Hive bucket (exceeds 8-page root cap = 8,000).
    let mut hive_hourly = Vec::with_capacity(8_760);
    for (m_idx, &days) in days_in_month.iter().enumerate() {
        for day in 1..=days {
            for hour in 0u32..24 {
                hive_hourly.push(format!(
                    "dt=2025-{:02}-{day:02}-{hour:02}/part-0",
                    m_idx + 1
                ));
            }
        }
    }
    hive_hourly.sort();

    // 2) 36-byte UUIDv7 whose Page-1 endpoints are all digits while middle keys have a-f.
    let mut uuidv7_all_digit_ends = Vec::with_capacity(10_000);
    for i in 0..10_000usize {
        if i == 0 {
            uuidv7_all_digit_ends.push("01931234-0000-7000-8000-000000000000".to_string());
        } else if i == 999 {
            uuidv7_all_digit_ends.push("01931234-7999-7000-8000-000000000999".to_string());
        } else {
            let ts_ms: u64 = 0x0193_1234_0000 + (i as u64) * 32;
            let hi = (ts_ms >> 16) as u32;
            let lo = (ts_ms & 0xffff) as u16;
            uuidv7_all_digit_ends.push(format!("{hi:08x}-{lo:04x}-7000-8000-{i:012x}"));
        }
    }
    uuidv7_all_digit_ends.sort();

    // 3) Cross-window short-tail UUIDv7: 10,000 keys in first window + 10 keys in next.
    let mut uuidv7_short_tail = Vec::with_capacity(10_010);
    for i in 0..10_000usize {
        let lo = ((i as u64) * 0x10000 / 10_000) as u16;
        uuidv7_short_tail.push(format!("0193c5a0-{lo:04x}-7000-8000-{i:012x}"));
    }
    for i in 0..10usize {
        uuidv7_short_tail.push(format!("0193c5a1-{i:04x}-7000-8000-{i:012x}"));
    }
    uuidv7_short_tail.sort();

    // 4) Flat numeric bucket: 10,000 keys.
    let flat_numeric: Vec<String> = (0..10_000usize)
        .map(|i| format!("obj-{i:08}.parquet"))
        .collect();

    let cases: [(&str, Vec<String>, usize); 4] = [
        ("hive_8760_hourly", hive_hourly, 20),
        ("uuidv7_all_digit_endpoints", uuidv7_all_digit_ends, 180),
        ("uuidv7_cross_window_short_tail", uuidv7_short_tail, 180),
        ("flat_numeric_10k", flat_numeric, 64),
    ];

    fn standard_list_v2_xml(keys: &[String], req: &RecordedRequest) -> (String, usize) {
        let delimiter = query(req, "delimiter").unwrap_or("");
        let max_keys: usize = query(req, "max-keys")
            .and_then(|s| s.parse().ok())
            .unwrap_or(1000);
        let prefix = query(req, "prefix").unwrap_or("");
        let cursor = query(req, "continuation-token").or_else(|| query(req, "start-after"));
        let start = match cursor {
            Some(c) => keys.partition_point(|k| k.as_str() <= c),
            None => 0,
        };
        let mut contents: Vec<&str> = Vec::new();
        let mut prefixes: Vec<String> = Vec::new();
        let mut truncated = false;
        let mut last_token: Option<String> = None;
        let mut count = 0usize;
        for k in &keys[start..] {
            if !k.starts_with(prefix) {
                break;
            }
            let rest = &k[prefix.len()..];
            if !delimiter.is_empty()
                && let Some(pos) = rest.find(delimiter)
            {
                let cp = format!("{}{}", prefix, &rest[..pos + delimiter.len()]);
                if cursor.is_some_and(|c| cp.as_str() <= c) {
                    continue;
                }
                if prefixes.last().is_some_and(|p| p == &cp) {
                    continue;
                }
                if count >= max_keys {
                    truncated = true;
                    break;
                }
                last_token = Some(cp.clone());
                prefixes.push(cp);
                count += 1;
            } else {
                if count >= max_keys {
                    truncated = true;
                    break;
                }
                last_token = Some(k.clone());
                contents.push(k.as_str());
                count += 1;
            }
        }
        let pref_refs: Vec<&str> = prefixes.iter().map(String::as_str).collect();
        let xml = list_bucket_xml(
            prefix,
            max_keys as i32,
            &contents,
            &pref_refs,
            truncated,
            if truncated {
                last_token.as_deref()
            } else {
                None
            },
        );
        (xml, contents.len())
    }

    for (label, keys, max_non_data_probes) in cases {
        let keys_arc = Arc::new(keys.clone());
        let k_h = Arc::clone(&keys_arc);
        let server = MockS3Server::start(move |req, _seq| {
            let (xml, _) = standard_list_v2_xml(&k_h, &req);
            MockResponse::ok_xml(xml)
        });
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        let args = cli(
            &server,
            "list",
            &["s3://mock-bucket", "-c", "64", "-o", out.to_str().unwrap()],
        );
        let (code, stdout, stderr) = run_cli(&args, dir.path());
        let result = ok_result(code, &stdout, &stderr);
        assert_eq!(
            result["stats"]["objects"],
            keys.len(),
            "{label}: object count mismatch"
        );
        assert_eq!(
            sorted(dataset_keys(&out)),
            keys,
            "{label}: exact key set mismatch"
        );

        let reqs = server.requests();
        let delim_probes = reqs.iter().filter(|r| is_delimiter_probe(r)).count();
        let single_key_probes = reqs.iter().filter(|r| is_single_key_probe(r)).count();
        let non_data_probes = delim_probes + single_key_probes;
        let data_pages = reqs.len() - non_data_probes;
        eprintln!(
            "[work-amp-oracle] {label}: keys={} total_reqs={} data_pages={} delim_probes={} single_key_probes={}",
            keys.len(),
            reqs.len(),
            data_pages,
            delim_probes,
            single_key_probes
        );
        assert!(
            non_data_probes <= max_non_data_probes,
            "{label}: non-data probe amplification {non_data_probes} (delim={delim_probes}, single_key={single_key_probes}) exceeded cap {max_non_data_probes}"
        );
        if label == "hive_8760_hourly" {
            assert_eq!(
                single_key_probes, 0,
                "8,760-prefix Hive hourly bucket must finish via cheap delimiter continuation with 0 blind single-key probes"
            );
        }
    }
}

/// Slow-tail zero-repeat-halving Oracle: injects a controlled 260 ms delay on
/// one in-flight tail page after 2 pages complete in a non-RunScale directory
/// (so `deep_tail` is active across multiple 80 ms reactor ticks and instant
/// child completions), asserting exact output and no Zeno empty-halving storm.
#[test]
fn oracle_slow_tail_in_flight_page_prevents_repeat_empty_halving() {
    // Non-numeric random-word keys inside a single directory so `local_cuts`
    // returns None and `deep_tail` exercises 0-RTT same-dir midpoint halving.
    let words = [
        "amber", "birch", "cedar", "delta", "ember", "frost", "grove", "haven", "ivory", "juniper",
        "kelp", "larch", "maple", "nectar", "olive", "pine", "quartz", "river", "spruce", "thyme",
    ];
    let mut keys = Vec::with_capacity(400);
    for &a in &words {
        for &b in &words {
            keys.push(format!("dir/{a}-{b}"));
        }
    }
    keys.sort();
    keys.dedup();
    let keys_arc = Arc::new(keys.clone());
    let delayed_once = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let full_pages_seen = Arc::new(AtomicUsize::new(0));
    let empty_data_pages = Arc::new(AtomicUsize::new(0));
    let data_pages_total = Arc::new(AtomicUsize::new(0));

    let k_handler = Arc::clone(&keys_arc);
    let d_once = Arc::clone(&delayed_once);
    let fp_seen = Arc::clone(&full_pages_seen);
    let empty_cnt = Arc::clone(&empty_data_pages);
    let data_cnt = Arc::clone(&data_pages_total);

    let server = MockS3Server::start(move |req, _seq| {
        let delimiter = query(&req, "delimiter").unwrap_or("");
        let max_keys: usize = query(&req, "max-keys")
            .and_then(|s| s.parse().ok())
            .unwrap_or(1000);
        let prefix = query(&req, "prefix").unwrap_or("");
        let cursor = query(&req, "continuation-token").or_else(|| query(&req, "start-after"));

        let is_data_req = delimiter.is_empty() && max_keys > 1;
        if is_data_req {
            data_cnt.fetch_add(1, Ordering::SeqCst);
            let n = fp_seen.fetch_add(1, Ordering::SeqCst);
            // After 2 full pages have completed (`pages == 2`), stall the 3rd
            // data page for 260 ms (> 3 × 80 ms split-check ticks) while the
            // segment's cursor & pages stay frozen.
            if n == 2 && !d_once.swap(true, Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(260));
            }
        }

        let start = match cursor {
            Some(c) => k_handler.partition_point(|k| k.as_str() <= c),
            None => 0,
        };
        let mut contents: Vec<&str> = Vec::new();
        let mut prefixes: Vec<String> = Vec::new();
        let mut truncated = false;
        let mut last_token: Option<String> = None;
        let mut count = 0usize;
        for k in &k_handler[start..] {
            if !k.starts_with(prefix) {
                break;
            }
            let rest = &k[prefix.len()..];
            if !delimiter.is_empty()
                && let Some(pos) = rest.find(delimiter)
            {
                let cp = format!("{}{}", prefix, &rest[..pos + delimiter.len()]);
                if cursor.is_some_and(|c| cp.as_str() <= c) {
                    continue;
                }
                if prefixes.last().is_some_and(|p| p == &cp) {
                    continue;
                }
                if count >= max_keys {
                    truncated = true;
                    break;
                }
                last_token = Some(cp.clone());
                prefixes.push(cp);
                count += 1;
            } else {
                if count >= max_keys {
                    truncated = true;
                    break;
                }
                last_token = Some(k.clone());
                contents.push(k.as_str());
                count += 1;
            }
        }
        if is_data_req && contents.is_empty() {
            empty_cnt.fetch_add(1, Ordering::SeqCst);
        }
        let pref_refs: Vec<&str> = prefixes.iter().map(String::as_str).collect();
        let xml = list_bucket_xml(
            prefix,
            max_keys as i32,
            &contents,
            &pref_refs,
            truncated,
            if truncated {
                last_token.as_deref()
            } else {
                None
            },
        );
        MockResponse::ok_xml(xml)
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/dir/",
            "--max-keys",
            "20",
            "-c",
            "32",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["stats"]["objects"], keys.len());
    assert_eq!(sorted(dataset_keys(&out)), keys);
    assert!(
        delayed_once.load(Ordering::SeqCst),
        "slow-page delay must have been exercised"
    );
    let empties = empty_data_pages.load(Ordering::SeqCst);
    let total_data = data_pages_total.load(Ordering::SeqCst);
    eprintln!(
        "[slow-tail-oracle] keys={} total_data_pages={} empty_data_pages={}",
        keys.len(),
        total_data,
        empties
    );
    // Without `last_runtime_split_page` gating, Zeno halving during a 260 ms
    // stall spawns a cascade of empty children. With atomic progress gating,
    // empty data pages stay tightly bounded (<= 4).
    assert!(
        empties <= 4,
        "slow-tail stall triggered {empties} empty data pages (expected <= 4; total_data={total_data})"
    );
}

/// Upgraded dual-dimension Oracle (Work-Amplification + Max-Segment-Skew +
/// Bilateral Diff Head-of-Line Scheduling):
/// 1. Non-`/` structural separator flat buckets (`-` and `_`, zero slashes):
///    verifies midpoint/fallback advances past structural separators and fans
///    out concurrency instead of collapsing to 2 segments.
/// 2. Cross-window 1-page tail (`20 pages 2025-*` + `1 page 2026-*`):
///    verifies 1-page tail probe avoids blind bisection storms and tail slivers.
/// 3. Ultra-wide 52,560-prefix (6-year hourly) Hive bucket at `-c 64`:
///    asserts BOTH non-data probe amplification bound AND Max-Segment-Skew bound.
/// 4. Bilateral right-heavy head-blocked diff (`0000/` small on left, large on
///    right; `9999/` large on both): verifies right-side head splits run
///    without starvation and produce 100% exact diff results.
#[test]
fn oracle_partition_skew_non_slash_and_bilateral_diff_bounds() {
    fn standard_list_v2_xml(keys: &[String], req: &RecordedRequest) -> (String, usize) {
        let delimiter = query(req, "delimiter").unwrap_or("");
        let max_keys: usize = query(req, "max-keys")
            .and_then(|s| s.parse().ok())
            .unwrap_or(1000);
        let prefix = query(req, "prefix").unwrap_or("");
        let cursor = query(req, "continuation-token").or_else(|| query(req, "start-after"));
        let start = match cursor {
            Some(c) => keys.partition_point(|k| k.as_str() <= c),
            None => 0,
        };
        let mut contents: Vec<&str> = Vec::new();
        let mut prefixes: Vec<String> = Vec::new();
        let mut truncated = false;
        let mut last_token: Option<String> = None;
        let mut count = 0usize;
        for k in &keys[start..] {
            if !k.starts_with(prefix) {
                break;
            }
            let rest = &k[prefix.len()..];
            if !delimiter.is_empty()
                && let Some(pos) = rest.find(delimiter)
            {
                let cp = format!("{}{}", prefix, &rest[..pos + delimiter.len()]);
                if cursor.is_some_and(|c| cp.as_str() <= c) {
                    continue;
                }
                if prefixes.last().is_some_and(|p| p == &cp) {
                    continue;
                }
                if count >= max_keys {
                    truncated = true;
                    break;
                }
                last_token = Some(cp.clone());
                prefixes.push(cp);
                count += 1;
            } else {
                if count >= max_keys {
                    truncated = true;
                    break;
                }
                last_token = Some(k.clone());
                contents.push(k.as_str());
                count += 1;
            }
        }
        let pref_refs: Vec<&str> = prefixes.iter().map(String::as_str).collect();
        let xml = PageXml {
            prefix,
            max_keys: max_keys as i32,
            objects: contents.iter().map(|k| ObjectXml::stable(k)).collect(),
            common_prefixes: &pref_refs,
            truncated,
            next_token: if truncated {
                last_token.as_deref()
            } else {
                None
            },
            key_count: true,
            url_encoded: false,
        }
        .render();
        (xml, contents.len())
    }

    /// Compute the distribution of data-segment sizes by finding every initial
    /// segment `start-after` (data requests without `continuation-token`) and
    /// measuring the sorted key-index spans between adjacent segment starts.
    ///
    /// Skew is measured against `keys.len() / segs.min(concurrency)` so late
    /// runtime tail splits (which can raise `segs` past `-c 64` while keeping
    /// `max_span` unchanged) do not artificially penalize balanced partitions.
    fn segment_span_stats(
        keys: &[String],
        reqs: &[RecordedRequest],
        concurrency: usize,
    ) -> (usize, usize, f64) {
        let mut starts: Vec<usize> = vec![0];
        for r in reqs {
            if is_delimiter_probe(r) || is_single_key_probe(r) {
                continue;
            }
            if query(r, "continuation-token").is_none()
                && let Some(sa) = query(r, "start-after")
            {
                let idx = keys.partition_point(|k| k.as_str() <= sa);
                if idx > 0 && idx < keys.len() {
                    starts.push(idx);
                }
            }
        }
        starts.sort_unstable();
        starts.dedup();
        let mut max_span = 0usize;
        for w in starts.windows(2) {
            max_span = max_span.max(w[1] - w[0]);
        }
        if let Some(&last) = starts.last() {
            max_span = max_span.max(keys.len().saturating_sub(last));
        }
        let segs = starts.len();
        let denom_segs = segs.clamp(1, concurrency.max(1));
        let mean = keys.len() as f64 / denom_segs as f64;
        let skew = max_span as f64 / mean.max(1.0);
        (segs, max_span, skew)
    }

    // 1) Non-'/' structural separator flat buckets ('-' and '_').
    let words = [
        "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel", "india",
        "juliet", "kilo", "lima", "mike", "november", "oscar", "papa", "quebec", "romeo", "sierra",
        "tango",
    ];
    let mut dash_flat = Vec::with_capacity(10_020);
    for i in 0..10 {
        dash_flat.push(format!("dt=2025-12-01-item-{i:04}"));
    }
    for w in &words {
        for i in 0..500 {
            dash_flat.push(format!("dt=2025-12-02-{w}-{i:04}"));
        }
    }
    for i in 0..10 {
        dash_flat.push(format!("dt=2025-12-03-item-{i:04}"));
    }
    dash_flat.sort();

    // 2) Cross-window 1-page tail: 20,000 keys in 2025-* + 1,000 keys in 2026-*.
    let mut cross_window_1page_tail = Vec::with_capacity(21_000);
    for i in 0..20_000 {
        cross_window_1page_tail.push(format!("2025-{i:06}.parquet"));
    }
    for i in 0..1_000 {
        cross_window_1page_tail.push(format!("2026-{i:06}.parquet"));
    }
    cross_window_1page_tail.sort();

    // 3) Ultra-wide 52,560-prefix (6-year hourly) Hive bucket.
    let days_in_month = [31u32, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    let mut hive_52560 = Vec::with_capacity(52_560);
    for year in 2020u32..2026 {
        for (m_idx, &days) in days_in_month.iter().enumerate() {
            for day in 1..=days {
                for hour in 0u32..24 {
                    hive_52560.push(format!(
                        "dt={year}-{:02}-{day:02}-{hour:02}/part-0",
                        m_idx + 1
                    ));
                }
            }
        }
    }
    hive_52560.sort();

    // (label, keys, max_non_data_probes, min_segments, max_skew)
    // At `-c 64`, `discover_flat_boundaries_from_frontier_emitting` caps probes
    // at `63 * 6 = 378` (plus <= 43 sizing probes on non-numeric word buckets).
    let list_cases: [(&str, Vec<String>, usize, usize, f64); 3] = [
        ("non_slash_dash_flat_10k", dash_flat, 420, 6, 4.5),
        (
            "cross_window_20p_plus_1p_tail",
            cross_window_1page_tail,
            90,
            8,
            4.0,
        ),
        ("hive_52560_6yr_hourly", hive_52560, 280, 32, 5.5),
    ];

    for (label, keys, max_probes, min_segs, max_skew) in list_cases {
        let keys_arc = Arc::new(keys.clone());
        let k_h = Arc::clone(&keys_arc);
        let data_delay_ms: u64 = match label {
            "non_slash_dash_flat_10k" | "cross_window_20p_plus_1p_tail" => 5,
            "hive_52560_6yr_hourly" => 15,
            _ => 0,
        };
        let server = MockS3Server::start(move |req, _seq| {
            if data_delay_ms > 0 && !is_delimiter_probe(&req) && !is_single_key_probe(&req) {
                std::thread::sleep(Duration::from_millis(data_delay_ms));
            }
            let (xml, _) = standard_list_v2_xml(&k_h, &req);
            MockResponse::ok_xml(xml)
        });
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        let args = cli(
            &server,
            "list",
            &["s3://mock-bucket", "-c", "64", "-o", out.to_str().unwrap()],
        );
        let (code, stdout, stderr) = run_cli(&args, dir.path());
        let result = ok_result(code, &stdout, &stderr);
        assert_eq!(result["stats"]["objects"], keys.len(), "{label}: count");
        assert_eq!(sorted(dataset_keys(&out)), keys, "{label}: exact keys");

        let reqs = server.requests();
        let delim_probes = reqs.iter().filter(|r| is_delimiter_probe(r)).count();
        let single_key_probes = reqs.iter().filter(|r| is_single_key_probe(r)).count();
        let non_data_probes = delim_probes + single_key_probes;
        let (segs, max_span, skew) = segment_span_stats(&keys, &reqs, 64);
        eprintln!(
            "[skew-oracle] {label}: keys={} total_reqs={} non_data_probes={} (delim={}, sk={}) segs={} max_span={} skew={:.2}x",
            keys.len(),
            reqs.len(),
            non_data_probes,
            delim_probes,
            single_key_probes,
            segs,
            max_span,
            skew
        );
        assert!(
            non_data_probes <= max_probes,
            "{label}: non_data_probes={non_data_probes} exceeded {max_probes}"
        );
        assert!(
            segs >= min_segs,
            "{label}: segs={segs} below minimum concurrency fan-out {min_segs}"
        );
        assert!(
            skew <= max_skew,
            "{label}: max segment skew {skew:.2}x (max_span={max_span}, segs={segs}) exceeded {max_skew:.2}x; start_afters={:?}",
            reqs.iter()
                .filter(|r| !is_delimiter_probe(r)
                    && !is_single_key_probe(r)
                    && query(r, "continuation-token").is_none())
                .filter_map(|r| query(r, "start-after"))
                .collect::<Vec<_>>()
        );
        if label == "cross_window_20p_plus_1p_tail" {
            let tail_cuts = reqs
                .iter()
                .filter(|r| {
                    !is_delimiter_probe(r)
                        && !is_single_key_probe(r)
                        && query(r, "continuation-token").is_none()
                        && query(r, "start-after").is_some_and(|s| s.starts_with("2026-"))
                })
                .count();
            assert!(
                tail_cuts <= 3,
                "1-page 2026-* tail must not be slivered into many segments (got {tail_cuts})"
            );
        }
    }

    // 4) Bilateral right-heavy head-blocked diff:
    //    Left has 20 keys in `0000/` and 8,000 keys in `9999/`;
    //    Right has 8,000 keys in `0000/` and 8,000 keys in `9999/`.
    let mut left_keys = Vec::with_capacity(8_020);
    let mut right_keys = Vec::with_capacity(16_000);
    for i in 0..20 {
        left_keys.push(format!("0000/k-{i:06}.dat"));
    }
    for i in 0..8_000 {
        right_keys.push(format!("0000/k-{i:06}.dat"));
        left_keys.push(format!("9999/k-{i:06}.dat"));
        right_keys.push(format!("9999/k-{i:06}.dat"));
    }
    left_keys.sort();
    right_keys.sort();
    let l_arc = Arc::new(left_keys.clone());
    let r_arc = Arc::new(right_keys.clone());
    let server = MockS3Server::start(move |req, _seq| {
        if !is_delimiter_probe(&req) && !is_single_key_probe(&req) {
            std::thread::sleep(Duration::from_millis(5));
        }
        let keys = if req.path.starts_with("/left-bkt") {
            &l_arc
        } else {
            &r_arc
        };
        let (xml, _) = standard_list_v2_xml(keys, &req);
        MockResponse::ok_xml(xml)
    });
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("diff-out");
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left-bkt",
            "s3://right-bkt",
            "-c",
            "32",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let result = ok_result(code, &stdout, &stderr);
    assert_eq!(result["diff"]["equal"], 8_020);
    assert_eq!(result["diff"]["right_only"], 7_980);
    assert_eq!(result["diff"]["left_only"], 0);
    assert_eq!(result["diff"]["changed"], 0);
    let right_head_starts: std::collections::BTreeSet<String> = server
        .requests()
        .into_iter()
        .filter(|r| {
            r.path.starts_with("/right-bkt")
                && !is_delimiter_probe(r)
                && !is_single_key_probe(r)
                && query(r, "continuation-token").is_none()
        })
        .filter_map(|r| query(&r, "start-after").map(str::to_string))
        .filter(|s| s.starts_with("0000/"))
        .collect();
    eprintln!(
        "[bilateral-diff-oracle] right_head_starts_in_0000={}",
        right_head_starts.len()
    );
    assert!(
        !right_head_starts.is_empty(),
        "right-side blocking head (0000/) must be split without starvation"
    );
}

#[test]
fn local_mock_no_sign_request_works_without_credentials_for_list_diff_check_and_rejects_s3_output()
{
    let left_keys = sorted(vec!["a/1".into(), "a/2".into()]);
    let right_keys = sorted(vec!["a/1".into(), "a/3".into()]);
    let l_arc = Arc::new(left_keys);
    let r_arc = Arc::new(right_keys);
    let server = MockS3Server::start(move |request, _| {
        assert!(
            !request.headers.contains_key("authorization"),
            "--no-sign-request must NOT send Authorization header, got {:?}",
            request.headers
        );
        assert!(
            !request.headers.contains_key("x-amz-security-token"),
            "--no-sign-request must NOT send x-amz-security-token"
        );
        assert!(
            !request.headers.contains_key("x-amz-s3session-token"),
            "--no-sign-request must NOT send x-amz-s3session-token"
        );
        if request.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        let keys = if request.path.starts_with("/pub-right") {
            &r_arc
        } else {
            &l_arc
        };
        MockResponse::ok_xml(emulated_list(keys, &request.query))
    });

    let dir = tempfile::tempdir().unwrap();
    let run_unsigned = |args: &[String]| -> (i32, String, String) {
        let out = Command::new(env!("CARGO_BIN_EXE_s3tl"))
            .env_clear()
            .env("HOME", dir.path())
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .args(args)
            .output()
            .expect("run s3tl with cleared env");
        (
            out.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };

    // 1. list --no-sign-request
    let list_args = cli(
        &server,
        "list",
        &["s3://pub-left/", "--no-sign-request", "--no-auto-hints"],
    );
    let (code, stdout, stderr) = run_unsigned(&list_args);
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["stats"]["objects"], 2);

    // 2. diff --no-sign-request
    let diff_args = cli(
        &server,
        "diff",
        &[
            "s3://pub-left/",
            "s3://pub-right/",
            "--no-sign-request",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) = run_unsigned(&diff_args);
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["diff"]["equal"], 1);
    assert_eq!(res["diff"]["left_only"], 1);
    assert_eq!(res["diff"]["right_only"], 1);

    // 3. check --no-sign-request
    let check_args = cli(&server, "check", &["s3://pub-left/", "--no-sign-request"]);
    let (code, stdout, stderr) = run_unsigned(&check_args);
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["check"]["credentials"]["skipped"], "no_sign_request");
    assert_eq!(res["check"]["probe"]["overall_status"], "compatible");

    // 4. --no-sign-request + -o s3:// rejected cleanly with usage error (exit 2)
    let before_reqs = server.requests().len();
    let bad_args = cli(
        &server,
        "list",
        &[
            "s3://pub-left/",
            "-o",
            "s3://out-bucket/prefix/",
            "--no-sign-request",
        ],
    );
    let (code, stdout, stderr) = run_unsigned(&bad_args);
    let res = failed_result(code, &stdout, &stderr, 2, "usage.invalid_argument");
    assert!(
        res["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("--no-sign-request"),
        "expected crisp --no-sign-request usage error: {res}"
    );
    assert_eq!(
        server.requests().len(),
        before_reqs,
        "rejected combination must not issue any S3 requests"
    );
}

#[test]
fn local_mock_s3_express_directory_bucket_session_unordered_list_parquet_and_guards() {
    use parquet::file::reader::{FileReader, SerializedFileReader};

    let express_bucket = "my-data--use1-az4--x-s3";
    let out_bucket = "my-out--use1-az4--x-s3";
    let session_modes = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let session_modes_srv = Arc::clone(&session_modes);
    let data_reqs = Arc::new(AtomicUsize::new(0));
    let data_reqs_srv = Arc::clone(&data_reqs);

    let server = MockS3Server::start(move |request, _| {
        // Handle CreateSession: GET /<bucket>?session=
        if request.method == "GET" && request.query.contains_key("session") {
            let auth = request
                .headers
                .get("authorization")
                .cloned()
                .unwrap_or_default();
            assert!(
                auth.contains("/s3express/aws4_request"),
                "CreateSession must sign with service=s3express, got: {auth}"
            );
            let mode = request
                .headers
                .get("x-amz-create-session-mode")
                .cloned()
                .unwrap_or_default();
            session_modes_srv
                .lock()
                .unwrap()
                .push((request.path.clone(), mode.clone()));
            let tok = if mode == "ReadWrite" {
                "express-rw-token"
            } else {
                "express-ro-token"
            };
            return MockResponse::ok_xml(format!(
                r#"<?xml version="1.0" encoding="UTF-8"?>
<CreateSessionResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Credentials>
    <AccessKeyId>ASIAEXPRESSKEY</AccessKeyId>
    <SecretAccessKey>express-secret-key</SecretAccessKey>
    <SessionToken>{tok}</SessionToken>
    <Expiration>2099-01-01T00:00:00Z</Expiration>
  </Credentials>
</CreateSessionResult>"#
            ));
        }

        // Verify data-plane requests carry x-amz-s3session-token and s3express scope.
        let auth = request
            .headers
            .get("authorization")
            .cloned()
            .unwrap_or_default();
        assert!(
            auth.contains("/s3express/aws4_request"),
            "S3 Express data plane must sign with service=s3express, got: {auth}"
        );
        assert!(
            !request.headers.contains_key("x-amz-security-token"),
            "S3 Express data plane must use x-amz-s3session-token, not x-amz-security-token"
        );
        let sess_tok = request
            .headers
            .get("x-amz-s3session-token")
            .cloned()
            .unwrap_or_default();

        if request.path.starts_with(&format!("/{out_bucket}")) {
            assert_eq!(sess_tok, "express-rw-token");
            if request.method == "PUT" {
                return MockResponse::empty_ok().with_header("ETag", "\"deadbeef\"");
            }
            // Empty output prefix check
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None));
        }

        assert_eq!(sess_tok, "express-ro-token");
        assert!(
            !request.query.contains_key("start-after"),
            "S3 Express must never send start-after: {:?}",
            request.query
        );
        if request.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        data_reqs_srv.fetch_add(1, Ordering::SeqCst);
        // Deliberately non-lexicographical multi-page directory bucket order!
        if request.query.get("continuation-token").map(String::as_str) == Some("tok-p2") {
            MockResponse::ok_xml(list_bucket_xml(
                "",
                1000,
                &["b/second.dat", "y/fifth.dat"],
                &[],
                false,
                None,
            ))
        } else if request.query.get("max-keys").map(String::as_str) == Some("1") {
            MockResponse::ok_xml(list_bucket_xml(
                "",
                1,
                &["z/last.dat"],
                &[],
                true,
                Some("tok-p2"),
            ))
        } else {
            MockResponse::ok_xml(list_bucket_xml(
                "",
                1000,
                &["z/last.dat", "a/first.dat", "m/mid.dat"],
                &[],
                true,
                Some("tok-p2"),
            ))
        }
    });

    let dir = tempfile::tempdir().unwrap();

    // 1. --dry-run resolves regional S3 Express endpoint & single_segment partitioning.
    let dry_args = vec![
        "list".to_string(),
        format!("s3://{express_bucket}/"),
        "--region".to_string(),
        "us-east-1".to_string(),
        "--dry-run".to_string(),
    ];
    let (code, stdout, stderr) = run_cli(&dry_args, dir.path());
    assert_eq!(code, 0, "stderr={stderr}");
    let dry: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(dry["status"], "planned");
    assert_eq!(dry["plan"]["partitioning"], "directory_tree");
    assert_eq!(
        dry["plan"]["request_url"],
        format!("https://{express_bucket}.s3express-use1-az4.us-east-1.amazonaws.com/")
    );

    let check_dry_args = vec![
        "check".to_string(),
        format!("s3://{express_bucket}/"),
        "--region".to_string(),
        "us-east-1".to_string(),
        "--dry-run".to_string(),
    ];
    let (code, stdout, stderr) = run_cli(&check_dry_args, dir.path());
    assert_eq!(code, 0, "stderr={stderr}");
    let cdry: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(cdry["status"], "planned");
    assert_eq!(
        cdry["check"]["request_url"],
        format!("https://{express_bucket}.s3express-use1-az4.us-east-1.amazonaws.com/")
    );

    // 2. Live list to local Parquet dir: CreateSession(ReadOnly), unordered pages succeed,
    //    and Parquet RowGroup honestly omits `sorting_columns` while preserving all 5 keys.
    let out_dir = dir.path().join("express-parquet");
    let list_args = cli(
        &server,
        "list",
        &[
            &format!("s3://{express_bucket}/"),
            "-o",
            out_dir.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&list_args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["stats"]["objects"], 5);
    assert_eq!(data_reqs.load(Ordering::SeqCst), 2);
    {
        let modes = session_modes.lock().unwrap();
        assert_eq!(modes.len(), 1, "CreateSession must be cached per client");
        assert_eq!(modes[0].1, "ReadOnly");
    }

    let part_path = part_files(&out_dir)[0].clone();
    let pq_bytes = std::fs::read(&part_path).expect("read committed part");
    let reader = SerializedFileReader::new(bytes::Bytes::from(pq_bytes)).unwrap();
    assert_eq!(reader.metadata().file_metadata().num_rows(), 5);
    assert_eq!(
        reader.metadata().row_group(0).sorting_columns(),
        None,
        "unsorted S3 Express Parquet Row Group must honestly omit sorting_columns"
    );

    // 3. List with `-o s3://<express-out>/out/` uses ReadWrite ONLY for the output bucket.
    let s3out_args = cli(
        &server,
        "list",
        &[
            &format!("s3://{express_bucket}/"),
            "-o",
            &format!("s3://{out_bucket}/out/"),
        ],
    );
    let (code, stdout, stderr) = run_cli(&s3out_args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["stats"]["objects"], 5);
    {
        let modes = session_modes.lock().unwrap();
        assert!(
            modes
                .iter()
                .any(|(p, m)| p.contains(out_bucket) && m == "ReadWrite"),
            "S3 Express output must request ReadWrite session: {modes:?}"
        );
    }

    // 4. `s3tl check` against S3 Express directory bucket succeeds and marks start_after & versions unsupported.
    let check_args = cli(&server, "check", &[&format!("s3://{express_bucket}/")]);
    let (code, stdout, stderr) = run_cli(&check_args, dir.path());
    let cres = ok_result(code, &stdout, &stderr);
    assert_eq!(cres["check"]["probe"]["overall_status"], "compatible");
    assert_eq!(
        cres["check"]["probe"]["capabilities"]["start_after"]["status"],
        "unsupported"
    );
    assert_eq!(
        cres["check"]["probe"]["capabilities"]["versions"]["status"],
        "unsupported"
    );

    // 5. `diff` and `list --versions` on S3 Express fail fast upfront with endpoint.unsupported.
    let before = server.requests().len();
    let diff_args = cli(
        &server,
        "diff",
        &[&format!("s3://{express_bucket}/"), "s3://regular-bucket/"],
    );
    let (code, stdout, stderr) = run_cli(&diff_args, dir.path());
    failed_result(code, &stdout, &stderr, 3, "endpoint.unsupported");

    let ver_args = cli(
        &server,
        "list",
        &[&format!("s3://{express_bucket}/"), "--versions"],
    );
    let (code, stdout, stderr) = run_cli(&ver_args, dir.path());
    failed_result(code, &stdout, &stderr, 3, "endpoint.unsupported");
    assert_eq!(
        server.requests().len(),
        before,
        "unsupported S3 Express diff/--versions must fail before network I/O"
    );
}

#[cfg(unix)]
#[test]
fn local_mock_https_ca_bundle_and_smart_path_style_fallback() {
    use rustls::pki_types::pem::PemObject as _;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};

    let dir = tempfile::tempdir().unwrap();
    let ca_key = dir.path().join("ca.key");
    let ca_pem = dir.path().join("ca.pem");
    let srv_key = dir.path().join("srv.key");
    let srv_csr = dir.path().join("srv.csr");
    let srv_pem = dir.path().join("srv.pem");
    let ext_cfg = dir.path().join("san.cnf");
    // Server cert is valid for `127.0.0.1`, `minio.corp.internal`,
    // `oss-bucket.minio.corp.internal`, and `denied-bucket.minio.corp.internal`
    // (NOT `tls-bucket.minio.corp.internal`!).
    std::fs::write(
        &ext_cfg,
        "subjectAltName=IP:127.0.0.1,DNS:minio.corp.internal,DNS:oss-bucket.minio.corp.internal,DNS:denied-bucket.minio.corp.internal\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n",
    )
    .unwrap();

    let run_openssl = |args: &[&str]| {
        let status = Command::new("openssl")
            .args(args)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .status()
            .expect("invoke openssl");
        assert!(status.success(), "openssl {:?} failed", args);
    };
    run_openssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        ca_key.to_str().unwrap(),
        "-out",
        ca_pem.to_str().unwrap(),
        "-days",
        "1",
        "-subj",
        "/CN=s3tl-test-ca",
    ]);
    run_openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        srv_key.to_str().unwrap(),
        "-out",
        srv_csr.to_str().unwrap(),
        "-subj",
        "/CN=minio.corp.internal",
    ]);
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        srv_csr.to_str().unwrap(),
        "-CA",
        ca_pem.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        srv_pem.to_str().unwrap(),
        "-days",
        "1",
        "-extfile",
        ext_cfg.to_str().unwrap(),
    ]);

    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&srv_pem)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_file(&srv_key).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server_cfg = Arc::new(
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap(),
    );

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_srv = Arc::clone(&stop);
    let paths_seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let paths_srv = Arc::clone(&paths_seen);

    let handle = thread::spawn(move || {
        while !stop_srv.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((tcp, _)) => {
                    let _ = tcp.set_nonblocking(false);
                    let _ = tcp.set_read_timeout(Some(Duration::from_secs(2)));
                    let _ = tcp.set_write_timeout(Some(Duration::from_secs(2)));
                    let cfg = Arc::clone(&server_cfg);
                    let paths = Arc::clone(&paths_srv);
                    thread::spawn(move || {
                        let Ok(conn) = rustls::ServerConnection::new(cfg) else {
                            return;
                        };
                        let mut tls = rustls::StreamOwned::new(conn, tcp);
                        let mut buf = [0u8; 8192];
                        let Ok(n) = tls.read(&mut buf) else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        let req_text = String::from_utf8_lossy(&buf[..n]);
                        let first_line = req_text.lines().next().unwrap_or("");
                        let host_hdr = req_text
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("host").then(|| v.trim().to_string())
                            })
                            .unwrap_or_default();
                        let mut parts = first_line.split_whitespace();
                        let method = parts.next().unwrap_or("GET");
                        let target = parts.next().unwrap_or("/");
                        paths
                            .lock()
                            .unwrap()
                            .push(format!("{method} {host_hdr} {target}"));
                        let resp = if host_hdr.starts_with("denied-bucket.")
                            || target.starts_with("/denied-bucket")
                        {
                            let body = if method == "HEAD" {
                                String::new()
                            } else {
                                "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>".to_string()
                            };
                            format!(
                                "HTTP/1.1 403 Forbidden\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            )
                        } else {
                            let body = if method == "HEAD" {
                                String::new()
                            } else if target.contains("start-after=") {
                                list_bucket_xml("", 1000, &[], &[], false, None)
                            } else {
                                list_bucket_xml("", 1000, &["tls/ok.dat"], &[], false, None)
                            };
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            )
                        };
                        let _ = tls.write_all(resp.as_bytes());
                        let _ = tls.flush();
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });

    // Local offline HTTP CONNECT proxy tunneling `*.minio.corp.internal` to `127.0.0.1:<port>`.
    let proxy_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_port = proxy_listener.local_addr().unwrap().port();
    proxy_listener.set_nonblocking(true).unwrap();
    let stop_proxy = Arc::clone(&stop);
    let proxy_handle = thread::spawn(move || {
        while !stop_proxy.load(Ordering::Relaxed) {
            match proxy_listener.accept() {
                Ok((mut client, _)) => {
                    thread::spawn(move || {
                        let _ = client.set_nonblocking(false);
                        let _ = client.set_read_timeout(Some(Duration::from_secs(2)));
                        let _ = client.set_write_timeout(Some(Duration::from_secs(2)));
                        let mut header_buf = Vec::new();
                        let mut byte = [0u8; 1];
                        while !header_buf.ends_with(b"\r\n\r\n") && header_buf.len() < 4096 {
                            match client.read(&mut byte) {
                                Ok(1) => header_buf.push(byte[0]),
                                _ => return,
                            }
                        }
                        if !header_buf.starts_with(b"CONNECT ") {
                            return;
                        }
                        let Ok(upstream) = std::net::TcpStream::connect(("127.0.0.1", port)) else {
                            return;
                        };
                        let _ = upstream.set_read_timeout(Some(Duration::from_secs(2)));
                        let _ = upstream.set_write_timeout(Some(Duration::from_secs(2)));
                        if client
                            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                            .is_err()
                        {
                            return;
                        }
                        let mut c_read = client.try_clone().unwrap();
                        let mut u_write = upstream.try_clone().unwrap();
                        let mut u_read = upstream;
                        let mut c_write = client;
                        let t1 = thread::spawn(move || {
                            let _ = std::io::copy(&mut c_read, &mut u_write);
                            let _ = u_write.shutdown(std::net::Shutdown::Write);
                        });
                        let _ = std::io::copy(&mut u_read, &mut c_write);
                        let _ = c_write.shutdown(std::net::Shutdown::Write);
                        let _ = t1.join();
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });

    let ip_ep = format!("https://127.0.0.1:{port}");
    let proxy_url = format!("http://127.0.0.1:{proxy_port}");
    let base_args_for = |bucket: &str, ep: &str| {
        vec![
            "list".to_string(),
            format!("s3://{bucket}/"),
            "--endpoint-url".to_string(),
            ep.to_string(),
            "--region".to_string(),
            "us-east-1".to_string(),
            "--no-auto-hints".to_string(),
        ]
    };

    // (a) Without AWS_CA_BUNDLE: self-signed CA fails TLS cleanly (exit 3).
    let out = mock_command(dir.path(), &[])
        .args(base_args_for("tls-bucket", &ip_ep))
        .output()
        .unwrap();
    let res = failed_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
        3,
        "endpoint.tls_error",
    );
    assert_eq!(res["error"]["retryable"], false);

    // (b) With AWS_CA_BUNDLE=<ca.pem>: succeeds over HTTPS!
    let out = mock_command(dir.path(), &[("AWS_CA_BUNDLE", ca_pem.to_str().unwrap())])
        .args(base_args_for("tls-bucket", &ip_ep))
        .output()
        .unwrap();
    let res = ok_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
    );
    assert_eq!(res["stats"]["objects"], 1);

    // (c) With profile `ca_bundle` in AWS_CONFIG_FILE (and NO AWS_CA_BUNDLE env): succeeds!
    let aws_cfg = dir.path().join("aws-config");
    std::fs::write(
        &aws_cfg,
        format!("[default]\nca_bundle = {}\n", ca_pem.display()),
    )
    .unwrap();
    let out = mock_command(
        dir.path(),
        &[("AWS_CONFIG_FILE", aws_cfg.to_str().unwrap())],
    )
    .args(base_args_for("tls-bucket", &ip_ep))
    .output()
    .unwrap();
    let res = ok_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
    );
    assert_eq!(res["stats"]["objects"], 1);

    // (d) Missing AWS_CA_BUNDLE fails fast (exit 3) without silently falling back to system roots!
    let missing_ca = dir.path().join("does-not-exist.pem");
    let out = mock_command(
        dir.path(),
        &[("AWS_CA_BUNDLE", missing_ca.to_str().unwrap())],
    )
    .args(base_args_for("tls-bucket", &ip_ep))
    .output()
    .unwrap();
    failed_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
        3,
        "endpoint.tls_error",
    );

    // (e) Smart Path-Style fallback on custom domain `https://minio.corp.internal:9443`
    //     whose cert matches `minio.corp.internal` (NOT `tls-bucket.minio.corp.internal`):
    //     `--dry-run` stays deterministic (`path_style == false`, zero network I/O),
    //     while real `list` and `check` detect TlsHostnameMismatch and lock to `path_style == true`.
    let host_ep = "https://minio.corp.internal:9443";
    let mut dry_args = base_args_for("tls-bucket", host_ep);
    dry_args.push("--dry-run".to_string());
    let out = mock_command(dir.path(), &[])
        .args(&dry_args)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    let dry_res: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(dry_res["status"], "planned");
    assert_eq!(dry_res["source"]["path_style"], false);

    let out = mock_command(
        dir.path(),
        &[
            ("AWS_CA_BUNDLE", ca_pem.to_str().unwrap()),
            ("HTTPS_PROXY", proxy_url.as_str()),
        ],
    )
    .args(base_args_for("tls-bucket", host_ep))
    .output()
    .unwrap();
    let res = ok_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
    );
    assert_eq!(res["stats"]["objects"], 1);
    assert_eq!(
        res["source"]["path_style"], true,
        "list must lock session to path_style=true after vhost TLS mismatch: {res}"
    );

    // `s3tl check` performs the same smart fallback cleanly.
    let out = mock_command(
        dir.path(),
        &[
            ("AWS_CA_BUNDLE", ca_pem.to_str().unwrap()),
            ("HTTPS_PROXY", proxy_url.as_str()),
        ],
    )
    .args([
        "check",
        "s3://tls-bucket/",
        "--endpoint-url",
        host_ep,
        "--region",
        "us-east-1",
    ])
    .output()
    .unwrap();
    let cres = ok_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
    );
    assert_eq!(cres["check"]["path_style"], true);
    assert_eq!(cres["check"]["probe"]["addressing_style"], "path");

    // (f) Virtual-hosted compatible endpoint (`oss-bucket.minio.corp.internal` in SAN)
    //     stays virtual-hosted (`path_style == false`) without falling back.
    let out = mock_command(
        dir.path(),
        &[
            ("AWS_CA_BUNDLE", ca_pem.to_str().unwrap()),
            ("HTTPS_PROXY", proxy_url.as_str()),
        ],
    )
    .args(base_args_for("oss-bucket", host_ep))
    .output()
    .unwrap();
    let ores = ok_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
    );
    assert_eq!(ores["stats"]["objects"], 1);
    assert_eq!(ores["source"]["path_style"], false);

    // (g) HTTP 403 AccessDenied on virtual-hosted MUST NOT trigger path-style fallback!
    paths_seen.lock().unwrap().clear();
    let out = mock_command(
        dir.path(),
        &[
            ("AWS_CA_BUNDLE", ca_pem.to_str().unwrap()),
            ("HTTPS_PROXY", proxy_url.as_str()),
        ],
    )
    .args(base_args_for("denied-bucket", host_ep))
    .output()
    .unwrap();
    let dres = failed_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
        3,
        "auth.access_denied",
    );
    assert_eq!(dres["source"]["path_style"], false);
    assert!(
        paths_seen
            .lock()
            .unwrap()
            .iter()
            .all(|p| !p.contains("/denied-bucket")),
        "403 AccessDenied must not fall back to path-style: {:?}",
        paths_seen.lock().unwrap()
    );

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
    let _ = proxy_handle.join();
}

#[test]
fn local_mock_credentials_precedence_profile_endpoint_fips_and_missing_profile() {
    let seen_auth = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_auth_srv = Arc::clone(&seen_auth);
    let server = MockS3Server::start(move |request, _| {
        if let Some(auth) = request.headers.get("authorization") {
            seen_auth_srv.lock().unwrap().push(auth.clone());
        }
        MockResponse::ok_xml(list_bucket_xml("", 1000, &["ok.dat"], &[], false, None))
    });

    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("aws-config");
    let creds = dir.path().join("aws-credentials");
    let fake_token = dir.path().join("eks-token");
    std::fs::write(&fake_token, "fake-oidc-jwt").unwrap();
    std::fs::write(
        &cfg,
        format!(
            "\
[default]
region = us-east-1
endpoint_url = {}

[profile r2] # inline comment on section header
region = us-west-2
services = r2-svc

[profile fips-prof]
region = us-gov-west-1
use_fips_endpoint = true

[services r2-svc]
s3 =
  endpoint_url = {}
",
            server.endpoint(),
            server.endpoint()
        ),
    )
    .unwrap();
    std::fs::write(
        &creds,
        "\
[default]
aws_access_key_id = AKIA_DEFAULT_USER
aws_secret_access_key = secret-default

[r2] # inline comment must not overwrite default
aws_access_key_id = AKIA_R2_PROFILE
aws_secret_access_key = secret-r2
",
    )
    .unwrap();

    // Helper: clean hermetic command without injected AWS_ACCESS_KEY_ID/SECRET so
    // profile, WebIdentity, and endpoint_url resolution are exercised directly.
    let clean_cmd = |extra: &[(&str, &str)]| {
        let mut cmd = common::hermetic_command(dir.path());
        cmd.current_dir(dir.path())
            .env_remove("AWS_ACCESS_KEY_ID")
            .env_remove("AWS_SECRET_ACCESS_KEY")
            .env_remove("AWS_SESSION_TOKEN")
            .env_remove("AWS_REGION")
            .env_remove("AWS_DEFAULT_REGION")
            .env_remove("AWS_ROLE_ARN")
            .env_remove("AWS_WEB_IDENTITY_TOKEN_FILE")
            .env_remove("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
            .env_remove("AWS_CONTAINER_CREDENTIALS_FULL_URI")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_CONFIG_FILE", &cfg)
            .env("AWS_SHARED_CREDENTIALS_FILE", &creds)
            .envs(FAST_ENV.iter().copied())
            .envs(extra.iter().copied());
        cmd
    };

    // 1. P0-4a + P1-3: default profile uses AKIA_DEFAULT_USER and profile `endpoint_url`
    //    (NO `--endpoint-url` flag needed; inline comment on `[r2]` did NOT hijack `[default]`).
    let out = clean_cmd(&[])
        .args(["list", "s3://mock-bucket/", "--no-auto-hints"])
        .output()
        .unwrap();
    let res = ok_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
    );
    assert_eq!(res["stats"]["objects"], 1);
    assert_eq!(res["source"]["endpoint_url"], server.endpoint());
    assert!(
        seen_auth
            .lock()
            .unwrap()
            .iter()
            .any(|a| a.contains("Credential=AKIA_DEFAULT_USER/")),
        "expected default profile key, got {:?}",
        seen_auth.lock().unwrap()
    );

    // 2. P0-4b + P1-3: Explicit `AWS_PROFILE=r2` takes precedence over ambient EKS IRSA
    //    (`AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN`) AND honors `[services r2-svc] s3.endpoint_url`.
    seen_auth.lock().unwrap().clear();
    let out = clean_cmd(&[
        ("AWS_PROFILE", "r2"),
        ("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/eks-pod"),
        ("AWS_WEB_IDENTITY_TOKEN_FILE", fake_token.to_str().unwrap()),
    ])
    .args(["list", "s3://mock-bucket/", "--no-auto-hints"])
    .output()
    .unwrap();
    let res = ok_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
    );
    assert_eq!(res["stats"]["objects"], 1);
    assert_eq!(res["source"]["endpoint_url"], server.endpoint());
    assert!(
        seen_auth
            .lock()
            .unwrap()
            .iter()
            .any(|a| a.contains("Credential=AKIA_R2_PROFILE/")),
        "explicit AWS_PROFILE=r2 must beat EKS WebIdentity: {:?}",
        seen_auth.lock().unwrap()
    );

    // 3. P1-5b: Typo'd explicit `AWS_PROFILE=prod-typo` fails fast with credentials_provider
    //    error instead of silently falling back to WebIdentity / container / IMDS roles.
    let out = clean_cmd(&[
        ("AWS_PROFILE", "prod-typo"),
        ("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/eks-pod"),
        ("AWS_WEB_IDENTITY_TOKEN_FILE", fake_token.to_str().unwrap()),
    ])
    .args([
        "check",
        "s3://mock-bucket/",
        "--endpoint-url",
        &server.endpoint(),
    ])
    .output()
    .unwrap();
    let fres = failed_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
        3,
        "auth.credentials_error",
    );
    assert!(
        fres["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("prod-typo"),
        "expected missing profile name in error: {fres}"
    );

    // 4. P1-5a: FIPS endpoints via `AWS_USE_FIPS_ENDPOINT=true` and profile `use_fips_endpoint`,
    //    plus upfront rejection of invalid boolean and FIPS + S3 Express.
    let out = clean_cmd(&[("AWS_PROFILE", "fips-prof")])
        .args(["list", "s3://gov-bucket/", "--dry-run"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    let dry: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        dry["plan"]["request_url"],
        "https://gov-bucket.s3-fips.us-gov-west-1.amazonaws.com/"
    );

    let out = clean_cmd(&[("AWS_USE_FIPS_ENDPOINT", "true")])
        .args([
            "check",
            "s3://my-bucket/",
            "--region",
            "us-east-1",
            "--dry-run",
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    let cdry: Value = serde_json::from_slice(&out.stdout).unwrap();
    // default profile sets endpoint_url, so test without profile config file for AWS FIPS:
    assert!(cdry["check"]["request_url"].is_string());

    let mut aws_fips_cmd = common::hermetic_command(dir.path());
    aws_fips_cmd
        .current_dir(dir.path())
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_USE_FIPS_ENDPOINT", "true")
        .args([
            "list",
            "s3://my-bucket/",
            "--region",
            "us-east-1",
            "--dry-run",
        ]);
    let out = aws_fips_cmd.output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    let fips_dry: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        fips_dry["plan"]["request_url"],
        "https://my-bucket.s3-fips.us-east-1.amazonaws.com/"
    );

    // Invalid boolean value fails fast with exit 2.
    let mut bad_fips = common::hermetic_command(dir.path());
    bad_fips
        .current_dir(dir.path())
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_USE_FIPS_ENDPOINT", "maybe")
        .args([
            "list",
            "s3://my-bucket/",
            "--region",
            "us-east-1",
            "--dry-run",
        ]);
    let out = bad_fips.output().unwrap();
    failed_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
        2,
        "usage.invalid_endpoint",
    );

    // FIPS + S3 Express directory bucket fails fast with exit 2.
    let mut express_fips = common::hermetic_command(dir.path());
    express_fips
        .current_dir(dir.path())
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_USE_FIPS_ENDPOINT", "true")
        .args([
            "list",
            "s3://my-data--use1-az4--x-s3/",
            "--region",
            "us-east-1",
            "--dry-run",
        ]);
    let out = express_fips.output().unwrap();
    failed_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
        2,
        "usage.invalid_endpoint",
    );
}

#[cfg(unix)]
#[test]
fn local_mock_slow_credential_process_exceeding_s3_timeout_succeeds_in_list_and_check() {
    // Regression for P1-1: `S3TL_TIMEOUT_SECS=1` sets the per-page S3 timeout to 1s,
    // while `credential_process` takes 2s (simulating MFA / browser SSO login > 10s).
    // Both `check` and `list` must wait for credential resolution on its dedicated
    // budget instead of aborting at 1s and spinning retries.
    let server = MockS3Server::start(|request, _| {
        let keys: &[&str] = if query(&request, "start-after").is_some() {
            &[]
        } else {
            &["slow-cred.dat"]
        };
        MockResponse::ok_xml(list_bucket_xml("", 1000, keys, &[], false, None))
    });
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("aws-config");
    std::fs::write(
        &cfg,
        "[default]\nregion = us-east-1\ncredential_process = sh -c 'sleep 2; printf \"%s\" \"{\\\"Version\\\":1,\\\"AccessKeyId\\\":\\\"AKIA_SLOW_PROC\\\",\\\"SecretAccessKey\\\":\\\"secret-slow\\\"}\"'\n",
    )
    .unwrap();

    let run_with_slow_cred = |args: &[&str]| {
        let mut cmd = common::hermetic_command(dir.path());
        cmd.current_dir(dir.path())
            .env_remove("AWS_ACCESS_KEY_ID")
            .env_remove("AWS_SECRET_ACCESS_KEY")
            .env_remove("AWS_SESSION_TOKEN")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_CONFIG_FILE", &cfg)
            .env("S3TL_TIMEOUT_SECS", "1")
            .env("S3TL_MAX_ATTEMPTS", "2")
            .env("S3TL_BACKOFF_SECS", "0")
            .args(args);
        cmd.output().unwrap()
    };

    let ep = server.endpoint();
    let out = run_with_slow_cred(&["check", "s3://mock-bucket/", "--endpoint-url", &ep]);
    let cres = ok_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
    );
    assert_eq!(cres["check"]["credentials"]["found"], true);

    let out = run_with_slow_cred(&[
        "list",
        "s3://mock-bucket/",
        "--endpoint-url",
        &ep,
        "--no-auto-hints",
    ]);
    let lres = ok_result(
        out.status.code().unwrap_or(-1),
        &String::from_utf8_lossy(&out.stdout),
        &String::from_utf8_lossy(&out.stderr),
    );
    assert_eq!(lres["stats"]["objects"], 1);
    assert_eq!(lres["stats"]["timeouts"], 0);
}

#[cfg(unix)]
#[test]
fn local_mock_sparse_diff_sigkill_preserves_wal_and_resumes_exact() {
    // Regression for P1-2: a sparse diff (5,000 equal keys + 2 differing keys across
    // 6 pages) with `S3TL_WAL_PART_ROWS=100` must durably flush WAL progress during
    // equal-key traversal so `SIGKILL` leaves a valid `_checkpoint` and `--resume`
    // finishes with exact diff keys and cumulative counts.
    let mut left_keys = Vec::with_capacity(5002);
    let mut right_keys = Vec::with_capacity(5002);
    left_keys.push("k-00000-left-only".to_string());
    for i in 1..=5000 {
        let k = format!("k-{i:05}");
        left_keys.push(k.clone());
        right_keys.push(k);
    }
    right_keys.push("k-99999-right-only".to_string());
    left_keys.sort();
    right_keys.sort();

    let gate = Arc::new(AtomicBool::new(true));
    let gate_srv = Arc::clone(&gate);
    let lk = Arc::new(left_keys);
    let rk = Arc::new(right_keys);
    let server = MockS3Server::start(move |request, _| {
        let is_left = request.path.starts_with("/left");
        let keys = if is_left { &lk } else { &rk };
        let after = query(&request, "continuation-token")
            .or_else(|| query(&request, "start-after"))
            .unwrap_or("");
        if gate_srv.load(Ordering::Acquire) && after >= "k-04500" {
            for _ in 0..200 {
                if !gate_srv.load(Ordering::Acquire) {
                    break;
                }
                thread::sleep(Duration::from_millis(25));
            }
        }
        let max: usize = query(&request, "max-keys")
            .and_then(|m| m.parse().ok())
            .unwrap_or(1000);
        let rest: Vec<&str> = keys
            .iter()
            .map(String::as_str)
            .filter(|k| *k > after)
            .take(max + 1)
            .collect();
        let truncated = rest.len() > max;
        let page = &rest[..rest.len().min(max)];
        let next = page.last().copied().filter(|_| truncated);
        MockResponse::ok_xml(list_bucket_xml_stable(page, &[], truncated, next))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("diff-out");
    let mut child = mock_command(dir.path(), &[("S3TL_WAL_PART_ROWS", "100")])
        .args([
            "diff",
            "s3://left/",
            "s3://right/",
            "--endpoint-url",
            &server.endpoint(),
            "--no-auto-hints",
            "-o",
            out.to_str().unwrap(),
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();

    // Wait for `_checkpoint` to appear durably during equal-key traversal.
    let wal_path = checkpoint_path(&out);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while std::time::Instant::now() < deadline {
        if wal_path.exists() && std::fs::metadata(&wal_path).is_ok_and(|m| m.len() > 0) {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        wal_path.exists(),
        "sparse diff must persist _checkpoint before SIGKILL"
    );

    // Send hard SIGKILL, release gate, and verify `--resume` completes cleanly.
    let _ = child.kill();
    let _ = child.wait();
    gate.store(false, Ordering::Release);

    let resume_args = cli(
        &server,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "--no-auto-hints",
            "-o",
            out.to_str().unwrap(),
            "--resume",
        ],
    );
    let (code, stdout, stderr) =
        run_cli_with_env(&resume_args, dir.path(), &[("S3TL_WAL_PART_ROWS", "100")]);
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["resume"]["resumed"], true);
    assert_eq!(res["diff"]["left_only"], 1);
    assert_eq!(res["diff"]["right_only"], 1);
    assert_eq!(res["diff"]["changed"], 0);
    assert_eq!(res["diff"]["equal"], 5000);
    let mut keys = dataset_keys(&out);
    keys.sort();
    assert_eq!(keys, vec!["k-00000-left-only", "k-99999-right-only"]);

    // Also test a pure zero-diff run (0 differing rows, 5,000 identical keys)
    // to verify zero-part WAL progress commits survive SIGKILL + --resume.
    gate.store(true, Ordering::Release);
    let out_zero = dir.path().join("zero-diff-out");
    let mut child_zero = mock_command(dir.path(), &[("S3TL_WAL_PART_ROWS", "100")])
        .args([
            "diff",
            "s3://right/",
            "s3://right/",
            "--endpoint-url",
            &server.endpoint(),
            "--no-auto-hints",
            "-o",
            out_zero.to_str().unwrap(),
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let wal_zero = checkpoint_path(&out_zero);
    let deadline_zero = std::time::Instant::now() + Duration::from_secs(10);
    while std::time::Instant::now() < deadline_zero {
        if wal_zero.exists() && std::fs::metadata(&wal_zero).is_ok_and(|m| m.len() > 0) {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        wal_zero.exists(),
        "zero-diff must persist _checkpoint before SIGKILL"
    );
    let _ = child_zero.kill();
    let _ = child_zero.wait();
    gate.store(false, Ordering::Release);

    let resume_zero = cli(
        &server,
        "diff",
        &[
            "s3://right/",
            "s3://right/",
            "--no-auto-hints",
            "-o",
            out_zero.to_str().unwrap(),
            "--resume",
        ],
    );
    let (code, stdout, stderr) =
        run_cli_with_env(&resume_zero, dir.path(), &[("S3TL_WAL_PART_ROWS", "100")]);
    let res_zero = ok_result(code, &stdout, &stderr);
    assert_eq!(res_zero["resume"]["resumed"], true);
    assert_eq!(res_zero["diff"]["left_only"], 0);
    assert_eq!(res_zero["diff"]["right_only"], 0);
    assert_eq!(res_zero["diff"]["changed"], 0);
    assert_eq!(res_zero["diff"]["equal"], 5001);
}

#[test]
fn local_mock_s3_express_transient_error_retries_with_continuation_token_never_start_after() {
    // Regression for P1-6: when page 2 of an unordered S3 Express directory bucket
    // hits a transient 503, `s3tl` must retry using `continuation-token=p2` and NEVER
    // fall back to `start-after` (which drops unordered keys on filtering endpoints
    // and is unsupported on real AWS S3 Express).
    let page2_failed_once = Arc::new(AtomicBool::new(false));
    let page2_flag = Arc::clone(&page2_failed_once);
    let saw_start_after = Arc::new(AtomicBool::new(false));
    let saw_sa_srv = Arc::clone(&saw_start_after);

    let server = MockS3Server::start(move |request, _| {
        if request.method == "GET" && request.query.contains_key("session") {
            let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<CreateSessionResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Credentials>
    <AccessKeyId>ASIAEXPRESSTOKEN</AccessKeyId>
    <SecretAccessKey>express-secret-key</SecretAccessKey>
    <SessionToken>express-session-tok-retry</SessionToken>
    <Expiration>2099-01-01T00:00:00Z</Expiration>
  </Credentials>
</CreateSessionResult>"#;
            return MockResponse::ok_xml(xml.to_string());
        }
        if let Some(sa) = query(&request, "start-after") {
            saw_sa_srv.store(true, Ordering::SeqCst);
            // Simulate an endpoint that filters lexicographically by start-after:
            // keys < `sa` would silently vanish if `start-after` were ever sent!
            let all = ["z/1.dat", "m/2.dat", "a/3.dat", "b/4.dat", "c/5.dat"];
            let filtered: Vec<&str> = all.into_iter().filter(|k| *k > sa).collect();
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &filtered, &[], false, None));
        }
        match query(&request, "continuation-token") {
            None => MockResponse::ok_xml(list_bucket_xml(
                "",
                1000,
                &["z/1.dat", "m/2.dat"],
                &[],
                true,
                Some("express-tok-2"),
            )),
            Some("express-tok-2") => {
                if !page2_flag.swap(true, Ordering::SeqCst) {
                    return MockResponse::error(503, "SlowDown", "transient hiccup on page 2");
                }
                MockResponse::ok_xml(list_bucket_xml(
                    "",
                    1000,
                    &["a/3.dat", "b/4.dat", "c/5.dat"],
                    &[],
                    false,
                    None,
                ))
            }
            Some(other) => MockResponse::error(400, "InvalidToken", other),
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("express-retry-out");
    let args = cli(
        &server,
        "list",
        &["s3://my-data--use1-az4--x-s3/", "-o", out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert!(
        page2_failed_once.load(Ordering::SeqCst),
        "test must exercise page-2 transient 503 retry"
    );
    assert!(
        !saw_start_after.load(Ordering::SeqCst),
        "S3 Express retry must NEVER send start-after"
    );
    assert_eq!(res["stats"]["objects"], 5);
    let mut keys = dataset_keys(&out);
    keys.sort();
    assert_eq!(
        keys,
        vec!["a/3.dat", "b/4.dat", "c/5.dat", "m/2.dat", "z/1.dat"]
    );
}

#[test]
fn s3_express_directory_tree_concurrent_listing_and_crash_safe_resume() {
    use std::collections::{BTreeMap, HashSet};
    use std::sync::atomic::AtomicBool;

    let express_bucket = "lake--use1-az4--x-s3";
    // Build a realistic unordered S3 Express directory tree:
    // - 3 direct files at bucket root
    // - 20 top-level dirs `dir-00/`..`dir-19/`, each with 5 pages × 4 unordered keys
    // - 4 nested subdirs under `dir-00/sub-00/`..`dir-00/sub-03/` (2 pages × 3 keys each)
    let mut expected_keys: Vec<String> = vec![
        "root-z.txt".to_string(),
        "root-a.txt".to_string(),
        "root-m.txt".to_string(),
    ];
    // Map prefix -> (pages of direct keys, child common prefixes)
    let mut tree: BTreeMap<String, (Vec<Vec<String>>, Vec<String>)> = BTreeMap::new();
    let top_dirs: Vec<String> = (0..20).map(|d| format!("dir-{d:02}/")).collect();
    tree.insert(
        String::new(),
        (vec![expected_keys.clone()], top_dirs.clone()),
    );

    for (d, dir_prefix) in top_dirs.iter().enumerate() {
        let mut pages = Vec::new();
        for p in 0..5 {
            // Deliberately non-lexicographical order within and across pages.
            let mut page_keys = Vec::new();
            for i in [3usize, 1, 2, 0] {
                let k = format!("{dir_prefix}p{:02}-item-{:02}.dat", 4 - p, i);
                expected_keys.push(k.clone());
                page_keys.push(k);
            }
            pages.push(page_keys);
        }
        let subdirs = if d == 0 {
            (0..4).map(|s| format!("{dir_prefix}sub-{s:02}/")).collect()
        } else {
            Vec::new()
        };
        tree.insert(dir_prefix.clone(), (pages, subdirs));
    }
    for s in 0..4 {
        let sub_prefix = format!("dir-00/sub-{s:02}/");
        let mut pages = Vec::new();
        for p in 0..2 {
            let mut page_keys = Vec::new();
            for i in [2usize, 0, 1] {
                let k = format!("{sub_prefix}n{p}-{i}.bin");
                expected_keys.push(k.clone());
                page_keys.push(k);
            }
            pages.push(page_keys);
        }
        tree.insert(sub_prefix, (pages, Vec::new()));
    }
    expected_keys.sort();
    let total_expected = expected_keys.len();

    let tree = Arc::new(tree);
    let fail_dir_10 = Arc::new(AtomicBool::new(true));
    let fail_dir_10_srv = Arc::clone(&fail_dir_10);
    let in_flight = Arc::new(AtomicUsize::new(0));
    let in_flight_srv = Arc::clone(&in_flight);
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight_srv = Arc::clone(&max_in_flight);

    let server = MockS3Server::start(move |request, _attempt| {
        if request.query.contains_key("session") {
            return MockResponse::ok_xml(
                r#"<CreateSessionResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Credentials>
    <AccessKeyId>ASIAEXPRESSTREE0001</AccessKeyId>
    <SecretAccessKey>express-secret</SecretAccessKey>
    <SessionToken>express-tree-tok</SessionToken>
    <Expiration>2099-01-01T00:00:00Z</Expiration>
  </Credentials>
</CreateSessionResult>"#
                    .to_string(),
            );
        }
        assert!(
            !request.query.contains_key("start-after"),
            "S3 Express directory tree must NEVER send start-after: {:?}",
            request.query
        );
        if request.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        let prefix = request.query.get("prefix").cloned().unwrap_or_default();
        let delim = request.query.get("delimiter").cloned().unwrap_or_default();
        let cur = in_flight_srv.fetch_add(1, Ordering::SeqCst) + 1;
        max_in_flight_srv.fetch_max(cur, Ordering::SeqCst);
        // Tiny delay so concurrent directory workers overlap measurably.
        std::thread::sleep(std::time::Duration::from_millis(8));
        in_flight_srv.fetch_sub(1, Ordering::SeqCst);

        if delim.is_empty() {
            // Flat `--no-auto-hints` single-chain mode: fail permanently on page 2.
            let tok = request.query.get("continuation-token").map(String::as_str);
            return match tok {
                None => MockResponse::ok_xml(list_bucket_xml(
                    &prefix,
                    1000,
                    &["dir-00/a", "dir-01/b"],
                    &[],
                    true,
                    Some("flat-p2"),
                )),
                Some(_) => MockResponse::error(500, "InternalError", "injected flat Express fault"),
            };
        }

        let page_idx: usize = request
            .query
            .get("continuation-token")
            .and_then(|t| t.strip_prefix("pg-"))
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);

        // Inject a persistent failure on `dir-10/` page 2 during run 1 to test
        // mid-directory partial-page rollback and crash-safe `--resume`.
        if prefix == "dir-10/" && page_idx == 2 && fail_dir_10_srv.load(Ordering::SeqCst) {
            return MockResponse::error(500, "InternalError", "injected dir-10 page 2 fault");
        }

        let (pages, subdirs) = tree
            .get(&prefix)
            .cloned()
            .unwrap_or_else(|| (vec![Vec::new()], Vec::new()));
        let keys = pages.get(page_idx).cloned().unwrap_or_default();
        let has_more = page_idx + 1 < pages.len();
        let next_tok = has_more.then(|| format!("pg-{}", page_idx + 1));
        let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
        let cp_refs: Vec<&str> = if page_idx == 0 {
            subdirs.iter().map(String::as_str).collect()
        } else {
            Vec::new()
        };
        MockResponse::ok_xml(list_bucket_xml(
            &prefix,
            1000,
            &key_refs,
            &cp_refs,
            has_more,
            next_tok.as_deref(),
        ))
    });

    let dir = tempfile::tempdir().unwrap();

    // 1. Run 1: fails on `dir-10/` page 2 while sibling directories complete in parallel.
    let out_dir = dir.path().join("express-resume");
    let run1_args = cli(
        &server,
        "list",
        &[
            &format!("s3://{express_bucket}/"),
            "-c",
            "16",
            "-o",
            out_dir.to_str().unwrap(),
        ],
    );
    let (code1, stdout1, stderr1) = run_cli_with_env(
        &run1_args,
        dir.path(),
        &[
            ("S3TL_MAX_ATTEMPTS", "1"),
            ("S3TL_INITIAL_BACKOFF_SECS", "0"),
        ],
    );
    let r1 = failed_result(code1, &stdout1, &stderr1, 4, "net.unavailable");
    assert!(
        max_in_flight.load(Ordering::SeqCst) >= 4,
        "S3 Express directory-tree must execute subdirectories concurrently, observed max_in_flight={}",
        max_in_flight.load(Ordering::SeqCst)
    );
    assert!(
        r1["resume"]["checkpoint"].is_string(),
        "partial Express directory-tree run must leave a resumable checkpoint: {r1}"
    );
    assert!(
        r1["resume"]["remaining_ranges"].as_u64().unwrap_or(0) >= 1,
        "checkpoint must record remaining Express directories: {r1}"
    );

    // 2. Run 2: clear the fault and `--resume` to completion.
    fail_dir_10.store(false, Ordering::SeqCst);
    let mut run2_args = run1_args.clone();
    run2_args.push("--resume".to_string());
    let (code2, stdout2, stderr2) = run_cli(&run2_args, dir.path());
    let r2 = ok_result(code2, &stdout2, &stderr2);
    assert_eq!(r2["resume"]["resumed"], true);
    assert_eq!(
        r2["stats"]["objects"].as_u64().unwrap() as usize,
        total_expected
    );

    let mut actual_keys = dataset_keys(&out_dir);
    let unique: HashSet<&String> = actual_keys.iter().collect();
    assert_eq!(
        unique.len(),
        actual_keys.len(),
        "resumed S3 Express dataset must contain ZERO duplicate keys"
    );
    actual_keys.sort();
    assert_eq!(
        actual_keys, expected_keys,
        "resumed S3 Express dataset must be 100% set-identical to full directory tree"
    );

    // 3. Single-chain `--no-auto-hints` S3 Express failure must NOT leave a dead-end WAL.
    let flat_dir = dir.path().join("express-flat-no-wal");
    let flat_args = cli(
        &server,
        "list",
        &[
            &format!("s3://{express_bucket}/"),
            "--no-auto-hints",
            "-o",
            flat_dir.to_str().unwrap(),
        ],
    );
    let (code3, stdout3, stderr3) = run_cli_with_env(
        &flat_args,
        dir.path(),
        &[
            ("S3TL_MAX_ATTEMPTS", "1"),
            ("S3TL_INITIAL_BACKOFF_SECS", "0"),
        ],
    );
    let r3 = failed_result(code3, &stdout3, &stderr3, 4, "net.unavailable");
    assert!(
        r3["resume"]["checkpoint"].is_null(),
        "non-resumable single-chain S3 Express failure must not leave a dead-end checkpoint: {r3}"
    );
    assert!(
        !flat_dir.join("_checkpoint").exists(),
        "_checkpoint must not exist for single-chain S3 Express failure"
    );
}

#[test]
fn list_v2_embedded_http_200_error_xml_retries_and_recovers() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_srv = Arc::clone(&attempts);
    let server = MockS3Server::start(move |request, _attempt| {
        if request.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        let n = attempts_srv.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            return MockResponse::ok_xml(
                r#"<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>SlowDown</Code>
  <Message>Please reduce your request rate.</Message>
  <RequestId>REQ-EMBEDDED-200</RequestId>
</Error>"#
                    .to_string(),
            );
        }
        MockResponse::ok_xml(list_bucket_xml(
            "",
            1000,
            &["a/one.txt", "b/two.txt"],
            &[],
            false,
            None,
        ))
    });

    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "list", &["s3://bucket/", "--no-auto-hints"]);
    let (code, stdout, stderr) =
        run_cli_with_env(&args, dir.path(), &[("S3TL_INITIAL_BACKOFF_SECS", "0")]);
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["stats"]["objects"], 2);
    assert!(
        attempts.load(Ordering::SeqCst) >= 2,
        "HTTP 200 <Error><Code>SlowDown</Code></Error> must trigger retry"
    );
}

fn mock_express_session_xml(token: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<CreateSessionResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Credentials>
    <AccessKeyId>ASIAEXPRESSTEST</AccessKeyId>
    <SecretAccessKey>express-secret</SecretAccessKey>
    <SessionToken>{token}</SessionToken>
    <Expiration>2099-01-01T00:00:00Z</Expiration>
  </Credentials>
</CreateSessionResult>"#
    )
}

#[test]
fn local_mock_express_sparse_dir_forest_falls_back_to_flat_with_few_requests() {
    let keys: Vec<String> = (0..5_000usize)
        .map(|i| format!("d{i:05}/file.dat"))
        .collect();
    let expected = sorted(keys.clone());
    let keys_srv = expected.clone();
    let list_reqs = Arc::new(AtomicUsize::new(0));
    let list_reqs_srv = Arc::clone(&list_reqs);

    let server = MockS3Server::start(move |request, _| {
        if request.method == "GET" && request.query.contains_key("session") {
            return MockResponse::ok_xml(mock_express_session_xml("tok-sparse"));
        }
        list_reqs_srv.fetch_add(1, Ordering::SeqCst);
        MockResponse::ok_xml(emulated_list(&keys_srv, &request.query))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("express-sparse");
    let args = cli(
        &server,
        "list",
        &[
            "s3://sparse--use1-az4--x-s3/",
            "-o",
            out.to_str().unwrap(),
            "-c",
            "32",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["stats"]["objects"], 5_000);
    assert_eq!(res["output"]["rows"], 5_000);
    let got = sorted(dataset_keys(&out));
    assert_eq!(got, expected);
    let reqs = list_reqs.load(Ordering::SeqCst);
    assert!(
        reqs <= 25,
        "5,000 single-object Express dirs must fall back to flat stream in <= 25 requests, got {reqs}"
    );
}

#[test]
fn local_mock_express_dense_dirs_stay_concurrent_with_exact_keys() {
    let mut keys = Vec::with_capacity(20 * 2_500);
    for d in 0..20usize {
        for k in 0..2_500usize {
            keys.push(format!("dir-{d:02}/obj-{k:04}.dat"));
        }
    }
    let expected = sorted(keys);
    let keys_srv = expected.clone();
    let list_reqs = Arc::new(AtomicUsize::new(0));
    let list_reqs_srv = Arc::clone(&list_reqs);

    let server = MockS3Server::start(move |request, _| {
        if request.method == "GET" && request.query.contains_key("session") {
            return MockResponse::ok_xml(mock_express_session_xml("tok-dense"));
        }
        list_reqs_srv.fetch_add(1, Ordering::SeqCst);
        MockResponse::ok_xml(emulated_list(&keys_srv, &request.query))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("express-dense");
    let args = cli(
        &server,
        "list",
        &[
            "s3://dense--use1-az4--x-s3/",
            "-o",
            out.to_str().unwrap(),
            "-c",
            "20",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["stats"]["objects"], 50_000);
    assert_eq!(res["output"]["rows"], 50_000);
    let got = sorted(dataset_keys(&out));
    assert_eq!(got, expected);
    // 1 root + 20 dirs * 3 pages = 61 requests (zero wasted probe requests).
    let reqs = list_reqs.load(Ordering::SeqCst);
    assert_eq!(
        reqs, 61,
        "dense 20-dir x 2,500-obj Express tree must reuse all probe pages (exact 61 requests), got {reqs}"
    );
}

#[test]
fn local_mock_express_zero_byte_dir_marker_emitted_once_and_non_child_cp_no_cycle() {
    let server = MockS3Server::start(move |request, _| {
        if request.method == "GET" && request.query.contains_key("session") {
            return MockResponse::ok_xml(mock_express_session_xml("tok-marker"));
        }
        let prefix = query(&request, "prefix").unwrap_or("");
        match prefix {
            "" => MockResponse::ok_xml(list_bucket_xml(
                "",
                1000,
                &["root.txt", "sub/"], // non-standard: 0-byte marker in BOTH Contents and CommonPrefixes
                &["sub/", "other/"],
                false,
                None,
            )),
            "sub/" => MockResponse::ok_xml(list_bucket_xml(
                "sub/",
                1000,
                &["sub/", "sub/file.txt"],
                &["other/", "sub/"], // rogue sibling + self echo must NOT cycle!
                false,
                None,
            )),
            "other/" => MockResponse::ok_xml(list_bucket_xml(
                "other/",
                1000,
                &["other/item.txt"],
                &["sub/"], // rogue reverse cycle back to sub/ must be ignored!
                false,
                None,
            )),
            _ => MockResponse::ok_xml(list_bucket_xml(prefix, 1000, &[], &[], false, None)),
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("express-markers");
    let args = cli(
        &server,
        "list",
        &[
            "s3://markers--use1-az4--x-s3/",
            "-o",
            out.to_str().unwrap(),
            "-c",
            "4",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    let got = sorted(dataset_keys(&out));
    assert_eq!(
        got,
        vec!["other/item.txt", "root.txt", "sub/", "sub/file.txt"],
        "0-byte directory marker `sub/` must appear exactly once and rogue cycles must terminate"
    );
    assert_eq!(res["stats"]["objects"], 4);
    assert_eq!(res["output"]["rows"], 4);
}

#[test]
fn local_mock_express_tainted_spill_resume_exact_stats_and_cumulative_top_prefixes() {
    // 2 Express directories:
    // - `z_small/` has 100 objects (2 pages at max-keys=50) -> popped FIRST (LIFO)
    //   at `-c 1`, finishes & commits WAL part 0.
    // - `a_big/` has 1,000 objects (20 pages at max-keys=50 > 16-page buffer -> spills
    //   into open part 1 and taints it), fails on page 19 in run 1, succeeds in run 2!
    let mut keys = Vec::new();
    for i in 0..1_000usize {
        keys.push(format!("a_big/obj-{i:04}"));
    }
    for i in 0..100usize {
        keys.push(format!("z_small/obj-{i:04}"));
    }
    let expected = sorted(keys);
    let keys_srv = expected.clone();
    let fail_big_after = Arc::new(AtomicUsize::new(18));
    let big_pages = Arc::new(AtomicUsize::new(0));
    let big_pages_srv = Arc::clone(&big_pages);
    let fail_after_srv = Arc::clone(&fail_big_after);

    let server = MockS3Server::start(move |request, _| {
        if request.method == "GET" && request.query.contains_key("session") {
            return MockResponse::ok_xml(mock_express_session_xml("tok-spill"));
        }
        let prefix = query(&request, "prefix").unwrap_or("");
        if prefix == "a_big/" {
            let n = big_pages_srv.fetch_add(1, Ordering::SeqCst) + 1;
            if n > fail_after_srv.load(Ordering::SeqCst) {
                return MockResponse::error(500, "InternalError", "injected mid-spill failure");
            }
        }
        MockResponse::ok_xml(emulated_list(&keys_srv, &request.query))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("express-spill");
    let env = [
        ("S3TL_WAL_PART_ROWS", "50"),
        ("S3TL_MAX_ATTEMPTS", "1"),
        ("S3TL_INITIAL_BACKOFF_SECS", "0"),
    ];
    let args1 = cli(
        &server,
        "list",
        &[
            "s3://spill--use1-az4--x-s3/",
            "-o",
            out.to_str().unwrap(),
            "-c",
            "1",
            "--max-keys",
            "50",
        ],
    );
    let (code1, stdout1, stderr1) = run_cli_with_env(&args1, dir.path(), &env);
    assert_ne!(
        code1, 0,
        "run 1 must fail during spilled dir a_big/: {stdout1}"
    );
    let r1: Value = serde_json::from_str(&stdout1)
        .unwrap_or_else(|e| panic!("invalid json: {e}\nstdout={stdout1}\nstderr={stderr1}"));
    assert!(
        r1["resume"]["checkpoint"].is_string(),
        "run 1 must keep checkpoint for committed part z_small/: {r1}"
    );
    // Run 1 stats must reflect ONLY the durably committed `z_small/` (100 objects),
    // NOT the discarded tainted `a_big/` spill!
    assert_eq!(
        r1["stats"]["objects"], 100,
        "discarded tainted open part must NOT inflate run-1 stats.objects: {r1}"
    );
    assert_eq!(r1["output"]["rows"], 100);

    // Run 2: heal `a_big/` and resume.
    fail_big_after.store(usize::MAX, Ordering::SeqCst);
    let args2 = cli(
        &server,
        "list",
        &[
            "s3://spill--use1-az4--x-s3/",
            "-o",
            out.to_str().unwrap(),
            "-c",
            "2",
            "--max-keys",
            "50",
            "--resume",
        ],
    );
    let (code2, stdout2, stderr2) = run_cli_with_env(&args2, dir.path(), &env);
    let r2 = ok_result(code2, &stdout2, &stderr2);
    assert_eq!(r2["stats"]["objects"], 1_100);
    assert_eq!(
        r2["output"]["rows"], 1_100,
        "output.rows is cumulative across committed chunks on --resume: {r2}"
    );
    let got = sorted(dataset_keys(&out));
    assert_eq!(got, expected);
    // Cumulative `top_prefixes` after `--resume` must include BOTH `a_big/` (1,000) and `z_small/` (100).
    let top = r2["stats"]["top_prefixes"].as_array().unwrap();
    assert!(
        top.iter()
            .any(|p| p["prefix"] == "z_small/" && p["objects"] == 100),
        "resumed top_prefixes must retain run-1 prefix z_small/: {top:?}"
    );
    assert!(
        top.iter()
            .any(|p| p["prefix"] == "a_big/" && p["objects"] == 1_000),
        "resumed top_prefixes must include run-2 prefix a_big/: {top:?}"
    );
}

#[test]
fn local_mock_head_bucket_vendor_404_keeps_virtual_hosted_while_ingress_404_requires_s3_fallback() {
    // Vendor S3 headers (`cf-ray` / `server: cloudflare`) on 404 report
    // `config.no_such_bucket` cleanly without misclassifying as non-S3 Ingress.
    let r2_server = MockS3Server::start(move |request, _| {
        if request.method == "HEAD" {
            return MockResponse {
                status: 404,
                reason: "Not Found",
                headers: vec![
                    ("cf-ray".to_string(), "8abc123-SJC".to_string()),
                    ("server".to_string(), "cloudflare".to_string()),
                ],
                body: Vec::new(),
                drop_connection: false,
            };
        }
        MockResponse::error(404, "NoSuchBucket", "bucket missing")
            .with_header("cf-ray", "8abc123-SJC")
            .with_header("server", "cloudflare")
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&r2_server, "list", &["s3://missing-r2/"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = failed_result(code, &stdout, &stderr, 3, "config.no_such_bucket");
    assert_eq!(res["ok"], false);
}

#[test]
fn local_mock_s3_output_if_none_match_conflict_and_rollback_403_warning() {
    // 1. If-None-Match: * returns 412 PreconditionFailed on `_manifest.json`:
    //    run must fail non-zero and MUST NOT delete the winning `_manifest.json`.
    let deleted_keys = Arc::new(Mutex::new(Vec::<String>::new()));
    let del_srv = Arc::clone(&deleted_keys);
    let server1 = MockS3Server::start(move |request, _| {
        if request.path.starts_with("/out-bucket") {
            match request.method.as_str() {
                "GET" => {
                    return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None));
                }
                "PUT" => {
                    if request.path.ends_with("/_manifest.json")
                        && request.headers.get("if-none-match").map(String::as_str) == Some("*")
                    {
                        return MockResponse::error(
                            412,
                            "PreconditionFailed",
                            "At least one of the pre-conditions you specified did not hold",
                        );
                    }
                    return MockResponse::empty_ok().with_header("ETag", "\"etag-1\"");
                }
                "DELETE" => {
                    del_srv.lock().unwrap().push(request.path.clone());
                    return MockResponse::empty_ok();
                }
                _ => return MockResponse::empty_ok(),
            }
        }
        MockResponse::ok_xml(list_bucket_xml("", 1000, &["a.txt"], &[], false, None))
    });

    let dir = tempfile::tempdir().unwrap();
    let args1 = cli(
        &server1,
        "list",
        &[
            "s3://src-bucket/",
            "-o",
            "s3://out-bucket/run1/",
            "--no-auto-hints",
        ],
    );
    let (code1, stdout1, stderr1) = run_cli(&args1, dir.path());
    assert_ne!(
        code1, 0,
        "412 conflict on _manifest.json must fail: {stdout1}"
    );
    let r1: Value = serde_json::from_str(&stdout1)
        .unwrap_or_else(|e| panic!("invalid json: {e}\nstdout={stdout1}\nstderr={stderr1}"));
    assert_eq!(r1["ok"], false);
    assert!(
        !deleted_keys
            .lock()
            .unwrap()
            .iter()
            .any(|p| p.ends_with("/_manifest.json")),
        "412 conflict must NEVER delete the winning writer's _manifest.json: {:?}",
        deleted_keys.lock().unwrap()
    );

    // 2. Rollback DeleteObject returns 403 AccessDenied: error message must NOT
    //    falsely claim objects were removed, and `warnings` must record leftovers.
    let server2 = MockS3Server::start(move |request, _| {
        if request.path.starts_with("/out-bucket") {
            match request.method.as_str() {
                "GET" => {
                    return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None));
                }
                "PUT" => {
                    if request.path.ends_with("/_manifest.json") {
                        return MockResponse::error(
                            403,
                            "AccessDenied",
                            "cannot write _manifest.json",
                        );
                    }
                    return MockResponse::empty_ok().with_header("ETag", "\"etag-2\"");
                }
                "HEAD" => {
                    return MockResponse::error(404, "NotFound", "not found");
                }
                "DELETE" => {
                    return MockResponse::error(403, "AccessDenied", "no delete permission");
                }
                _ => return MockResponse::empty_ok(),
            }
        }
        MockResponse::ok_xml(list_bucket_xml("", 1000, &["a.txt"], &[], false, None))
    });

    let args2 = cli(
        &server2,
        "list",
        &[
            "s3://src-bucket/",
            "-o",
            "s3://out-bucket/run2/",
            "--no-auto-hints",
        ],
    );
    let (code2, stdout2, _stderr2) = run_cli(&args2, dir.path());
    assert_ne!(code2, 0);
    let r2: Value = serde_json::from_str(&stdout2).unwrap();
    let msg = r2["error"]["message"].as_str().unwrap_or("");
    assert!(
        !msg.contains("committed parts were removed"),
        "403 delete failure must not claim objects were removed: {msg}"
    );
    assert!(
        msg.contains("rollback failed to remove"),
        "error message must report unremoved objects: {msg}"
    );
    let warnings = r2["warnings"].as_array().unwrap();
    assert!(
        warnings.iter().any(|w| w
            .as_str()
            .unwrap_or("")
            .contains("S3 rollback failed to remove")),
        "warnings must surface unremoved S3 rollback objects: {warnings:?}"
    );
}

#[test]
fn local_mock_sparse_diff_does_not_fragment_parquet_parts() {
    // 150,000 identical keys + 10 differing keys with default WAL rotation:
    // sparse diff WAL checkpoints must NOT fragment 10 diff rows across multiple
    // tiny Parquet part files.
    let mut left = Vec::with_capacity(150_010);
    let mut right = Vec::with_capacity(150_000);
    for i in 0..150_000usize {
        let k = format!("k/{i:06}.dat");
        left.push(k.clone());
        right.push(k);
    }
    for i in 0..10usize {
        left.push(format!("k/{:06}-only.dat", i * 15_000));
    }
    let left_srv = sorted(left);
    let right_srv = sorted(right);

    let server = MockS3Server::start(move |request, _| {
        let keys = if request.path.starts_with("/left") {
            &left_srv
        } else {
            &right_srv
        };
        let after = request
            .query
            .get("continuation-token")
            .or_else(|| request.query.get("start-after"))
            .map(String::as_str)
            .unwrap_or("");
        let start = if after.is_empty() {
            0
        } else {
            keys.partition_point(|k| k.as_str() <= after)
        };
        let max_keys: usize = request
            .query
            .get("max-keys")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1000);
        let end = (start + max_keys).min(keys.len());
        let page: Vec<&str> = keys[start..end].iter().map(String::as_str).collect();
        let truncated = end < keys.len();
        let next = truncated.then(|| page.last().copied().unwrap());
        MockResponse::ok_xml(list_bucket_xml_stable(&page, &[], truncated, next))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("sparse-diff");
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "-o",
            out.to_str().unwrap(),
            "-c",
            "8",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["diff"]["left_only"], 10);
    assert_eq!(res["diff"]["equal"], 150_000);
    assert_eq!(res["output"]["rows"], 10);
    assert_eq!(
        res["output"]["files"].as_array().unwrap().len(),
        1,
        "sparse diff with 10 rows across 150k equal keys must emit 1 compact Parquet part, got: {}",
        res["output"]["files"]
    );
}

#[test]
fn local_mock_fresh_dir_self_heals_orphan_tmp_and_unlocked_lock_but_rejects_committed() {
    let server = MockS3Server::start(move |request, _| {
        MockResponse::ok_xml(emulated_list(
            &["a.txt".to_string(), "b.txt".to_string()],
            &request.query,
        ))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("self-heal");
    std::fs::create_dir_all(&out).unwrap();
    let tmp_part = out.join("._part-a1b2c3d4-00000.parquet.tmp");
    let tmp_wal = out.join("._checkpoint.tmp");
    let stale_lock = out.join("._s3tl.lock");
    std::fs::write(&tmp_part, b"stale").unwrap();
    std::fs::write(&tmp_wal, b"stale").unwrap();
    std::fs::write(&stale_lock, b"").unwrap();

    // 1. `--dry-run` must accept the directory AND must NOT delete the stale tmp files.
    let dry_args = cli(
        &server,
        "list",
        &["s3://b/", "-o", out.to_str().unwrap(), "--dry-run"],
    );
    let (code_d, stdout_d, stderr_d) = run_cli(&dry_args, dir.path());
    assert_eq!(code_d, 0, "dry-run must accept orphan-tmp dir: {stderr_d}");
    let rd: Value = serde_json::from_str(&stdout_d).unwrap();
    assert_eq!(rd["status"], "planned");
    assert!(tmp_part.exists(), "--dry-run must not mutate filesystem");

    // 2. Real run cleans orphan `.tmp` files and succeeds cleanly.
    let run_args = cli(
        &server,
        "list",
        &["s3://b/", "-o", out.to_str().unwrap(), "--no-auto-hints"],
    );
    let (code, stdout, stderr) = run_cli(&run_args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["stats"]["objects"], 2);
    assert!(!tmp_part.exists());
    assert!(!tmp_wal.exists());

    // 3. Committed `part-00000.parquet` without `--resume` must still fail `usage.output_not_empty`.
    let (code2, stdout2, stderr2) = run_cli(&run_args, dir.path());
    let _ = failed_result(code2, &stdout2, &stderr2, 2, "usage.output_not_empty");
}

#[test]
fn local_mock_ignore_configured_endpoint_urls_ignores_env_and_profile_but_honors_cli() {
    let dir = tempfile::tempdir().unwrap();
    let aws_cfg = dir.path().join("aws_config");
    std::fs::write(
        &aws_cfg,
        "[default]\nendpoint_url = http://127.0.0.1:19999\nregion = us-east-1\n",
    )
    .unwrap();
    let base_env = [
        ("AWS_CONFIG_FILE", aws_cfg.to_str().unwrap()),
        ("AWS_ENDPOINT_URL", "http://127.0.0.1:19998"),
        ("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "true"),
        ("AWS_ACCESS_KEY_ID", "test"),
        ("AWS_SECRET_ACCESS_KEY", "test"),
        ("AWS_REGION", "us-east-1"),
    ];

    // 1. Without CLI `--endpoint-url`, both env and profile endpoint_url are ignored
    //    (verified offline via `--dry-run`).
    let args_no_cli = vec![
        "list".to_string(),
        "s3://example-bucket/".to_string(),
        "--dry-run".to_string(),
    ];
    let (code1, stdout1, stderr1) = run_cli_with_env(&args_no_cli, dir.path(), &base_env);
    assert_eq!(code1, 0, "stderr={stderr1}");
    let r1: Value = serde_json::from_str(&stdout1).unwrap();
    assert!(
        r1["source"]["endpoint_url"].is_null(),
        "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true must ignore env & profile endpoint_url: {r1}"
    );

    // 2. Explicit CLI `--endpoint-url` is STILL honored even when
    //    AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true.
    let args_with_cli = vec![
        "list".to_string(),
        "s3://example-bucket/".to_string(),
        "--endpoint-url".to_string(),
        "http://127.0.0.1:19997".to_string(),
        "--dry-run".to_string(),
    ];
    let (code2, stdout2, stderr2) = run_cli_with_env(&args_with_cli, dir.path(), &base_env);
    assert_eq!(code2, 0, "stderr={stderr2}");
    let r2: Value = serde_json::from_str(&stdout2).unwrap();
    assert_eq!(r2["source"]["endpoint_url"], "http://127.0.0.1:19997");
}

#[test]
fn local_mock_s3_output_concurrent_resume_preserves_winner_and_historical_parts() {
    #[derive(Default)]
    struct CasStore {
        objects: BTreeMap<String, (String, Vec<u8>)>,
        next_etag: usize,
        deleted_keys: Vec<String>,
    }

    let keys: Vec<String> = (0..120).map(|i| format!("src/k{:04}", i)).collect();
    let store = Arc::new(Mutex::new(CasStore::default()));
    let fail_after_page1 = Arc::new(AtomicBool::new(true));
    let resume_barrier = Arc::new(std::sync::Barrier::new(3));
    let keys_srv = keys.clone();
    let store_srv = Arc::clone(&store);
    let fail_srv = Arc::clone(&fail_after_page1);
    let barrier_srv = Arc::clone(&resume_barrier);

    let server = MockS3Server::start(move |request, _seq| {
        let key = request
            .path
            .trim_start_matches('/')
            .split_once('/')
            .map(|(_, k)| percent_decode(k))
            .unwrap_or_default();
        if request.method == "GET"
            && key == "out/_checkpoint"
            && !request.query.contains_key("list-type")
            && !fail_srv.load(Ordering::SeqCst)
        {
            // Hold all 3 concurrent `--resume` processes until every one has read
            // the same `_checkpoint` so they genuinely race on commit / manifest.
            let resp = {
                let st = store_srv.lock().unwrap();
                match st.objects.get(&key) {
                    Some((etag, body)) => {
                        MockResponse::ok_bytes(body.clone()).with_header("ETag", etag)
                    }
                    None => MockResponse::error(404, "NoSuchKey", "no such key"),
                }
            };
            barrier_srv.wait();
            return resp;
        }
        let mut st = store_srv.lock().unwrap();
        match request.method.as_str() {
            "GET" => {
                if !key.is_empty() && !request.query.contains_key("list-type") {
                    return match st.objects.get(&key) {
                        Some((etag, body)) => {
                            MockResponse::ok_bytes(body.clone()).with_header("ETag", etag)
                        }
                        None => MockResponse::error(404, "NoSuchKey", "no such key"),
                    };
                }
                let prefix = query(&request, "prefix").unwrap_or("");
                if prefix.starts_with("src/") {
                    if fail_srv.load(Ordering::SeqCst)
                        && (query(&request, "continuation-token").is_some()
                            || query(&request, "start-after").is_some())
                    {
                        return MockResponse::error(503, "SlowDown", "transient stop");
                    }
                    return MockResponse::ok_xml(emulated_list(&keys_srv, &request.query));
                }
                let existing: Vec<String> = st
                    .objects
                    .keys()
                    .filter(|k| k.starts_with(prefix))
                    .cloned()
                    .collect();
                MockResponse::ok_xml(emulated_list(&existing, &request.query))
            }
            "HEAD" => match st.objects.get(&key) {
                Some((etag, _)) => MockResponse::empty_ok().with_header("ETag", etag),
                None => MockResponse::error(404, "NotFound", "no such key"),
            },
            "PUT" => {
                if request.headers.get("if-none-match").map(String::as_str) == Some("*")
                    && st.objects.contains_key(&key)
                {
                    return MockResponse::error(412, "PreconditionFailed", "object exists");
                }
                if let Some(expected_etag) = request.headers.get("if-match") {
                    match st.objects.get(&key) {
                        Some((actual, _)) if actual == expected_etag => {}
                        _ => {
                            return MockResponse::error(412, "PreconditionFailed", "etag mismatch");
                        }
                    }
                }
                st.next_etag += 1;
                let etag = format!("\"v{}\"", st.next_etag);
                st.objects.insert(key, (etag.clone(), request.body.clone()));
                MockResponse::empty_ok().with_header("ETag", &etag)
            }
            "DELETE" => {
                st.deleted_keys.push(key.clone());
                st.objects.remove(&key);
                MockResponse::empty_ok()
            }
            other => panic!("unexpected {other} {}", request.path),
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let base_args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "--max-keys",
            "50",
            "--no-auto-hints",
            "-o",
            "s3://mock-bucket/out/",
        ],
    );

    // Run 1 fails after committing part 0 + `_checkpoint`.
    let (c1, out1, err1) = run_cli_with_env(&base_args, dir.path(), &[("S3TL_MAX_ATTEMPTS", "1")]);
    assert_ne!(c1, 0, "expected run 1 to stop mid-run: {out1}\n{err1}");
    let (hist_part_key, hist_part_bytes) = {
        let st = store.lock().unwrap();
        assert!(st.objects.contains_key("out/_checkpoint"));
        let part = st
            .objects
            .iter()
            .find(|(k, _)| k.starts_with("out/part-") && k.ends_with(".parquet"))
            .expect("run 1 must commit historical part 0");
        (part.0.clone(), part.1.1.clone())
    };

    // Heal source and race 3 concurrent `--resume` processes against the same `_checkpoint`.
    fail_after_page1.store(false, Ordering::SeqCst);
    let mut resume_args = base_args.clone();
    resume_args.push("--resume".into());

    let mut handles = Vec::new();
    for _ in 0..3 {
        let args = resume_args.clone();
        let cwd = dir.path().to_path_buf();
        handles.push(thread::spawn(move || run_cli(&args, &cwd)));
    }
    let outcomes: Vec<(i32, String, String)> =
        handles.into_iter().map(|h| h.join().unwrap()).collect();
    let winners: Vec<&(i32, String, String)> =
        outcomes.iter().filter(|(c, _, _)| *c == 0).collect();
    assert_eq!(
        winners.len(),
        1,
        "exactly 1 of 3 concurrent S3 --resume writers must win: {outcomes:?}"
    );
    let win_res = ok_result(winners[0].0, &winners[0].1, &winners[0].2);
    assert_eq!(win_res["resume_state"], "resumed");
    assert_eq!(win_res["stats"]["objects"], 120);
    assert_eq!(win_res["output"]["rows"], 120);

    // Verify historical part survived untouched, winner's new part has a distinct attempt_tag,
    // all manifest-referenced parts exist and decode to all 120 keys, and zero loser orphans remain.
    let st = store.lock().unwrap();
    assert!(st.objects.contains_key("out/_manifest.json"));
    assert!(!st.objects.contains_key("out/_checkpoint"));
    let (hist_present, hist_data_ok) = st
        .objects
        .get(&hist_part_key)
        .map(|(_, b)| (true, b == &hist_part_bytes))
        .unwrap_or((false, false));
    assert!(
        hist_present && hist_data_ok,
        "historical part {hist_part_key} must never be overwritten or deleted by concurrent --resume losers"
    );

    let manifest_files: Vec<String> = win_res["output"]["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            let p = f["path"].as_str().unwrap();
            p.strip_prefix("s3://mock-bucket/").unwrap().to_string()
        })
        .collect();
    assert!(
        manifest_files.len() >= 2,
        "expected historical + resumed part: {manifest_files:?}"
    );
    assert_eq!(manifest_files[0], hist_part_key);
    assert_ne!(
        manifest_files[1].split('-').nth(1),
        hist_part_key.split('-').nth(1),
        "resumed attempt must isolate new parts with a distinct run_tag: {manifest_files:?}"
    );

    let remaining_parts: Vec<String> = st
        .objects
        .keys()
        .filter(|k| k.starts_with("out/part-") && k.ends_with(".parquet"))
        .cloned()
        .collect();
    let mut expected_parts = manifest_files.clone();
    expected_parts.sort();
    assert_eq!(
        remaining_parts, expected_parts,
        "losers must clean up only their own attempt parts and leave winner+historical parts intact"
    );

    let mut decoded_keys = Vec::new();
    for part_key in &manifest_files {
        decoded_keys.extend(parquet_keys(&st.objects[part_key].1));
    }
    decoded_keys.sort();
    assert_eq!(decoded_keys, keys);
}

#[test]
fn local_mock_s3_output_ambiguous_manifest_verifies_ownership_and_never_deletes_manifest() {
    #[derive(Clone, Copy)]
    enum AmbiguousMode {
        OwnLanded,
        OtherWinner,
        UnreadableGet,
    }

    for mode in [
        AmbiguousMode::OwnLanded,
        AmbiguousMode::OtherWinner,
        AmbiguousMode::UnreadableGet,
    ] {
        let objects = Arc::new(Mutex::new(BTreeMap::<String, Vec<u8>>::new()));
        let deleted = Arc::new(Mutex::new(Vec::<String>::new()));
        let obj_srv = Arc::clone(&objects);
        let del_srv = Arc::clone(&deleted);

        let server = MockS3Server::start(move |request, _seq| {
            let key = request
                .path
                .trim_start_matches('/')
                .split_once('/')
                .map(|(_, k)| percent_decode(k))
                .unwrap_or_default();
            let mut st = obj_srv.lock().unwrap();
            match request.method.as_str() {
                "GET" => {
                    if !key.is_empty() && !request.query.contains_key("list-type") {
                        if key.ends_with("/_manifest.json") {
                            return match mode {
                                AmbiguousMode::OwnLanded => match st.get(&key) {
                                    Some(b) => MockResponse::ok_bytes(b.clone()),
                                    None => MockResponse::error(404, "NoSuchKey", "missing"),
                                },
                                AmbiguousMode::OtherWinner => MockResponse::ok_bytes(
                                    json!({
                                        "schema": "s3tl.result/2",
                                        "ok": true,
                                        "run_tag": "winner99"
                                    })
                                    .to_string()
                                    .into_bytes(),
                                ),
                                AmbiguousMode::UnreadableGet => {
                                    MockResponse::error(500, "InternalError", "get unavailable")
                                }
                            };
                        }
                        return match st.get(&key) {
                            Some(b) => MockResponse::ok_bytes(b.clone()),
                            None => MockResponse::error(404, "NoSuchKey", "missing"),
                        };
                    }
                    let prefix = query(&request, "prefix").unwrap_or("");
                    if prefix.starts_with("src/") {
                        return MockResponse::ok_xml(list_bucket_xml(
                            "src/",
                            1000,
                            &["src/a.txt", "src/b.txt"],
                            &[],
                            false,
                            None,
                        ));
                    }
                    MockResponse::ok_xml(list_bucket_xml(prefix, 1000, &[], &[], false, None))
                }
                "PUT" => {
                    if key.ends_with("/_manifest.json") {
                        if matches!(mode, AmbiguousMode::OwnLanded) {
                            st.insert(key, request.body.clone());
                        }
                        return MockResponse::drop_connection();
                    }
                    st.insert(key, request.body.clone());
                    MockResponse::empty_ok().with_header("ETag", "\"part-etag\"")
                }
                "DELETE" => {
                    del_srv.lock().unwrap().push(key.clone());
                    st.remove(&key);
                    MockResponse::empty_ok()
                }
                _ => MockResponse::empty_ok(),
            }
        });

        let dir = tempfile::tempdir().unwrap();
        let args = cli(
            &server,
            "list",
            &[
                "s3://mock-bucket/src/",
                "--no-auto-hints",
                "-o",
                "s3://mock-bucket/out/",
            ],
        );
        let (code, stdout, stderr) =
            run_cli_with_env(&args, dir.path(), &[("S3TL_MAX_ATTEMPTS", "1")]);
        let dels = deleted.lock().unwrap().clone();
        assert!(
            !dels.iter().any(|k| k.ends_with("/_manifest.json")),
            "Ambiguous manifest recovery must NEVER DELETE _manifest.json: {dels:?}"
        );
        match mode {
            AmbiguousMode::OwnLanded => {
                let res = ok_result(code, &stdout, &stderr);
                assert_eq!(res["stats"]["objects"], 2);
                assert!(
                    !dels.iter().any(|k| k.contains("part-")),
                    "verified own manifest must not roll back own parts: {dels:?}"
                );
            }
            AmbiguousMode::OtherWinner => {
                failed_result(code, &stdout, &stderr, 5, "output.conflict");
                assert!(
                    dels.iter()
                        .any(|k| k.contains("part-") && k.ends_with(".parquet")),
                    "conflict loser must clean up its own isolated part: {dels:?}"
                );
            }
            AmbiguousMode::UnreadableGet => {
                failed_result(code, &stdout, &stderr, 5, "output.write_failed");
            }
        }
    }
}

#[test]
fn local_mock_s3_output_put_checkpoint_failure_cleans_up_uncommitted_part() {
    let keys: Vec<String> = (0..120).map(|i| format!("src/k{:04}", i)).collect();
    let objects = Arc::new(Mutex::new(BTreeMap::<String, Vec<u8>>::new()));
    let fail_checkpoint = Arc::new(AtomicBool::new(true));
    let keys_srv = keys.clone();
    let obj_srv = Arc::clone(&objects);
    let fail_cp_srv = Arc::clone(&fail_checkpoint);

    let server = MockS3Server::start(move |request, _seq| {
        let key = request
            .path
            .trim_start_matches('/')
            .split_once('/')
            .map(|(_, k)| percent_decode(k))
            .unwrap_or_default();
        let mut st = obj_srv.lock().unwrap();
        match request.method.as_str() {
            "GET" => {
                if !key.is_empty() && !request.query.contains_key("list-type") {
                    return match st.get(&key) {
                        Some(b) => MockResponse::ok_bytes(b.clone()),
                        None => MockResponse::error(404, "NoSuchKey", "missing"),
                    };
                }
                let prefix = query(&request, "prefix").unwrap_or("");
                if prefix.starts_with("src/") {
                    return MockResponse::ok_xml(emulated_list(&keys_srv, &request.query));
                }
                let existing: Vec<String> = st.objects_keys_matching(prefix);
                MockResponse::ok_xml(emulated_list(&existing, &request.query))
            }
            "PUT" => {
                if key.ends_with("/_checkpoint") && fail_cp_srv.load(Ordering::SeqCst) {
                    return MockResponse::error(
                        500,
                        "InternalError",
                        "injected checkpoint failure",
                    );
                }
                st.insert(key, request.body.clone());
                MockResponse::empty_ok().with_header("ETag", "\"etag-ok\"")
            }
            "DELETE" => {
                st.remove(&key);
                MockResponse::empty_ok()
            }
            _ => MockResponse::empty_ok(),
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "--max-keys",
            "50",
            "--no-auto-hints",
            "-o",
            "s3://mock-bucket/out/",
        ],
    );
    let (c1, out1, _err1) = run_cli_with_env(
        &args,
        dir.path(),
        &[
            ("S3TL_S3_PART_ROWS", "50"),
            ("S3TL_MAX_ATTEMPTS", "1"),
            ("S3TL_INITIAL_BACKOFF_SECS", "0"),
        ],
    );
    assert_ne!(c1, 0, "put_checkpoint 500 must fail run 1: {out1}");
    assert!(
        objects.lock().unwrap().is_empty(),
        "failed put_checkpoint must compensate-delete its uncommitted part so prefix stays empty: {:?}",
        objects.lock().unwrap().keys().collect::<Vec<_>>()
    );

    // Subsequent fresh run (without `--resume`) must succeed with zero orphan deadlock.
    fail_checkpoint.store(false, Ordering::SeqCst);
    let (c2, out2, err2) = run_cli(&args, dir.path());
    let r2 = ok_result(c2, &out2, &err2);
    assert_eq!(r2["stats"]["objects"], 120);
}

trait PrefixKeysExt {
    fn objects_keys_matching(&self, prefix: &str) -> Vec<String>;
}

impl PrefixKeysExt for BTreeMap<String, Vec<u8>> {
    fn objects_keys_matching(&self, prefix: &str) -> Vec<String> {
        self.keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect()
    }
}

#[test]
fn local_mock_probe_accounting_is_exact_and_overhead_bounded() {
    // 1. 2,500-object 3-page flat bucket: probes must be <= 6 and never exceed real server probes.
    let flat_keys: Vec<String> = (0..2_500)
        .map(|i| format!("flat/item-{i:06}.bin"))
        .collect();
    let flat_srv = flat_keys.clone();
    let flat_server = MockS3Server::start(move |request, _| {
        MockResponse::ok_xml(emulated_list(&flat_srv, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args_flat = cli(&flat_server, "list", &["s3://mock-bucket/flat/"]);
    let (cf, outf, errf) = run_cli(&args_flat, dir.path());
    let rf = ok_result(cf, &outf, &errf);
    assert_eq!(rf["stats"]["objects"], 2_500);
    let flat_probes = rf["stats"]["probes"].as_u64().unwrap();
    let flat_srv_probes = flat_server
        .requests()
        .iter()
        .filter(|r| {
            r.query.get("max-keys").map(String::as_str) == Some("1")
                || r.query.get("delimiter").is_some_and(|d| !d.is_empty())
        })
        .count() as u64;
    assert!(
        flat_probes <= flat_srv_probes,
        "stats.probes ({flat_probes}) must never exceed executed server probes ({flat_srv_probes})"
    );
    assert!(
        flat_srv_probes <= 6,
        "3-page flat bucket must issue <= 6 server probes, got {flat_srv_probes} (reported {flat_probes})"
    );

    // 2. 80,000-object 16-prefix bucket (5,000 keys/prefix) under default concurrency:
    //    both `list` and dual-bucket `diff` must keep `probes / requests <= 0.35`.
    let mut keys80 = Vec::with_capacity(80_000);
    for p in 0..16usize {
        for i in 0..5_000usize {
            keys80.push(format!("p{p:02}/obj-{i:05}.parquet"));
        }
    }
    let keys80_srv = keys80.clone();
    let server80 = MockS3Server::start(move |request, _| {
        MockResponse::ok_xml(emulated_list(&keys80_srv, &request.query))
    });

    let args_list80 = cli(&server80, "list", &["s3://mock-bucket/"]);
    let (cl, outl, errl) = run_cli(&args_list80, dir.path());
    let rl = ok_result(cl, &outl, &errl);
    assert_eq!(rl["stats"]["objects"], 80_000);
    let list_probes = rl["stats"]["probes"].as_u64().unwrap();
    let list_reqs = rl["stats"]["requests"].as_u64().unwrap();
    let list_ratio = list_probes as f64 / list_reqs.max(1) as f64;
    assert!(
        list_ratio <= 0.35,
        "80k 16-prefix list probes/requests must be <= 0.35, got {list_probes}/{list_reqs} ({list_ratio:.3})"
    );

    let args_diff80 = cli(
        &server80,
        "diff",
        &["s3://left-bucket/", "s3://right-bucket/"],
    );
    let (cd, outd, errd) = run_cli(&args_diff80, dir.path());
    let rd = ok_result(cd, &outd, &errd);
    assert_eq!(rd["diff"]["equal"], 80_000);
    let diff_probes = rd["stats"]["probes"].as_u64().unwrap();
    let diff_reqs = rd["stats"]["requests"].as_u64().unwrap();
    let diff_ratio = diff_probes as f64 / diff_reqs.max(1) as f64;
    assert!(
        diff_ratio <= 0.35,
        "80k 16-prefix diff probes/requests must be <= 0.35, got {diff_probes}/{diff_reqs} ({diff_ratio:.3})"
    );
}

#[test]
fn local_mock_s3_output_put_checkpoint_ambiguous_self_412_preserves_committed_part() {
    // Regression for P0: `PUT part` 200 -> 1st `PUT _checkpoint` persists on
    // server then returns 500 -> internal retry sends stale `If-None-Match: *`
    // and receives self-412. Engine must GET `_checkpoint`, recognize its own
    // persisted bytes, refresh CAS ETag, NEVER delete the committed part, and
    // finish with 100% intact Parquet rows.
    let keys: Vec<String> = (0..120).map(|i| format!("src/k{:04}", i)).collect();
    let objects = Arc::new(Mutex::new(BTreeMap::<String, (Vec<u8>, String)>::new()));
    let deleted = Arc::new(Mutex::new(Vec::<String>::new()));
    let cp_put_calls = Arc::new(AtomicUsize::new(0));
    let keys_srv = keys.clone();
    let obj_srv = Arc::clone(&objects);
    let del_srv = Arc::clone(&deleted);
    let cp_calls_srv = Arc::clone(&cp_put_calls);

    let server = MockS3Server::start(move |request, seq| {
        let key = request
            .path
            .trim_start_matches('/')
            .split_once('/')
            .map(|(_, k)| percent_decode(k))
            .unwrap_or_default();
        let mut st = obj_srv.lock().unwrap();
        match request.method.as_str() {
            "GET" => {
                if !key.is_empty() && !request.query.contains_key("list-type") {
                    return match st.get(&key) {
                        Some((b, etag)) => {
                            MockResponse::ok_bytes(b.clone()).with_header("ETag", etag)
                        }
                        None => MockResponse::error(404, "NoSuchKey", "missing"),
                    };
                }
                let prefix = query(&request, "prefix").unwrap_or("");
                if prefix.starts_with("src/") {
                    return MockResponse::ok_xml(emulated_list(&keys_srv, &request.query));
                }
                let existing: Vec<String> = st
                    .keys()
                    .filter(|k| k.starts_with(prefix))
                    .cloned()
                    .collect();
                MockResponse::ok_xml(emulated_list(&existing, &request.query))
            }
            "HEAD" => match st.get(&key) {
                Some((_, etag)) => MockResponse::empty_ok().with_header("ETag", etag),
                None => MockResponse::error(404, "NoSuchKey", "missing"),
            },
            "PUT" => {
                if key.ends_with("/_checkpoint") {
                    let call = cp_calls_srv.fetch_add(1, Ordering::SeqCst) + 1;
                    let if_none_match = request
                        .headers
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case("if-none-match"))
                        .map(|(_, v)| v.as_str());
                    let if_match = request
                        .headers
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case("if-match"))
                        .map(|(_, v)| v.as_str());
                    if if_none_match == Some("*") && st.contains_key(&key) {
                        return MockResponse::error(
                            412,
                            "PreconditionFailed",
                            "already exists (self-412 after ambiguous first write)",
                        );
                    }
                    if let Some(expected) = if_match {
                        let cur = st.get(&key).map(|(_, e)| e.as_str());
                        if cur != Some(expected) {
                            return MockResponse::error(
                                412,
                                "PreconditionFailed",
                                "stale if-match",
                            );
                        }
                    }
                    let etag = format!("\"cp-etag-{seq}\"");
                    st.insert(key, (request.body.clone(), etag.clone()));
                    if call == 1 {
                        // Persisted on server, but response lost with HTTP 500!
                        return MockResponse::error(
                            500,
                            "InternalError",
                            "response failed after checkpoint persisted",
                        );
                    }
                    return MockResponse::empty_ok().with_header("ETag", &etag);
                }
                let etag = format!("\"etag-{seq}\"");
                st.insert(key, (request.body.clone(), etag.clone()));
                MockResponse::empty_ok().with_header("ETag", &etag)
            }
            "DELETE" => {
                del_srv.lock().unwrap().push(key.clone());
                st.remove(&key);
                MockResponse::empty_ok()
            }
            _ => MockResponse::empty_ok(),
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "--max-keys",
            "50",
            "--no-auto-hints",
            "-o",
            "s3://mock-bucket/out/",
        ],
    );
    let (code, stdout, stderr) = run_cli_with_env(
        &args,
        dir.path(),
        &[
            ("S3TL_S3_PART_ROWS", "50"),
            ("S3TL_INITIAL_BACKOFF_SECS", "0"),
        ],
    );
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["stats"]["objects"], 120);
    assert!(
        cp_put_calls.load(Ordering::SeqCst) >= 3,
        "expected call 1 (500), call 2 (self-412), and subsequent checkpoint advance"
    );
    let dels = deleted.lock().unwrap().clone();
    assert!(
        !dels.iter().any(|k| k.contains("part-")),
        "self-412 after ambiguous checkpoint persist must NEVER delete committed parts: {dels:?}"
    );
    // Decode every Parquet part referenced by `res["output"]["files"]` and verify all 120 keys exist.
    let st = objects.lock().unwrap();
    assert!(
        st.contains_key("out/_manifest.json"),
        "_manifest.json must be published in S3"
    );
    let mut all_keys = Vec::new();
    for entry in res["output"]["files"].as_array().unwrap() {
        let p = entry["path"].as_str().unwrap();
        let full = p.strip_prefix("s3://mock-bucket/").unwrap();
        let pq_bytes = &st.get(full).expect("manifest part must exist in S3").0;
        all_keys.extend(parquet_keys(pq_bytes));
    }
    all_keys.sort();
    assert_eq!(all_keys, keys);
}

#[test]
fn local_mock_diff_multi_dir_small_files_uses_exact_prefix_scoping_and_preserves_markers() {
    // Regression for P1 Scenario A: 200 dirs x 10 files (plus 0-byte directory
    // markers `d005/`, `d150/`, and a right-only dir `d200/`) at 50ms RTT must
    // use exact `prefix = dNNN/` scoping instead of root `start-after` overshoot.
    let mut left_keys = Vec::with_capacity(2_010);
    let mut right_keys = Vec::with_capacity(2_020);
    for d in 0..200usize {
        if d == 5 || d == 150 {
            // 0-byte directory marker equal to the prefix boundary!
            left_keys.push(format!("d{d:03}/"));
            if d == 150 {
                right_keys.push(format!("d{d:03}/"));
            }
        }
        for f in 0..10usize {
            let k = format!("d{d:03}/f{f:02}.bin");
            left_keys.push(k.clone());
            // Make one file per 20 dirs right-missing so diff has real rows.
            if !(d % 20 == 0 && f == 0) {
                right_keys.push(k);
            }
        }
    }
    // Right-only directory `d200/` so asymmetric exact-leaf union is exercised too.
    for f in 0..10usize {
        right_keys.push(format!("d200/f{f:02}.bin"));
    }
    left_keys.sort();
    right_keys.sort();

    let total_xml_objects = Arc::new(AtomicUsize::new(0));
    let xml_counter = Arc::clone(&total_xml_objects);
    let left_srv = left_keys.clone();
    let right_srv = right_keys.clone();
    let server = MockS3Server::start(move |request, _| {
        std::thread::sleep(Duration::from_millis(50));
        let bucket = request
            .path
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("");
        let keys = if bucket == "left" {
            &left_srv
        } else {
            &right_srv
        };
        let xml = emulated_list_stable(keys, &request.query);
        xml_counter.fetch_add(xml.matches("<Contents>").count(), Ordering::Relaxed);
        MockResponse::ok_xml(xml)
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("diff-multidir");
    let started = std::time::Instant::now();
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "-c",
            "64",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let elapsed = started.elapsed();
    let res = ok_result(code, &stdout, &stderr);
    // Expected differences:
    // - left_only: 10 missing files (d%20==0, f==0) + 1 marker (`d005/`) = 11
    // - right_only: 10 files in `d200/` = 10
    // - equal: 1990 files + 1 marker (`d150/`) = 1991
    assert_eq!(res["diff"]["left_only"], 11);
    assert_eq!(res["diff"]["right_only"], 10);
    assert_eq!(res["diff"]["changed"], 0);
    assert_eq!(res["diff"]["equal"], 1991);
    let xml_objs = total_xml_objects.load(Ordering::Relaxed);
    assert!(
        xml_objs <= 6_500,
        "exact-leaf multi-dir diff must avoid 75x overshoot (<= 6,500 XML objects), got {xml_objs} in {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(4),
        "200-dir x 10-file diff at 50ms RTT should finish well under 4s, took {elapsed:?} (xml_objs={xml_objs})"
    );
    let diff_keys = dataset_keys(&out);
    assert!(
        diff_keys.contains(&"d005/".to_string()),
        "0-byte directory marker `d005/` must be preserved as left_only: {diff_keys:?}"
    );
    assert!(
        !diff_keys.contains(&"d150/".to_string()),
        "equal 0-byte directory marker `d150/` must not appear as a diff: {diff_keys:?}"
    );
    assert_eq!(diff_keys.len(), 21);
}

#[test]
fn local_mock_diff_disjoint_80k_keyspace_short_circuits_empty_side() {
    // Regression for P1 Scenario B: disjoint 80k `a_*` vs 80k `b_*` at 50ms RTT
    // must short-circuit empty cross-side segments via `DiffSideBounds` instead
    // of fetching 48+ redundant empty or trimmed 1,000-key cross-side pages.
    let left_keys: Vec<String> = (0..80_000).map(|i| format!("a_{i:06}")).collect();
    let right_keys: Vec<String> = (0..80_000).map(|i| format!("b_{i:06}")).collect();
    let left_cross_reqs = Arc::new(AtomicUsize::new(0));
    let right_cross_reqs = Arc::new(AtomicUsize::new(0));
    let right_data_reqs = Arc::new(AtomicUsize::new(0));
    let lc = Arc::clone(&left_cross_reqs);
    let rc = Arc::clone(&right_cross_reqs);
    let rtot = Arc::clone(&right_data_reqs);
    let left_srv = left_keys.clone();
    let right_srv = right_keys.clone();

    let server = MockS3Server::start(move |request, _| {
        std::thread::sleep(Duration::from_millis(50));
        let bucket = request
            .path
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("");
        let is_data = request.query.get("max-keys").map(String::as_str) != Some("1")
            && !request.query.contains_key("delimiter");
        let sa = request
            .query
            .get("start-after")
            .map(String::as_str)
            .unwrap_or("");
        if is_data {
            if bucket == "left" && sa.starts_with("b_") {
                lc.fetch_add(1, Ordering::Relaxed);
            } else if bucket == "right" {
                rtot.fetch_add(1, Ordering::Relaxed);
                if sa.starts_with("a_") {
                    rc.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        let keys = if bucket == "left" {
            &left_srv
        } else {
            &right_srv
        };
        MockResponse::ok_xml(emulated_list(keys, &request.query))
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("diff-disjoint");
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "-c",
            "64",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["diff"]["left_only"], 80_000);
    assert_eq!(res["diff"]["right_only"], 80_000);
    assert_eq!(res["diff"]["changed"], 0);
    assert_eq!(res["diff"]["equal"], 0);
    let l_cross = left_cross_reqs.load(Ordering::Relaxed);
    let r_cross = right_cross_reqs.load(Ordering::Relaxed);
    let r_data = right_data_reqs.load(Ordering::Relaxed);
    assert!(
        l_cross <= 2 && r_cross == 0,
        "disjoint 80k diff must short-circuit right cross-side to 0 via root pre-seeding and left <= 2, got left_cross={l_cross}, right_cross={r_cross}"
    );
    // [P2-DISJOINT-SEG0-UNBOUNDED]: Segment 0's right side must stop promptly once
    // RTT-1 early disjoint cut narrows Segment 0 below `b_000000`, instead of wasting
    // 40+ extra right pages (`80` ideal pages + small slack <= 95).
    assert!(
        r_data <= 95,
        "disjoint 80k diff right side wasted too many data requests (expected <= 95, got {r_data})"
    );
}

#[test]
fn local_mock_corrupt_xml_and_negative_size_fail_fast_as_malformed_response() {
    // Regression for P1: deterministic corrupt XML (`&#0;` illegal XML 1.0 char
    // ref or negative `<Size>-5</Size>`) on HTTP 200 must fail fast with exit 3,
    // `endpoint.malformed_response`, `retryable: false`, and zero backoff retry storm.
    let cases = [
        (
            "illegal_char_ref",
            r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>mock-bucket</Name><IsTruncated>false</IsTruncated>
  <Contents><Key>bad&#0;key</Key><Size>10</Size><LastModified>2026-01-01T00:00:00Z</LastModified></Contents>
</ListBucketResult>"#,
        ),
        (
            "negative_size",
            r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>mock-bucket</Name><IsTruncated>false</IsTruncated>
  <Contents><Key>neg.bin</Key><Size>-5</Size><LastModified>2026-01-01T00:00:00Z</LastModified></Contents>
</ListBucketResult>"#,
        ),
    ];

    for (label, body) in cases {
        let body_str = body.to_string();
        let server = MockS3Server::start(move |_, _| MockResponse::ok_xml(body_str.clone()));
        let dir = tempfile::tempdir().unwrap();
        let started = std::time::Instant::now();
        let args = cli(&server, "list", &["s3://mock-bucket/", "--no-auto-hints"]);
        let (code, stdout, stderr) = run_cli(&args, dir.path());
        let elapsed = started.elapsed();
        let doc = failed_result(code, &stdout, &stderr, 3, "endpoint.malformed_response");
        assert_eq!(
            doc["error"]["retryable"], false,
            "{label}: malformed XML must be non-retryable"
        );
        assert!(
            elapsed < Duration::from_secs(3),
            "{label}: deterministic malformed XML must fail fast (<3s), took {elapsed:?}"
        );
        assert!(
            server.requests().len() <= 2,
            "{label}: must not retry malformed XML 10 times, got {} requests",
            server.requests().len()
        );
    }
}

#[test]
fn local_mock_cjk_50k_flat_list_low_probe_overhead_and_no_warning() {
    // Regression for P2: pure non-ASCII / CJK 50k flat bucket at 50ms RTT must
    // cut via Unicode RunScale/dense fraction with low probe count and zero
    // high-probe-overhead warning.
    let mut keys = Vec::with_capacity(50_000);
    for i in 0..50_000u32 {
        let c1 = char::from_u32(0x4E00 + (i / 100)).unwrap();
        let c2 = char::from_u32(0x4E00 + (i % 100)).unwrap();
        keys.push(format!("{c1}{c2}"));
    }
    keys.sort();
    let keys_srv = keys.clone();
    let server = MockS3Server::start(move |request, _| {
        std::thread::sleep(Duration::from_millis(20));
        MockResponse::ok_xml(emulated_list(&keys_srv, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "list", &["s3://mock-bucket/", "-c", "32"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["stats"]["objects"], 50_000);
    let probes = res["stats"]["probes"].as_u64().unwrap();
    let reqs = res["stats"]["requests"].as_u64().unwrap();
    assert!(
        probes <= 50 && probes < reqs,
        "CJK 50k flat list must stay low-probe (<= 50 and < data requests), got probes={probes}, requests={reqs}"
    );
    let warnings = res["warnings"].as_array().cloned().unwrap_or_default();
    assert!(
        !warnings
            .iter()
            .any(|w| w.as_str().is_some_and(|s| s.contains("probe"))),
        "CJK 50k flat list must not emit probe overhead warning: {warnings:?}"
    );
}

#[test]
fn local_mock_s3_output_501_conditional_put_fallback_fresh_and_resume() {
    // [P1-S3OUT-501-DEADCODE] Endpoints returning HTTP 501 NotImplemented on
    // conditional PUT headers (`If-None-Match` / `If-Match`) must cleanly fall
    // back to Fail-Closed HEAD+PUT on both fresh runs (with warning) and
    // mid-run checkpointed `--resume` runs.
    let keys: Vec<String> = (0..120).map(|i| format!("src/k{:04}", i)).collect();
    let objects = Arc::new(Mutex::new(BTreeMap::<String, Vec<u8>>::new()));
    let fail_after_page = Arc::new(AtomicUsize::new(0));
    let list_calls = Arc::new(AtomicUsize::new(0));
    let keys_srv = keys.clone();
    let obj_srv = Arc::clone(&objects);
    let fail_srv = Arc::clone(&fail_after_page);
    let list_srv = Arc::clone(&list_calls);

    let server = MockS3Server::start(move |request, _| {
        let key = request
            .path
            .trim_start_matches('/')
            .split_once('/')
            .map(|(_, k)| percent_decode(k))
            .unwrap_or_default();
        match request.method.as_str() {
            "GET" => {
                if !key.is_empty() && !request.query.contains_key("list-type") {
                    return match obj_srv.lock().unwrap().get(&key) {
                        Some(b) => MockResponse::ok_bytes(b.clone()),
                        None => MockResponse::error(404, "NoSuchKey", "missing"),
                    };
                }
                let prefix = query(&request, "prefix").unwrap_or("");
                if prefix.starts_with("src/") {
                    let n = list_srv.fetch_add(1, Ordering::SeqCst) + 1;
                    let limit = fail_srv.load(Ordering::SeqCst);
                    if limit > 0 && n > limit {
                        // Allow the async Parquet/S3 output writer to finish
                        // committing part 0 + `_checkpoint` from page 1 before
                        // injecting the mid-run source failure on page 2.
                        let deadline = std::time::Instant::now() + Duration::from_secs(3);
                        while std::time::Instant::now() < deadline {
                            if obj_srv.lock().unwrap().contains_key("out2/_checkpoint") {
                                break;
                            }
                            std::thread::sleep(Duration::from_millis(10));
                        }
                        return MockResponse::error(
                            403,
                            "AccessDenied",
                            "simulated mid-run failure for resume",
                        );
                    }
                    return MockResponse::ok_xml(emulated_list(&keys_srv, &request.query));
                }
                let st = obj_srv.lock().unwrap();
                let existing: Vec<String> = st
                    .keys()
                    .filter(|k| k.starts_with(prefix))
                    .cloned()
                    .collect();
                MockResponse::ok_xml(emulated_list(&existing, &request.query))
            }
            "HEAD" => {
                if obj_srv.lock().unwrap().contains_key(&key) {
                    MockResponse::empty_ok()
                } else {
                    MockResponse::error(404, "NoSuchKey", "missing")
                }
            }
            "PUT" => {
                let has_cond = request.headers.iter().any(|(k, _)| {
                    k.eq_ignore_ascii_case("if-none-match") || k.eq_ignore_ascii_case("if-match")
                });
                if has_cond {
                    return MockResponse::error(
                        501,
                        "NotImplemented",
                        "conditional headers not implemented",
                    );
                }
                obj_srv.lock().unwrap().insert(key, request.body.clone());
                MockResponse::empty_ok()
            }
            "DELETE" => {
                obj_srv.lock().unwrap().remove(&key);
                MockResponse::empty_ok()
            }
            _ => MockResponse::empty_ok(),
        }
    });

    let dir = tempfile::tempdir().unwrap();
    // 1) Fresh `-o s3://` run under 501 conditional PUT rejection.
    let args1 = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "--max-keys",
            "50",
            "--no-auto-hints",
            "-o",
            "s3://mock-bucket/out1/",
        ],
    );
    let (code, stdout, stderr) = run_cli_with_env(
        &args1,
        dir.path(),
        &[
            ("S3TL_S3_PART_ROWS", "50"),
            ("S3TL_INITIAL_BACKOFF_SECS", "0"),
        ],
    );
    let res1 = ok_result(code, &stdout, &stderr);
    assert_eq!(res1["stats"]["objects"], 120);
    let warnings = res1["warnings"].as_array().cloned().unwrap_or_default();
    assert!(
        warnings
            .iter()
            .any(|w| w.as_str().is_some_and(|s| s.contains("HEAD+PUT fallback"))),
        "expected 501 HEAD+PUT fallback warning, got: {warnings:?}"
    );
    assert!(objects.lock().unwrap().contains_key("out1/_manifest.json"));

    // 2) Interrupted mid-run + `--resume` on `-o s3://` under 501 conditional PUT rejection.
    list_calls.store(0, Ordering::SeqCst);
    fail_after_page.store(1, Ordering::SeqCst);
    let args2 = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "--max-keys",
            "50",
            "--no-auto-hints",
            "-o",
            "s3://mock-bucket/out2/",
        ],
    );
    let (c_fail, out_fail, err_fail) = run_cli_with_env(
        &args2,
        dir.path(),
        &[
            ("S3TL_S3_PART_ROWS", "50"),
            ("S3TL_INITIAL_BACKOFF_SECS", "0"),
        ],
    );
    assert_ne!(c_fail, 0, "expected mid-run failure: {out_fail} {err_fail}");
    assert!(
        objects.lock().unwrap().contains_key("out2/_checkpoint"),
        "_checkpoint must be saved via 501 fallback"
    );

    fail_after_page.store(0, Ordering::SeqCst);
    let args2_resume = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/src/",
            "--max-keys",
            "50",
            "--no-auto-hints",
            "-o",
            "s3://mock-bucket/out2/",
            "--resume",
        ],
    );
    let (c_ok, out_ok, err_ok) = run_cli_with_env(
        &args2_resume,
        dir.path(),
        &[
            ("S3TL_S3_PART_ROWS", "50"),
            ("S3TL_INITIAL_BACKOFF_SECS", "0"),
        ],
    );
    let res2 = ok_result(c_ok, &out_ok, &err_ok);
    assert_eq!(res2["stats"]["objects"], 120);
    let st = objects.lock().unwrap();
    let mut all_keys = Vec::new();
    for entry in res2["output"]["files"].as_array().unwrap() {
        let p = entry["path"].as_str().unwrap();
        let full = p.strip_prefix("s3://mock-bucket/").unwrap();
        all_keys.extend(parquet_keys(st.get(full).expect("part in S3")));
    }
    all_keys.sort();
    assert_eq!(all_keys, keys);
}

#[test]
fn local_mock_multi_dir_with_root_keys_list_diff_and_resume_no_overshoot() {
    // [P1-WAN-ROOT-KEY-CLIFF] 200 dirs x 10 files PLUS root-level direct files
    // (`_SUCCESS`, `README.md`, `dir_0042-sibling.txt`, `zzz_marker`) and a
    // 0-byte directory marker (`dir_0042/`). Both `list` and `diff` (and
    // `--resume`) must stay exact-leaf scoped with low probes (<= 4) and no
    // cross-directory overshoot amplification.
    let mut left_keys = Vec::with_capacity(2_010);
    let mut right_keys = Vec::with_capacity(2_010);
    for root in [
        "README.md",
        "_SUCCESS",
        "dir_0042-sibling.txt",
        "zzz_marker",
    ] {
        left_keys.push(root.to_string());
        if root != "dir_0042-sibling.txt" {
            right_keys.push(root.to_string());
        }
    }
    right_keys.push("zzz_right_only".to_string());
    for d in 0..200usize {
        if d == 42 {
            left_keys.push(format!("dir_{d:04}/"));
        }
        for f in 0..10usize {
            let k = format!("dir_{d:04}/f{f:02}.bin");
            left_keys.push(k.clone());
            if !(d == 100 && f == 0) {
                right_keys.push(k);
            }
        }
    }
    left_keys.sort();
    right_keys.sort();

    let total_xml_objects = Arc::new(AtomicUsize::new(0));
    let scoped_dir_reqs = Arc::new(AtomicUsize::new(0));
    let fail_on_prefix = Arc::new(Mutex::new(Option::<String>::None));
    let xml_counter = Arc::clone(&total_xml_objects);
    let scoped_counter = Arc::clone(&scoped_dir_reqs);
    let fail_srv = Arc::clone(&fail_on_prefix);
    let left_srv = left_keys.clone();
    let right_srv = right_keys.clone();

    let server = MockS3Server::start(move |request, _| {
        let bucket = request
            .path
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("");
        if !request.query.contains_key("delimiter") {
            // Small simulated RTT so startup discovery finishes alongside page 1
            // instead of Segment 0 racing through all 2,005 keys on 0ms loopback.
            std::thread::sleep(Duration::from_millis(15));
            if query(&request, "prefix").is_some_and(|p| p.starts_with("dir_")) {
                scoped_counter.fetch_add(1, Ordering::Relaxed);
            }
        }
        if let Some(bad_pfx) = fail_srv.lock().unwrap().as_deref()
            && query(&request, "prefix") == Some(bad_pfx)
            && !request.query.contains_key("delimiter")
        {
            return MockResponse::error(403, "AccessDenied", "simulated mid-run failure");
        }
        let keys = if bucket == "left" {
            &left_srv
        } else {
            &right_srv
        };
        let xml = emulated_list_stable(keys, &request.query);
        xml_counter.fetch_add(xml.matches("<Contents>").count(), Ordering::Relaxed);
        MockResponse::ok_xml(xml)
    });

    let dir = tempfile::tempdir().unwrap();
    // 1) `list` on mixed root-files + 200 dirs bucket.
    let list_out = dir.path().join("list-out");
    let args_list = cli(
        &server,
        "list",
        &["s3://left/", "-c", "64", "-o", list_out.to_str().unwrap()],
    );
    let (code, stdout, stderr) = run_cli(&args_list, dir.path());
    let res_list = ok_result(code, &stdout, &stderr);
    assert_eq!(res_list["stats"]["objects"], left_keys.len() as u64);
    let list_probes = res_list["stats"]["probes"].as_u64().unwrap();
    let list_xml = total_xml_objects.swap(0, Ordering::Relaxed);
    let list_scoped = scoped_dir_reqs.swap(0, Ordering::Relaxed);
    assert!(
        list_scoped >= 50,
        "list with root files must activate exact_leaf_prefixes (scoped_dir_reqs >= 50), got {list_scoped}"
    );
    assert!(
        list_probes <= 4,
        "list with root files must stay <= 4 probes, got {list_probes}"
    );
    assert!(
        list_xml <= 3_500,
        "list with root files must avoid 17.7x overshoot (<= 3,500 XML objects), got {list_xml}"
    );
    let mut got_list_keys = dataset_keys(&list_out);
    got_list_keys.sort();
    assert_eq!(got_list_keys, left_keys);

    // 2) `diff` on mixed root-files + 200 dirs buckets.
    let diff_out = dir.path().join("diff-out");
    let args_diff = cli(
        &server,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "-c",
            "64",
            "-o",
            diff_out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args_diff, dir.path());
    let res_diff = ok_result(code, &stdout, &stderr);
    // Differences: left_only = dir_0042-sibling.txt, dir_0042/, dir_0100/f00.bin (3);
    // right_only = zzz_right_only (1).
    assert_eq!(res_diff["diff"]["left_only"], 3);
    assert_eq!(res_diff["diff"]["right_only"], 1);
    assert_eq!(res_diff["diff"]["changed"], 0);
    let diff_probes = res_diff["stats"]["probes"].as_u64().unwrap();
    let diff_xml = total_xml_objects.swap(0, Ordering::Relaxed);
    let diff_scoped = scoped_dir_reqs.swap(0, Ordering::Relaxed);
    assert!(
        diff_scoped >= 100,
        "diff with root files must activate exact_leaf_prefixes (scoped_dir_reqs >= 100), got {diff_scoped}"
    );
    assert!(
        diff_probes <= 4,
        "diff with root files must stay <= 4 probes, got {diff_probes}"
    );
    assert!(
        diff_xml <= 7_000,
        "diff with root files must avoid 26.5x overshoot (<= 7,000 XML objects), got {diff_xml}"
    );
    let mut got_diff_keys = dataset_keys(&diff_out);
    got_diff_keys.sort();
    assert_eq!(
        got_diff_keys,
        vec![
            "dir_0042-sibling.txt",
            "dir_0042/",
            "dir_0100/f00.bin",
            "zzz_right_only",
        ]
    );

    // 3) Mid-run failure + `--resume` on mixed root-files + 200 dirs bucket.
    let resume_out = dir.path().join("list-resume");
    *fail_on_prefix.lock().unwrap() = Some("dir_0150/".to_string());
    let args_fail = cli(
        &server,
        "list",
        &["s3://left/", "-c", "64", "-o", resume_out.to_str().unwrap()],
    );
    let (c_fail, _, _) = run_cli_with_env(&args_fail, dir.path(), &[("S3TL_WAL_PART_ROWS", "100")]);
    assert_ne!(c_fail, 0, "expected mid-run failure at dir_0150/");

    *fail_on_prefix.lock().unwrap() = None;
    let args_res = cli(
        &server,
        "list",
        &[
            "s3://left/",
            "-c",
            "64",
            "-o",
            resume_out.to_str().unwrap(),
            "--resume",
        ],
    );
    let (c_ok, out_ok, err_ok) =
        run_cli_with_env(&args_res, dir.path(), &[("S3TL_WAL_PART_ROWS", "100")]);
    let res_resumed = ok_result(c_ok, &out_ok, &err_ok);
    assert_eq!(res_resumed["stats"]["objects"], left_keys.len() as u64);
    let mut resumed_keys = dataset_keys(&resume_out);
    resumed_keys.sort();
    assert_eq!(resumed_keys, left_keys);
}

#[test]
fn local_mock_service_error_echoed_secrets_redacted_in_stdout_stderr_and_trace() {
    // [P1-REDACT-S3-ERR-LEAK] Echoing HTTP 403 XML error body carrying XML
    // attributes, AccessKeyId, Signature, StringToSign, KV tokens, JSON fields,
    // and embedded URL userinfo must be completely redacted across stdout JSON,
    // stderr, and `--trace` for `list`, `diff`, and `check`.
    let body = concat!(
        r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code>"#,
        r#"<AWSAccessKeyId attr="1">SECRET_ATTR_AKID_99</AWSAccessKeyId>"#,
        r#"<AccessKeyId>SECRET_PLAIN_AKID_88</AccessKeyId>"#,
        r#"<Signature>SECRET_XML_SIG_77</Signature>"#,
        r#"<StringToSign>SECRET_STS_66</StringToSign>"#,
        r#"<Message>denied AWSAccessKeyId=SECRET_KV_AKID_55 aws_access_key_id=SECRET_ENV_AKID_44 "#,
        r#"Signature=SECRET_KV_SIG_33 http://u:SECRET_URL_PW_22@127.0.0.1:9000/b "#,
        r#"{"x-amz-security-token":"SECRET_JSON_TOK_11","signature":"SECRET_JSON_SIG_10","password":"SECRET_JSON_PW_09"}</Message></Error>"#
    );
    let server = MockS3Server::start(move |_, _| MockResponse {
        status: 403,
        reason: "Forbidden",
        headers: vec![("Content-Type".to_string(), "application/xml".to_string())],
        body: body.as_bytes().to_vec(),
        drop_connection: false,
    });
    let dir = tempfile::tempdir().unwrap();
    let secrets = [
        "SECRET_ATTR_AKID_99",
        "SECRET_PLAIN_AKID_88",
        "SECRET_XML_SIG_77",
        "SECRET_STS_66",
        "SECRET_KV_AKID_55",
        "SECRET_ENV_AKID_44",
        "SECRET_KV_SIG_33",
        "SECRET_URL_PW_22",
        "SECRET_JSON_TOK_11",
        "SECRET_JSON_SIG_10",
        "SECRET_JSON_PW_09",
    ];
    for (label, cmd, extra) in [
        ("list", "list", vec!["s3://mock-bucket/", "--no-auto-hints"]),
        (
            "diff",
            "diff",
            vec!["s3://left/", "s3://right/", "--no-auto-hints"],
        ),
        ("check", "check", vec!["s3://mock-bucket/"]),
    ] {
        let trace_path = dir.path().join(format!("{label}.trace.jsonl"));
        let mut owned: Vec<String> = extra.iter().map(|s| s.to_string()).collect();
        owned.push("--trace".to_string());
        owned.push(trace_path.to_str().unwrap().to_string());
        let refs: Vec<&str> = owned.iter().map(String::as_str).collect();
        let args = cli(&server, cmd, &refs);
        let (code, stdout, stderr) = run_cli(&args, dir.path());
        assert_eq!(code, 3, "{label}: expected setup error exit 3");
        let trace = std::fs::read_to_string(&trace_path).unwrap_or_default();
        for secret in secrets {
            assert!(
                !stdout.contains(secret),
                "{label}: stdout leaked {secret}: {stdout}"
            );
            assert!(
                !stderr.contains(secret),
                "{label}: stderr leaked {secret}: {stderr}"
            );
            assert!(
                !trace.contains(secret),
                "{label}: trace leaked {secret}: {trace}"
            );
        }
    }
}

#[test]
fn local_mock_nested_hive_exact_leaves_and_accurate_probe_telemetry() {
    // [P2-WAN-NESTED-HIVE-PROBES]
    // 1) Nested single-root small Hive tree `2026/month=01..10/day=01..20/` x 10
    //    files (200 leaves) must use exact leaf prefix scoping in `diff` with
    //    zero cross-directory overshoot and no probe-exceeded warning.
    let mut left_keys = Vec::with_capacity(2_000);
    let mut right_keys = Vec::with_capacity(2_000);
    for m in 1..=10usize {
        for d in 1..=20usize {
            for f in 0..10usize {
                let k = format!("2026/month={m:02}/day={d:02}/part-{f:02}.parquet");
                left_keys.push(k.clone());
                if !(m == 5 && d == 10 && f == 0) {
                    right_keys.push(k);
                }
            }
        }
    }
    left_keys.sort();
    right_keys.sort();
    let xml_objects = Arc::new(AtomicUsize::new(0));
    let wire_probes = Arc::new(AtomicUsize::new(0));
    let xml_srv = Arc::clone(&xml_objects);
    let probe_srv = Arc::clone(&wire_probes);
    let l_srv = left_keys.clone();
    let r_srv = right_keys.clone();

    let server = MockS3Server::start(move |request, _| {
        let bucket = request
            .path
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("");
        if request.query.contains_key("delimiter")
            || request.query.get("max-keys").map(String::as_str) == Some("1")
        {
            probe_srv.fetch_add(1, Ordering::Relaxed);
        }
        let keys = if bucket == "left" { &l_srv } else { &r_srv };
        let xml = emulated_list_stable(keys, &request.query);
        xml_srv.fetch_add(xml.matches("<Contents>").count(), Ordering::Relaxed);
        MockResponse::ok_xml(xml)
    });

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("nested-hive");
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "-c",
            "64",
            "-o",
            out.to_str().unwrap(),
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["diff"]["left_only"], 1);
    assert_eq!(res["diff"]["right_only"], 0);
    assert_eq!(res["diff"]["equal"], 1_999);
    let got_xml = xml_objects.load(Ordering::Relaxed);
    // On a 0ms loopback mock, Segment 0 can finish up to all 3,999 objects
    // while 3-RTT nested discovery finishes and dispatches the 200 exact leaves
    // (3,999 + 3,999 = 7,998 max), vs > 20,000–200,000 without exact-leaf scoping.
    assert!(
        got_xml <= 8_200,
        "nested Hive exact-leaf diff must avoid un-scoped overshoot (<= 8,200 XML objects), got {got_xml}"
    );
    let reported_probes = res["stats"]["probes"].as_u64().unwrap() as usize;
    let hedged = res["stats"]["hedged"].as_u64().unwrap_or(0) as usize;
    let actual_wire_probes = wire_probes.load(Ordering::Relaxed);
    assert!(
        reported_probes >= actual_wire_probes && reported_probes <= actual_wire_probes + hedged + 4,
        "[P2-PROBE-PREDISPATCH-INFLATION] stats.probes must track wire probes without undercounting or inflation (reported={reported_probes}, wire={actual_wire_probes}, hedged={hedged})"
    );
    let warnings = res["warnings"].as_array().cloned().unwrap_or_default();
    assert!(
        !warnings
            .iter()
            .any(|w| w.as_str().is_some_and(|s| s.contains("probe"))),
        "nested Hive diff must not emit probe overhead warning: {warnings:?}"
    );

    // 2) Truncated 1,200-dir diff where `bisect_tails` dispatches probes while
    //    the listing runs concurrently: `stats.probes` must match actual wire
    //    probes (never undercounting mid-flight cancelled probes or inflating pre-send).
    let mut wide_keys = Vec::with_capacity(2_400);
    for d in 0..1_200usize {
        wide_keys.push(format!("dir_{d:04}/a.bin"));
        wide_keys.push(format!("dir_{d:04}/b.bin"));
    }
    wide_keys.sort();
    let wide_wire_probes = Arc::new(AtomicUsize::new(0));
    let wp_srv = Arc::clone(&wide_wire_probes);
    let wk_srv = wide_keys.clone();
    let server2 = MockS3Server::start(move |request, _| {
        if request.query.contains_key("delimiter")
            || request.query.get("max-keys").map(String::as_str) == Some("1")
            || (request.query.get("max-keys").map(String::as_str) == Some("256")
                && request
                    .query
                    .get("start-after")
                    .is_some_and(|s| s.ends_with('/')))
        {
            wp_srv.fetch_add(1, Ordering::Relaxed);
        }
        std::thread::sleep(Duration::from_millis(15));
        MockResponse::ok_xml(emulated_list_stable(&wk_srv, &request.query))
    });
    let out2 = dir.path().join("wide-1200");
    let args2 = cli(
        &server2,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "-c",
            "64",
            "-o",
            out2.to_str().unwrap(),
        ],
    );
    let (c2, o2, e2) = run_cli(&args2, dir.path());
    drop(server2);
    let res2 = ok_result(c2, &o2, &e2);
    assert_eq!(res2["diff"]["equal"], 2_400);
    let reported2 = res2["stats"]["probes"].as_u64().unwrap() as usize;
    let hedged2 = res2["stats"]["hedged"].as_u64().unwrap_or(0) as usize;
    let wire2 = wide_wire_probes.load(Ordering::Relaxed);
    assert!(
        reported2 >= wire2 && reported2 <= wire2 + hedged2 + 24,
        "[P2-PROBE-PREDISPATCH-INFLATION] stats.probes ({reported2}) must track wire probes ({wire2}, hedged={hedged2}) without undercounting or inflation"
    );
}

#[test]
fn local_mock_region_redirect_307_fails_fast_and_surfaces_bucket_region() {
    // [P2-PROTO-REGION-REDIRECT] HTTP 307 TemporaryRedirect with
    // `x-amz-bucket-region` must fail fast (no same-region retry storm) and
    // surface the detected region directly in both error.message and error.hint.
    let body = r#"<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>TemporaryRedirect</Code>
  <Message>Please re-send this request to the specified temporary endpoint.</Message>
</Error>"#;
    let server = MockS3Server::start(move |_, _| MockResponse {
        status: 307,
        reason: "Temporary Redirect",
        headers: vec![
            ("Content-Type".to_string(), "application/xml".to_string()),
            (
                "x-amz-bucket-region".to_string(),
                "ap-southeast-1".to_string(),
            ),
        ],
        body: body.as_bytes().to_vec(),
        drop_connection: false,
    });
    let dir = tempfile::tempdir().unwrap();

    // `list` must fail fast with exit 3, config.wrong_region, <= 2 requests, and hint mentioning ap-southeast-1.
    let started = std::time::Instant::now();
    let args_list = cli(
        &server,
        "list",
        &[
            "s3://mock-bucket/",
            "--region",
            "us-east-1",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args_list, dir.path());
    let doc = failed_result(code, &stdout, &stderr, 3, "config.wrong_region");
    assert_eq!(doc["error"]["retryable"], false);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "307 TemporaryRedirect must fail fast, took {:?}",
        started.elapsed()
    );
    assert!(
        server.requests().len() <= 2,
        "307 TemporaryRedirect must not retry blindly, got {} requests",
        server.requests().len()
    );
    let msg = doc["error"]["message"].as_str().unwrap_or("");
    let hint = doc["error"]["hint"].as_str().unwrap_or("");
    assert!(
        msg.contains("ap-southeast-1") && hint.contains("ap-southeast-1"),
        "expected detected region 'ap-southeast-1' in message ({msg}) and hint ({hint})"
    );

    // `check` must also surface `ap-southeast-1` in error.message and error.hint.
    let args_check = cli(
        &server,
        "check",
        &["s3://mock-bucket/", "--region", "us-east-1"],
    );
    let (c_chk, o_chk, e_chk) = run_cli(&args_check, dir.path());
    let doc_chk = failed_result(c_chk, &o_chk, &e_chk, 3, "config.wrong_region");
    let chk_msg = doc_chk["error"]["message"].as_str().unwrap_or("");
    let chk_hint = doc_chk["error"]["hint"].as_str().unwrap_or("");
    assert!(
        chk_msg.contains("ap-southeast-1") && chk_hint.contains("ap-southeast-1"),
        "check must surface 'ap-southeast-1' in message ({chk_msg}) and hint ({chk_hint})"
    );
}

#[test]
fn local_mock_2500_daily_dirs_and_heavy_tail_dual_gear_read_amp() {
    // [P1-2] Blind Spot 3:
    // Part A: 2,500 daily dirs x 3 files (7,500 objects) must list & diff with
    // exact counts, Parquet integrity, low XML read amplification (<= 1.35x),
    // and zero false read-amp warnings.
    let mut daily_keys = Vec::with_capacity(7_500);
    for d in 0..2_500 {
        for f in 0..3 {
            daily_keys.push(format!("dt=2025-{d:04}/part-{f:02}.parquet"));
        }
    }
    daily_keys.sort();
    let mut daily_right = daily_keys.clone();
    // Mutate a handful of keys so diff exercises left_only / right_only / changed / equal.
    daily_right.remove(10);
    daily_right.remove(3_000);
    daily_right.push("dt=2025-1234/part-99.parquet".to_string());
    daily_right.sort();

    let xml_objs_served = Arc::new(AtomicUsize::new(0));
    let xml_cnt = Arc::clone(&xml_objs_served);
    let left_a = daily_keys.clone();
    let right_a = daily_right.clone();
    let server_a = MockS3Server::start(move |request, _| {
        let bucket = request
            .path
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("");
        let keys = if bucket == "right" { &right_a } else { &left_a };
        let xml = emulated_list_stable(keys, &request.query);
        if !request.query.contains_key("delimiter")
            && request.query.get("max-keys").map(String::as_str) != Some("1")
        {
            xml_cnt.fetch_add(xml.matches("<Contents>").count(), Ordering::Relaxed);
        }
        MockResponse::ok_xml(xml)
    });

    let dir = tempfile::tempdir().unwrap();
    let list_out = dir.path().join("list-2500x3");
    let args_list = cli(
        &server_a,
        "list",
        &["s3://left/", "-o", list_out.to_str().unwrap()],
    );
    let (cl, ol, el) = run_cli(&args_list, dir.path());
    let res_l = ok_result(cl, &ol, &el);
    assert_eq!(res_l["stats"]["objects"], 7_500);
    let served_list = xml_objs_served.swap(0, Ordering::SeqCst);
    let read_amp_list = served_list as f64 / 7_500.0;
    assert!(
        read_amp_list <= 1.35,
        "[P1-2] 2,500x3 list XML read_amp too high: {read_amp_list:.3}x ({served_list}/7500)"
    );
    let warnings_l = res_l["warnings"].as_array().cloned().unwrap_or_default();
    assert!(
        !warnings_l.iter().any(|w| {
            let s = w.as_str().unwrap_or("");
            s.contains("amplification") || s.contains("re-read") || s.contains("overshoot")
        }),
        "[P1-2] unexpected read-amp warning on healthy 2,500x3 list: {warnings_l:?}"
    );
    let mut pq_list_rows = 0usize;
    for f in res_l["output"]["files"].as_array().unwrap() {
        let bytes = std::fs::read(f["path"].as_str().unwrap()).unwrap();
        pq_list_rows += parquet_keys(&bytes).len();
    }
    assert_eq!(pq_list_rows, 7_500);

    let diff_out = dir.path().join("diff-2500x3");
    let args_diff = cli(
        &server_a,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "-o",
            diff_out.to_str().unwrap(),
        ],
    );
    let (cd, od, ed) = run_cli(&args_diff, dir.path());
    let res_d = ok_result(cd, &od, &ed);
    assert_eq!(res_d["diff"]["left_only"], 2);
    assert_eq!(res_d["diff"]["right_only"], 1);
    assert_eq!(res_d["diff"]["changed"], 0);
    assert_eq!(res_d["diff"]["equal"], 7_498);
    let served_diff = xml_objs_served.swap(0, Ordering::SeqCst);
    let read_amp_diff = served_diff as f64 / (7_500.0 + 7_499.0);
    assert!(
        read_amp_diff <= 1.35,
        "[P1-2] 2,500x3 diff XML read_amp too high: {read_amp_diff:.3}x ({served_diff}/14999)"
    );

    // Part B: Heavy-tail mixed (2,498 dirs x 2 files + 2 hot dirs x 25,000 files = 54,996 objects).
    let mut heavy_keys = Vec::with_capacity(54_996);
    for d in 0..2_500 {
        let n = if d == 100 || d == 2_400 { 25_000 } else { 2 };
        for f in 0..n {
            heavy_keys.push(format!("dt=2025-{d:04}/f-{f:05}.dat"));
        }
    }
    heavy_keys.sort();
    let mut heavy_right = heavy_keys.clone();
    heavy_right.remove(200);
    heavy_right.push("dt=2025-2400/f-99999.dat".to_string());
    heavy_right.sort();

    let hl = heavy_keys.clone();
    let hr = heavy_right.clone();
    let server_b = MockS3Server::start(move |request, _| {
        let bucket = request
            .path
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("");
        let keys = if bucket == "right" { &hr } else { &hl };
        MockResponse::ok_xml(emulated_list_stable(keys, &request.query))
    });

    let heavy_list_out = dir.path().join("list-heavy-tail");
    let args_hl = cli(
        &server_b,
        "list",
        &["s3://left/", "-o", heavy_list_out.to_str().unwrap()],
    );
    let (chl, ohl, ehl) = run_cli(&args_hl, dir.path());
    let res_hl = ok_result(chl, &ohl, &ehl);
    assert_eq!(res_hl["stats"]["objects"], 54_996);
    let mut pq_hl_rows = 0usize;
    for f in res_hl["output"]["files"].as_array().unwrap() {
        let bytes = std::fs::read(f["path"].as_str().unwrap()).unwrap();
        pq_hl_rows += parquet_keys(&bytes).len();
    }
    assert_eq!(pq_hl_rows, 54_996);

    let heavy_diff_out = dir.path().join("diff-heavy-tail");
    let args_hd = cli(
        &server_b,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "-o",
            heavy_diff_out.to_str().unwrap(),
        ],
    );
    let (chd, ohd, ehd) = run_cli(&args_hd, dir.path());
    let res_hd = ok_result(chd, &ohd, &ehd);
    assert_eq!(res_hd["diff"]["left_only"], 1);
    assert_eq!(res_hd["diff"]["right_only"], 1);
    assert_eq!(res_hd["diff"]["changed"], 0);
    assert_eq!(res_hd["diff"]["equal"], 54_995);
}

#[test]
fn local_mock_diff_checksum_2000_global_head_concurrency_capped() {
    // [P2-3]: `diff --compare checksum` without `-c` over 2,000 same-size
    // ETag-mismatched objects must keep global concurrent HEAD requests <= AUTO_CEILING (1,024).
    let keys: Vec<String> = (0..2_000).map(|i| format!("obj-{i:05}.bin")).collect();
    let head_in_flight = Arc::new(AtomicUsize::new(0));
    let head_peak = Arc::new(AtomicUsize::new(0));
    let hif = Arc::clone(&head_in_flight);
    let hp = Arc::clone(&head_peak);
    let keys_srv = keys.clone();

    let server = MockS3Server::start(move |request, _| {
        let (bucket, key) = request
            .path
            .trim_start_matches('/')
            .split_once('/')
            .map_or((request.path.trim_start_matches('/'), ""), |(b, k)| (b, k));
        if request.method == "HEAD" {
            let cur = hif.fetch_add(1, Ordering::SeqCst) + 1;
            hp.fetch_max(cur, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(2));
            let idx: usize = key
                .strip_prefix("obj-")
                .and_then(|s| s.strip_suffix(".bin"))
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let cs = if idx.is_multiple_of(2) || bucket == "left" {
                "AAAAAA=="
            } else {
                "BBBBBB=="
            };
            hif.fetch_sub(1, Ordering::SeqCst);
            return MockResponse::empty_ok()
                .with_header("x-amz-checksum-crc32", cs)
                .with_header("x-amz-checksum-type", "FULL_OBJECT");
        }
        let etag = if bucket == "left" {
            "a".repeat(32)
        } else {
            "b".repeat(32)
        };
        let sa = request.query.get("start-after").map(String::as_str);
        let tok = request.query.get("continuation-token").map(String::as_str);
        let max_k: usize = request
            .query
            .get("max-keys")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1000);
        let after = tok.or(sa);
        let start_idx = match after {
            Some(a) => keys_srv.partition_point(|k| k.as_str() <= a),
            None => 0,
        };
        let end_idx = (start_idx + max_k).min(keys_srv.len());
        let truncated = end_idx < keys_srv.len();
        let next = truncated.then(|| keys_srv[end_idx - 1].as_str());
        MockResponse::ok_xml(
            PageXml {
                prefix: "",
                max_keys: max_k as i32,
                objects: keys_srv[start_idx..end_idx]
                    .iter()
                    .map(|k| ObjectXml {
                        key: k,
                        size: 128,
                        etag: etag.clone(),
                        last_modified: "2026-12-26T00:00:00.000Z".to_string(),
                    })
                    .collect(),
                common_prefixes: &[],
                truncated,
                next_token: next,
                key_count: true,
                url_encoded: false,
            }
            .render(),
        )
    });

    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "diff",
        &[
            "s3://left/",
            "s3://right/",
            "--compare",
            "checksum",
            "--no-auto-hints",
        ],
    );
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["diff"]["verified_equal"], 1_000);
    assert_eq!(res["diff"]["equal"], 1_000);
    assert_eq!(res["diff"]["changed"], 1_000);
    assert_eq!(res["diff"]["unverified"], 0);
    let observed_peak = head_peak.load(Ordering::SeqCst);
    assert!(
        observed_peak <= 1_024,
        "[P2-3] global HEAD concurrency exceeded AUTO_CEILING (1,024): peak={observed_peak}"
    );
    let reported_peak = res["stats"]["peak_concurrency"].as_u64().unwrap_or(0);
    assert!(
        reported_peak <= 1_024,
        "[P2-3] reported stats.peak_concurrency exceeded 1,024: {reported_peak}"
    );
}

#[test]
fn local_mock_diff_overlapping_16_prefix_80k_probe_budget() {
    // [P2-4]: Overlapping 16-prefix 80k diff must avoid duplicate micro-probes
    // across mirrored prefixes (keeping total probes <= 45).
    let mut keys = Vec::with_capacity(80_000);
    for p in 0..16 {
        for i in 0..5_000 {
            keys.push(format!("p{p:02}/obj-{i:05}.dat"));
        }
    }
    keys.sort();
    let mut right_keys = keys.clone();
    right_keys.remove(123);
    right_keys.push("p15/obj-99999.dat".to_string());
    right_keys.sort();

    let ls = keys.clone();
    let rs = right_keys.clone();
    let server = MockS3Server::start(move |request, _| {
        let bucket = request
            .path
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("");
        let ks = if bucket == "right" { &rs } else { &ls };
        MockResponse::ok_xml(emulated_list_stable(ks, &request.query))
    });

    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "diff", &["s3://left/", "s3://right/", "-c", "64"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["diff"]["left_only"], 1);
    assert_eq!(res["diff"]["right_only"], 1);
    assert_eq!(res["diff"]["changed"], 0);
    assert_eq!(res["diff"]["equal"], 79_999);
    let probes = res["stats"]["probes"].as_u64().unwrap_or(0);
    assert!(
        probes <= 45,
        "[P2-4] overlapping 16-prefix 80k diff issued too many probes: {probes} (expected <= 45)"
    );
}

#[test]
fn local_mock_diff_disjoint_80k_no_right_page1_reread() {
    // [P3-2]: Disjoint two-bucket 80k diff (`a_*` vs `b_*`) must NOT re-read
    // right-bucket Page 1 (`b_000000..b_000999`) a second time.
    let left_keys: Vec<String> = (0..80_000).map(|i| format!("a_{i:06}")).collect();
    let right_keys: Vec<String> = (0..80_000).map(|i| format!("b_{i:06}")).collect();
    let right_b0_hits = Arc::new(AtomicUsize::new(0));
    let right_data_reqs = Arc::new(AtomicUsize::new(0));
    let rb0 = Arc::clone(&right_b0_hits);
    let rdata = Arc::clone(&right_data_reqs);
    let ls = left_keys.clone();
    let rs = right_keys.clone();

    let server = MockS3Server::start(move |request, _| {
        let bucket = request
            .path
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("");
        let ks = if bucket == "right" { &rs } else { &ls };
        let xml = emulated_list_stable(ks, &request.query);
        let is_data = request.query.get("max-keys").map(String::as_str) != Some("1")
            && !request.query.contains_key("delimiter");
        if bucket == "right" && is_data {
            rdata.fetch_add(1, Ordering::Relaxed);
            if xml.contains("<Key>b_000000</Key>") {
                rb0.fetch_add(1, Ordering::Relaxed);
            }
        }
        MockResponse::ok_xml(xml)
    });

    let dir = tempfile::tempdir().unwrap();
    let args = cli(&server, "diff", &["s3://left/", "s3://right/", "-c", "64"]);
    let (code, stdout, stderr) = run_cli(&args, dir.path());
    let res = ok_result(code, &stdout, &stderr);
    assert_eq!(res["diff"]["left_only"], 80_000);
    assert_eq!(res["diff"]["right_only"], 80_000);
    let b0_reads = right_b0_hits.load(Ordering::Relaxed);
    let r_reqs = right_data_reqs.load(Ordering::Relaxed);
    assert_eq!(
        b0_reads, 1,
        "[P3-2] right-bucket Page 1 (b_000000) was re-read {b0_reads} times (r_data={r_reqs})"
    );
    assert!(
        r_reqs <= 84,
        "[P3-2] disjoint 80k diff right data requests should be ~80-82, got {r_reqs}"
    );
}

#[test]
fn local_mock_stdout_broken_pipe_clean_stderr_no_error_log_spam() {
    // [P3-3]: Closing stdout on `list -o -` must exit 5 with valid `s3tl.result/2`
    // JSON on stderr and ZERO `ERROR` log spam on stderr.
    use std::io::{BufRead, BufReader};

    let keys = sorted((0..20_000).map(|i| format!("k/{i:06}")).collect());
    let server = MockS3Server::start(move |request, _| {
        MockResponse::ok_xml(emulated_list(&keys, &request.query))
    });
    let dir = tempfile::tempdir().unwrap();
    let args = cli(
        &server,
        "list",
        &["s3://mock-bucket/", "-o", "-", "--no-auto-hints", "-c", "1"],
    );
    let mut child = mock_command(dir.path(), &[])
        .args(&args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn s3tl list -o -");

    let stdout = child.stdout.take().expect("piped stdout");
    let mut reader = BufReader::new(stdout);
    let mut first_line = String::new();
    assert!(reader.read_line(&mut first_line).unwrap() > 0);
    drop(reader);

    let output = child.wait_with_output().expect("wait s3tl");
    let code = output.status.code().unwrap_or(-1);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(code, 5, "expected exit 5 on BrokenPipe, stderr={stderr}");
    assert!(
        !stderr.contains(" ERROR ") && !stderr.starts_with("ERROR "),
        "[P3-3] BrokenPipe must not emit ERROR log spam on stderr: {stderr}"
    );
    let last_line = stderr.lines().last().unwrap_or("").trim();
    let doc: Value = serde_json::from_str(last_line).unwrap_or_else(|e| {
        panic!("expected valid s3tl.result/2 JSON on stderr tail: {e}\n{stderr}")
    });
    assert_eq!(doc["schema"], "s3tl.result/2");
    assert_eq!(doc["exit_code"], 5);
    assert_eq!(doc["error"]["code"], "output.write_failed");
}

#[test]
fn local_mock_check_broken_start_after_max_keys_and_delimiter() {
    let dir = tempfile::tempdir().unwrap();

    // Case A [P1-3]: `start-after` silently returns 0 objects on a 2-key prefix -> exit 3, compat.start_after_broken.
    let keys_two = vec!["a.txt".to_string(), "b.txt".to_string()];
    let srv_silent = MockS3Server::start(move |request, _| {
        if request.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        if request.query.contains_key("start-after") {
            return MockResponse::ok_xml(list_bucket_xml("", 1, &[], &[], false, None));
        }
        MockResponse::ok_xml(emulated_list_stable(&keys_two, &request.query))
    });
    let (ca, oa, ea) = run_cli(&cli(&srv_silent, "check", &["s3://bkt/"]), dir.path());
    let doc_a = failed_result(ca, &oa, &ea, 3, "compat.start_after_broken");
    assert_eq!(doc_a["check"]["probe"]["overall_status"], "partial");
    assert_eq!(
        doc_a["check"]["probe"]["capabilities"]["start_after"]["status"],
        "broken"
    );

    // Case B [P1-3]: empty prefix and single-object prefix skip start-after -> exit 0, status = "skipped".
    for (label, ks) in [("empty", vec![]), ("single", vec!["only.txt".to_string()])] {
        let srv = MockS3Server::start(move |request, _| {
            if request.method == "HEAD" {
                return MockResponse::empty_ok();
            }
            MockResponse::ok_xml(emulated_list_stable(&ks, &request.query))
        });
        let (c, o, e) = run_cli(&cli(&srv, "check", &["s3://bkt/"]), dir.path());
        let doc = ok_result(c, &o, &e);
        assert_eq!(
            doc["check"]["probe"]["capabilities"]["start_after"]["status"], "skipped",
            "expected start_after=skipped for {label} prefix"
        );
    }

    // Case C [P2-2]: `max-keys=1` returning > 1 objects -> exit 3, compat.pagination_broken (`max_keys_ignored`).
    let srv_maxk = MockS3Server::start(move |request, _| {
        if request.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        if request.query.get("max-keys").map(String::as_str) == Some("1")
            && !request.query.contains_key("delimiter")
        {
            return MockResponse::ok_xml(list_bucket_xml(
                "",
                1,
                &["a.txt", "b.txt"],
                &[],
                false,
                None,
            ));
        }
        MockResponse::ok_xml(list_bucket_xml(
            "",
            1000,
            &["a.txt", "b.txt"],
            &[],
            false,
            None,
        ))
    });
    let (cc, oc, ec) = run_cli(&cli(&srv_maxk, "check", &["s3://bkt/"]), dir.path());
    let doc_c = failed_result(cc, &oc, &ec, 3, "compat.pagination_broken");
    let tests_c = doc_c["check"]["probe"]["tests"].as_array().unwrap();
    assert!(
        tests_c
            .iter()
            .any(|t| t["diagnostic_code"] == "max_keys_ignored"),
        "expected max_keys_ignored diagnostic in check tests: {tests_c:?}"
    );

    // Case D [P2-2]: `delimiter=/` returning 0 objects & 0 common prefixes on a non-empty prefix -> exit 3 (`delimiter_broken`).
    let keys_dir = vec!["sub/a.txt".to_string(), "sub/b.txt".to_string()];
    let srv_delim = MockS3Server::start(move |request, _| {
        if request.method == "HEAD" {
            return MockResponse::empty_ok();
        }
        if request.query.contains_key("delimiter") {
            return MockResponse::ok_xml(list_bucket_xml("", 1000, &[], &[], false, None));
        }
        MockResponse::ok_xml(emulated_list_stable(&keys_dir, &request.query))
    });
    let (cd, od, ed) = run_cli(&cli(&srv_delim, "check", &["s3://bkt/"]), dir.path());
    let doc_d = failed_result(cd, &od, &ed, 3, "endpoint.inconsistent_listing");
    let tests_d = doc_d["check"]["probe"]["tests"].as_array().unwrap();
    assert!(
        tests_d
            .iter()
            .any(|t| t["diagnostic_code"] == "delimiter_broken"),
        "expected delimiter_broken diagnostic in check tests: {tests_d:?}"
    );
}
