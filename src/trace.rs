//! Structured S3-compatible observability trace module.
//!
//! Every listing page request, `s3tl check` compatibility probe (`HeadBucket` /
//! `ListObjectsV2` / `ListObjectVersions`), adaptive window probe (`Probe`),
//! and segment summary produces one [`S3CompatEvent`] written via a
//! [`S3TraceWriter`]. The trace target (`--trace`) is one of:
//!   - [`JsonlTraceWriter`]  — a JSONL file (`--trace <file>`)
//!   - [`StderrTraceWriter`] — stderr       (`--trace -`)

use serde::{Deserialize, Serialize};
use std::io::Write;
use std::sync::Mutex;

// ── S3CompatEvent ──────────────────────────────────────────

/// One structured trace event per S3 API call.  Every field is serialised
/// for JSONL output; optional fields use `skip_serializing_if`.
///
/// Field count: additive schema; optional fields use `skip_serializing_if`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3CompatEvent {
    // ── request identity ──────────────────────────────────
    pub timestamp: String, // ISO 8601, wall-clock
    pub operation: String, // "ListObjectsV2", "HeadBucket", "Probe"
    // Empty (and omitted) for `Probe` events, which carry only their
    // outcome and latency.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub endpoint_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub addressing_style: String, // "path" or "virtual"
    #[serde(skip_serializing_if = "String::is_empty")]
    pub bucket: String,
    pub prefix: String,

    // ── request parameters ────────────────────────────────
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delimiter: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_after: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_keys: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub continuation_token: Option<String>,

    // ── outcome ───────────────────────────────────────────
    pub http_status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub s3_error_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub s3_error_message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>, // x-amz-request-id or equivalent
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id_2: Option<String>, // x-amz-id-2 (AWS extended)
    pub retry_attempt: u32, // 0-indexed
    pub latency_ms: u64,
    pub retryable: bool,
    pub fatal: bool,

    // ── pagination metadata (ListObjectsV2) ───────────────
    pub is_truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_continuation_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_count: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contents_count: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub common_prefixes_count: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_continuation_token_present: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_key: Option<String>,

    // ── segment summary metadata ─────────────────────────────
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segment_index: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_before: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segment_pages: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segment_objects: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segment_common_prefixes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_by: Option<String>,
    /// `true` when the page was sent a second time, being slow (a hedged
    /// request; the first answer was used).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hedged: Option<bool>,

    // ── error body ────────────────────────────────────────
    #[serde(skip_serializing_if = "Option::is_none")]
    pub truncated_raw_body: Option<String>, // first 512 bytes of error body
}

impl S3CompatEvent {
    /// Builder entry-point — caller fills remaining fields and calls
    /// [`S3TraceWriter::write_event`].
    pub fn new(operation: &str, endpoint_url: &str, bucket: &str, prefix: &str) -> Self {
        Self {
            timestamp: chrono::Utc::now().to_rfc3339(),
            operation: operation.to_string(),
            // Trace files get shared for diagnosis: never carry credentials.
            endpoint_url: crate::redact::redact_uri_strict(endpoint_url),
            region: None,
            addressing_style: "virtual".to_string(),
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
            delimiter: None,
            start_after: None,
            max_keys: None,
            continuation_token: None,
            http_status: 0,
            s3_error_code: None,
            s3_error_message: None,
            request_id: None,
            request_id_2: None,
            retry_attempt: 0,
            latency_ms: 0,
            retryable: false,
            fatal: false,
            is_truncated: false,
            next_continuation_token: None,
            key_count: None,
            contents_count: None,
            common_prefixes_count: None,
            next_continuation_token_present: None,
            first_key: None,
            last_key: None,
            segment_index: None,
            end_before: None,
            segment_pages: None,
            segment_objects: None,
            segment_common_prefixes: None,
            ended_by: None,
            hedged: None,
            truncated_raw_body: None,
        }
    }
}

// ── S3TraceWriter trait ────────────────────────────────────

/// Trait for writing trace events.  Implementations are `Send + Sync` so
/// they can be shared across concurrent list tasks.
pub trait S3TraceWriter: Send + Sync {
    fn write_event(&self, event: S3CompatEvent);
}

// ── JsonlTraceWriter ───────────────────────────────────────

/// Writes one JSON line per event to a file via a dedicated background writer
/// thread so `--trace` never blocks Tokio worker threads on disk I/O.
/// All queued events are flushed cleanly when the writer is dropped.
pub struct JsonlTraceWriter {
    tx: Mutex<Option<std::sync::mpsc::SyncSender<Vec<u8>>>>,
    handle: Mutex<Option<std::thread::JoinHandle<()>>>,
    dropped: std::sync::atomic::AtomicUsize,
}

impl JsonlTraceWriter {
    pub fn new(path: &str) -> Result<Self, std::io::Error> {
        let file = std::fs::File::create(path)?;
        let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(16_384);
        let handle = std::thread::Builder::new()
            .name("s3tl-trace".to_string())
            .spawn(move || {
                let mut writer = std::io::BufWriter::with_capacity(64 * 1024, file);
                while let Ok(line) = rx.recv() {
                    if let Err(e) = writer.write_all(&line) {
                        log::warn!("trace writer failed: {}", e);
                        return;
                    }
                    // Drain any immediately queued lines before flushing.
                    while let Ok(more) = rx.try_recv() {
                        if let Err(e) = writer.write_all(&more) {
                            log::warn!("trace writer failed: {}", e);
                            return;
                        }
                    }
                    if let Err(e) = writer.flush() {
                        log::warn!("trace writer flush failed: {}", e);
                        return;
                    }
                }
                if let Err(e) = writer.flush() {
                    log::warn!("trace writer final flush failed: {}", e);
                }
            })?;
        Ok(Self {
            tx: Mutex::new(Some(tx)),
            handle: Mutex::new(Some(handle)),
            dropped: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}

impl S3TraceWriter for JsonlTraceWriter {
    fn write_event(&self, event: S3CompatEvent) {
        let Ok(mut buf) = serde_json::to_vec(&event) else {
            return;
        };
        buf.push(b'\n');
        let tx = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        if let Some(tx) = tx
            && tx.try_send(buf).is_err()
        {
            self.dropped
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

impl Drop for JsonlTraceWriter {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.tx.lock() {
            guard.take();
        }
        if let Ok(mut guard) = self.handle.lock()
            && let Some(handle) = guard.take()
        {
            let _ = handle.join();
        }
        let dropped = self.dropped.load(std::sync::atomic::Ordering::Relaxed);
        if dropped > 0 {
            log::warn!(
                "trace writer dropped {} event(s) due to backpressure or I/O error",
                dropped
            );
        }
    }
}

// ── StderrTraceWriter ──────────────────────────────────────

/// Writes events to stderr (one JSON object per line): `--trace -`.
pub struct StderrTraceWriter;

impl S3TraceWriter for StderrTraceWriter {
    fn write_event(&self, event: S3CompatEvent) {
        use std::io::Write;
        if let Ok(json) = serde_json::to_string(&event) {
            let mut stderr = std::io::stderr().lock();
            let _ = writeln!(stderr, "{}", json);
        }
    }
}

// ── Convenience constructor ────────────────────────────────

/// The trace writer for a `--trace` target: a JSONL file, `-` for
/// stderr, or `None` for no tracing. An unwritable path is an output failure
/// the caller reports through the documented exit codes, not a panic.
pub fn trace_writer_for_target(
    target: Option<&str>,
) -> Result<Option<Box<dyn S3TraceWriter>>, String> {
    match target {
        None => Ok(None),
        Some("-") => Ok(Some(Box::new(StderrTraceWriter))),
        Some(path) => {
            let writer = JsonlTraceWriter::new(path)
                .map_err(|e| format!("Failed to create trace file '{}': {}", path, e))?;
            Ok(Some(Box::new(writer)))
        }
    }
}

// ── Tests ──────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_s3_compat_event_json_roundtrip() {
        let mut event = S3CompatEvent::new(
            "ListObjectsV2",
            "https://s3.amazonaws.com",
            "my-bucket",
            "logs/",
        );
        event.region = Some("us-east-1".into());
        event.addressing_style = "virtual".into();
        event.http_status = 200;
        event.retry_attempt = 0;
        event.latency_ms = 42;
        event.is_truncated = false;
        event.key_count = Some(100);
        event.contents_count = Some(100);
        event.common_prefixes_count = Some(0);

        let json = serde_json::to_string(&event).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed["operation"], "ListObjectsV2");
        assert_eq!(parsed["http_status"], 200);
        assert_eq!(parsed["latency_ms"], 42);
        assert_eq!(parsed["key_count"], 100);
        assert!(parsed.get("s3_error_code").is_none());
    }

    #[test]
    fn test_s3_compat_event_error_fields() {
        let mut event = S3CompatEvent::new(
            "HeadBucket",
            "https://s3.bj.bcebos.com",
            "missing-bucket",
            "/",
        );
        event.region = Some("bj".into());
        event.addressing_style = "path".into();
        event.http_status = 404;
        event.s3_error_code = Some("NoSuchBucket".into());
        event.s3_error_message = Some("The specified bucket does not exist".into());
        event.request_id = Some("abc-123".into());
        event.fatal = true;

        let json = serde_json::to_string(&event).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed["s3_error_code"], "NoSuchBucket");
        assert_eq!(parsed["request_id"], "abc-123");
        assert_eq!(parsed["fatal"], true);
    }

    #[test]
    fn test_s3_compat_event_pagination_fields() {
        let mut event =
            S3CompatEvent::new("ListObjectsV2", "https://s3.example.com", "bucket", "pref/");
        event.delimiter = Some("/".into());
        event.start_after = Some("pref/abc".into());
        event.max_keys = Some(1000);
        event.is_truncated = true;
        event.next_continuation_token = Some("token-xyz".into());
        event.next_continuation_token_present = Some(true);

        let json = serde_json::to_string(&event).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed["delimiter"], "/");
        assert_eq!(parsed["max_keys"], 1000);
        assert_eq!(parsed["is_truncated"], true);
        assert_eq!(parsed["next_continuation_token"], "token-xyz");
        assert_eq!(parsed["next_continuation_token_present"], true);
    }

    #[test]
    fn test_jsonl_trace_writer_writes_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trace.jsonl");
        let path_str = path.to_str().unwrap();

        let writer = JsonlTraceWriter::new(path_str).unwrap();
        let event = S3CompatEvent::new("HeadBucket", "http://x", "b", "/");
        writer.write_event(event);
        drop(writer);

        let content = std::fs::read_to_string(path_str).unwrap();
        assert!(content.contains("\"operation\":\"HeadBucket\""));
        assert!(content.ends_with('\n'));
    }

    #[test]
    fn test_jsonl_trace_writer_flushes_concurrent_burst_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("burst.jsonl");
        let path_str = path.to_str().unwrap();

        let writer = std::sync::Arc::new(JsonlTraceWriter::new(path_str).unwrap());
        let mut threads = Vec::new();
        for t in 0..4 {
            let w = std::sync::Arc::clone(&writer);
            threads.push(std::thread::spawn(move || {
                for i in 0..125 {
                    let mut evt =
                        S3CompatEvent::new("ListObjectsV2", "http://x", "b", &format!("t{t}/k{i}"));
                    evt.http_status = 200;
                    w.write_event(evt);
                }
            }));
        }
        for th in threads {
            th.join().unwrap();
        }
        drop(writer);

        let content = std::fs::read_to_string(path_str).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 500);
        for line in lines {
            let parsed: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(parsed["operation"], "ListObjectsV2");
        }
    }

    #[test]
    fn test_trace_writer_for_target() {
        assert!(trace_writer_for_target(None).unwrap().is_none());
        assert!(trace_writer_for_target(Some("-")).unwrap().is_some());
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("t.jsonl");
        let p_str = p.to_str().unwrap();
        let w = trace_writer_for_target(Some(p_str)).unwrap().unwrap();
        w.write_event(S3CompatEvent::new("X", "e", "b", "/"));
        drop(w);
        assert!(
            std::fs::read_to_string(p_str)
                .unwrap()
                .contains("\"operation\":\"X\"")
        );
    }

    #[test]
    fn test_trace_writer_unwritable_path_is_an_error_not_a_panic() {
        // A path whose parent is a regular file can never be created, by any
        // user — unlike a merely absent directory, which some other test or
        // tool may have since created.
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("not-a-directory");
        std::fs::write(&blocker, b"x").unwrap();
        let path = blocker.join("trace.jsonl");
        let err = match trace_writer_for_target(Some(path.to_str().unwrap())) {
            Ok(_) => panic!("an unwritable trace path must surface as an error"),
            Err(e) => e,
        };
        assert!(err.contains("trace file"), "{}", err);
    }

    #[test]
    fn test_s3_compat_event_optional_fields_omitted() {
        let event = S3CompatEvent::new("ListObjectsV2", "http://x", "b", "/");
        let json = serde_json::to_string(&event).unwrap();
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        let obj = v.as_object().unwrap();
        // These optional fields should NOT appear as keys in the output
        assert!(!obj.contains_key("s3_error_code"));
        assert!(!obj.contains_key("request_id"));
        assert!(!obj.contains_key("delimiter"));
        assert!(!obj.contains_key("continuation_token"));
        assert!(!obj.contains_key("truncated_raw_body"));
    }
}
