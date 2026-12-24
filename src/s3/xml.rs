//! True single-pass streaming XML scanner for S3 responses.
//!
//! Consumes `hyper` / HTTP body chunks incrementally without buffering the
//! full response page, without allocating a stripped XML copy, and without
//! `aws-sdk-s3` DOM/event deserialization:
//! - Handles `<ListBucketResult>` (`ListObjectsV2`), `<ListVersionsResult>`
//!   (`ListObjectVersions`), `<Error>`, and `<InitiateMultipartUploadResult>`.
//! - Supports XML declarations, UTF-8 BOM, optional namespace prefixes
//!   (`s3:Contents`), element attributes, XML comments, CDATA sections,
//!   self-closing tags, all XML entities & numeric character references,
//!   nested unknown elements, and strict UTF-8 validation.
//! - Writes `<Contents>`, `<Version>`, and `<DeleteMarker>` rows directly into
//!   columnar [`ObjectPage`] buffers with zero per-row heap allocations.
//! - Fuses `encoding-type=url` decoding cleanly (inline when `<EncodingType>`
//!   precedes rows, or on `finish()` if an endpoint emits it at the end).

use crate::core::{
    LAST_MODIFIED_NULL, ObjectPage, ROW_FLAG_DELETE_MARKER, ROW_FLAG_LATEST,
    checksum_algorithm_bit, parse_etag, parse_etag_inner, storage_class_code,
};
use memchr::{memchr, memchr2, memmem};

/// Parsed `ListObjectsV2` page.
#[derive(Debug, Clone)]
pub struct ListV2Page {
    pub objects: ObjectPage,
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
    pub is_truncated_reported: Option<bool>,
    pub next_continuation_token: Option<String>,
    pub key_count: Option<i32>,
    pub embedded_error: Option<S3ErrorXml>,
}

/// Parsed `ListObjectVersions` page.
#[derive(Debug, Clone)]
pub struct ListVersionsPage {
    pub versions: ObjectPage,
    pub versions_raw_ms: Vec<i64>,
    pub markers: ObjectPage,
    pub markers_raw_ms: Vec<i64>,
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
    pub next_key_marker: Option<String>,
    pub next_version_id_marker: Option<String>,
    pub embedded_error: Option<S3ErrorXml>,
}

/// Parsed S3 `<Error>` XML body.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct S3ErrorXml {
    pub code: Option<String>,
    pub message: Option<String>,
    pub request_id: Option<String>,
    pub host_id: Option<String>,
}

/// Parse an S3 XML error response body (best-effort; empty/non-XML bodies
/// return empty fields so HTTP status classification still succeeds).
pub fn parse_error_xml(body: &[u8]) -> S3ErrorXml {
    let mut sink = ErrorSink::default();
    let mut xml = XmlState::new();
    let _ = xml.feed(body, &mut sink);
    let _ = xml.finish(&mut sink);
    sink.out
}

/// Parse `<InitiateMultipartUploadResult><UploadId>...</UploadId></InitiateMultipartUploadResult>`.
pub fn parse_upload_id_xml(body: &[u8]) -> Result<String, String> {
    let mut sink = UploadIdSink::default();
    let mut xml = XmlState::new();
    xml.feed(body, &mut sink)?;
    xml.finish(&mut sink)?;
    sink.upload_id
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "InitiateMultipartUploadResult missing UploadId".to_string())
}

/// Parsed `<Credentials>` block from an AWS STS `AssumeRole` or
/// `AssumeRoleWithWebIdentity` XML response.
#[derive(Debug, Default, Clone)]
pub struct StsCredentialsXml {
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
    pub expiration: Option<String>,
}

/// Parse `<AssumeRoleResponse>` or `<AssumeRoleWithWebIdentityResponse>` XML.
pub fn parse_sts_credentials_xml(body: &[u8]) -> Result<StsCredentialsXml, String> {
    let mut sink = StsCredentialsSink::default();
    let mut xml = XmlState::new();
    xml.feed(body, &mut sink)?;
    xml.finish(&mut sink)?;
    Ok(sink.out)
}

/// Parse an AWS S3 Express `<CreateSessionResult><Credentials>...</Credentials></CreateSessionResult>` XML body.
pub fn parse_create_session_xml(body: &[u8]) -> Result<StsCredentialsXml, String> {
    let mut sink = CreateSessionSink::default();
    let mut xml = XmlState::new();
    xml.feed(body, &mut sink)?;
    xml.finish(&mut sink)?;
    if !sink.saw_root {
        return Err("CreateSession response missing CreateSessionResult root element".to_string());
    }
    Ok(sink.out)
}

/// Parse an AWS STS `<ErrorResponse><Error><Code>/<Message>` XML body.
pub fn parse_sts_error_xml(body: &[u8]) -> S3ErrorXml {
    let mut sink = StsErrorSink::default();
    let mut xml = XmlState::new();
    let _ = xml.feed(body, &mut sink);
    let _ = xml.finish(&mut sink);
    sink.out
}

/// Parsed outcome of an HTTP 200 `CompleteMultipartUpload` XML body.
/// S3 streams keep-alive whitespace on HTTP 200 and then emits either
/// `<CompleteMultipartUploadResult>` or an embedded `<Error>` (possibly with
/// `xmlns="..."` attributes or namespace prefixes). Truncated/whitespace-only
/// bodies are returned as `Err(...)` rather than silent success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompleteMultipartOutcome {
    Ok,
    Error(S3ErrorXml),
}

/// Maximum non-whitespace (or in-element) XML bytes accepted for a single
/// `CompleteMultipartUpload` HTTP 200 response. Infinite ASCII keepalive
/// whitespace at depth 0 (before or after `<?xml ...?>`) does not count
/// against this budget.
const MAX_COMPLETE_MULTIPART_XML_BYTES: usize = 256 * 1024;

/// Incremental chunk-by-chunk parser for HTTP 200 `CompleteMultipartUpload` XML
/// responses. Tolerates arbitrary keep-alive whitespace both before AND after
/// `<?xml ...?>` in O(1) memory while bounding actual XML payload size and
/// rejecting embedded `<Error>` or truncated/empty bodies.
pub struct CompleteMultipartStreamParser {
    sink: CompleteMultipartSink,
    xml: XmlState,
}

impl Default for CompleteMultipartStreamParser {
    fn default() -> Self {
        Self::new()
    }
}

impl CompleteMultipartStreamParser {
    pub fn new() -> Self {
        Self {
            sink: CompleteMultipartSink::default(),
            xml: XmlState::new(),
        }
    }

    pub fn feed(&mut self, chunk: &[u8]) -> Result<(), String> {
        self.xml.feed(chunk, &mut self.sink)
    }

    pub fn finish(mut self) -> Result<CompleteMultipartOutcome, String> {
        self.xml.finish(&mut self.sink)?;
        match self.sink.kind {
            CompleteMultipartKind::Result => Ok(CompleteMultipartOutcome::Ok),
            CompleteMultipartKind::Error => Ok(CompleteMultipartOutcome::Error(self.sink.error)),
            CompleteMultipartKind::Unknown => {
                Err("CompleteMultipartUpload response missing result element".to_string())
            }
        }
    }
}

// ── Public streaming parsers for ListV2 & ListVersions ─────

/// Incremental chunk-by-chunk parser for `ListObjectsV2` XML responses.
pub struct ListV2StreamParser {
    sink: ListV2Sink,
    xml: XmlState,
}

impl ListV2StreamParser {
    pub fn new(summary_only: bool, max_keys_hint: Option<i32>) -> Self {
        let cap = max_keys_hint
            .map(|m| (m.max(0) as usize).min(1024))
            .unwrap_or(1000);
        Self {
            sink: ListV2Sink::new(summary_only, cap),
            xml: XmlState::new(),
        }
    }

    pub fn feed(&mut self, chunk: &[u8]) -> Result<(), String> {
        self.xml.feed(chunk, &mut self.sink)
    }

    pub fn finish(mut self) -> Result<ListV2Page, String> {
        self.xml.finish(&mut self.sink)?;
        self.sink.into_page()
    }
}

/// Incremental chunk-by-chunk parser for `ListObjectVersions` XML responses.
pub struct ListVersionsStreamParser {
    sink: ListVersionsSink,
    xml: XmlState,
}

impl ListVersionsStreamParser {
    pub fn new(max_keys_hint: Option<i32>) -> Self {
        let cap = max_keys_hint
            .map(|m| (m.max(0) as usize).min(1024))
            .unwrap_or(1000);
        Self {
            sink: ListVersionsSink::new(cap),
            xml: XmlState::new(),
        }
    }

    pub fn feed(&mut self, chunk: &[u8]) -> Result<(), String> {
        self.xml.feed(chunk, &mut self.sink)
    }

    pub fn finish(mut self) -> Result<ListVersionsPage, String> {
        self.xml.finish(&mut self.sink)?;
        self.sink.into_page()
    }
}

// ── Low-level streaming XML tokenizer ──────────────────────

/// Strip optional XML namespace prefix (`s3:Contents` -> `Contents`).
#[inline]
fn local_name(name: &[u8]) -> &[u8] {
    match memchr(b':', name) {
        Some(pos) => &name[pos + 1..],
        None => name,
    }
}

trait XmlSink {
    /// Optional hard cap on total non-depth-0-whitespace XML bytes accepted by
    /// this parser (compile-time `None` on hot `ListV2`/`ListVersions` sinks so
    /// budget checks compile away completely).
    const MAX_XML_BYTES: Option<usize> = None;

    /// Called on `<name ...>` (not self-closing). Return `true` if this
    /// element's text content should be collected for `on_text`.
    fn on_start(&mut self, depth: usize, name: &[u8]) -> Result<bool, String>;

    /// Called on `<name .../>` (self-closing empty element).
    fn on_empty(&mut self, depth: usize, name: &[u8]) -> Result<(), String>;

    /// Optional zero-scan fast path for complete inline leaves `<Name>raw</Name>`.
    /// Returning `Some(res)` consumes the leaf directly (caller guarantees `raw`
    /// contains no `<`); returning `None` falls back to SWAR validation + `on_end`.
    #[inline]
    fn on_inline_leaf_bytes(
        &mut self,
        _depth: usize,
        _name: &[u8],
        _raw: &[u8],
    ) -> Option<Result<(), String>> {
        None
    }

    /// Called on `</name>` with the raw (possibly entity-escaped or CDATA-expanded)
    /// text accumulated if `on_start` returned `true`. `already_unescaped` indicates
    /// CDATA sections were already expanded or SWAR verified zero `&` bytes.
    fn on_end(
        &mut self,
        depth: usize,
        name: &[u8],
        text: &str,
        already_unescaped: bool,
    ) -> Result<(), String>;
}

/// Maximum incomplete tag/token bytes retained in `XmlState::carry`.
/// Comments, CDATA sections, and processing instructions stream in O(1) carry.
const MAX_XML_CARRY_BYTES: usize = 256 * 1024;
/// Maximum collected text bytes for a single active XML leaf element.
/// Generously fits 1,024-byte UTF-8 S3 keys (even 100% URL+XML escaped) and
/// long vendor continuation tokens while preventing unbounded OOM.
const MAX_XML_TEXT_BYTES: usize = 256 * 1024;
/// Maximum XML element nesting depth.
const MAX_XML_DEPTH: usize = 64;

/// Active unclosed XML construct spanning across TCP/HTTP chunk boundaries,
/// allowing O(N) incremental scanning without quadratic rescans of `carry`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PendingConstruct {
    None,
    /// Inside `<!-- ... -->`; `carry` holds only up to 5 trailing boundary bytes.
    Comment,
    /// Inside `<![CDATA[ ... ]]>`; `carry` holds only up to 5 trailing boundary bytes.
    Cdata,
    /// Inside `<? ... ?>`; `carry` holds only up to 4 trailing boundary bytes.
    Pi,
    /// Inside `<tag ... >`, buffered in `carry` starting at `<`.
    /// `scan_pos` is the byte offset already scanned inside `carry`.
    StartTag {
        scan_pos: usize,
        quote: u8,
    },
    /// Inside `</tag ... >`, buffered in `carry` starting at `</`.
    /// `scan_pos` is the byte offset already scanned inside `carry`.
    EndTag {
        scan_pos: usize,
    },
}

struct XmlState {
    carry: Vec<u8>,
    saw_bom: bool,
    depth: usize,
    /// Open element raw-name stack packed into one reusable buffer (zero per-tag allocs).
    tag_buf: Vec<u8>,
    tag_starts: Vec<usize>,
    /// Depth at which we are currently collecting text (`None` if not collecting).
    collect_depth: Option<usize>,
    /// Text buffer for the active leaf element.
    text_buf: Vec<u8>,
    /// Byte prefix of `text_buf` already unescaped (from CDATA or prior raw tail
    /// flushed before CDATA). Bytes in `text_buf[text_unescaped_prefix..]` are raw
    /// non-CDATA XML text, unescaped only on CDATA arrival or element close so
    /// arbitrary-length character references never split across chunks.
    text_unescaped_prefix: usize,
    /// Cross-chunk unclosed construct state for O(N) streaming progress.
    pending: PendingConstruct,
    /// True once we've seen at least one root element.
    saw_root: bool,
    /// Consumed non-depth-0-whitespace XML bytes (used when `S::MAX_XML_BYTES` is `Some`).
    xml_bytes_charged: usize,
}

impl XmlState {
    fn new() -> Self {
        Self {
            carry: Vec::new(),
            saw_bom: false,
            depth: 0,
            tag_buf: Vec::with_capacity(64),
            tag_starts: Vec::with_capacity(8),
            collect_depth: None,
            text_buf: Vec::with_capacity(256),
            text_unescaped_prefix: 0,
            pending: PendingConstruct::None,
            saw_root: false,
            xml_bytes_charged: 0,
        }
    }

    #[inline]
    fn check_xml_budget<S: XmlSink>(&self, pending_bytes: usize) -> Result<(), String> {
        if let Some(limit) = S::MAX_XML_BYTES
            && self.xml_bytes_charged.saturating_add(pending_bytes) > limit
        {
            return Err(format!("XML response exceeded maximum of {limit} bytes"));
        }
        Ok(())
    }

    #[inline]
    fn push_tag(&mut self, raw_name: &[u8]) -> Result<(), String> {
        if self.tag_starts.len() >= MAX_XML_DEPTH {
            return Err(format!(
                "XML nesting depth exceeded maximum of {MAX_XML_DEPTH}"
            ));
        }
        self.tag_starts.push(self.tag_buf.len());
        self.tag_buf.extend_from_slice(raw_name);
        Ok(())
    }

    #[inline]
    fn pop_and_check_tag(&mut self, raw_name: &[u8]) -> Result<(), String> {
        let Some(start) = self.tag_starts.pop() else {
            return Err("unexpected closing XML tag at depth 0".to_string());
        };
        let expected = &self.tag_buf[start..];
        if expected != raw_name {
            let exp_s = String::from_utf8_lossy(expected).into_owned();
            let got_s = String::from_utf8_lossy(raw_name).into_owned();
            self.tag_buf.truncate(start);
            return Err(format!(
                "mismatched closing XML tag </{got_s}> (expected </{exp_s}>)"
            ));
        }
        self.tag_buf.truncate(start);
        Ok(())
    }

    #[inline]
    fn push_text_bytes(&mut self, bytes: &[u8]) -> Result<(), String> {
        if self.text_buf.len().saturating_add(bytes.len()) > MAX_XML_TEXT_BYTES {
            return Err(format!(
                "XML element text exceeded maximum of {MAX_XML_TEXT_BYTES} bytes"
            ));
        }
        self.text_buf.extend_from_slice(bytes);
        Ok(())
    }

    /// Unescape any raw non-CDATA bytes accumulated in
    /// `self.text_buf[self.text_unescaped_prefix..]` in place.
    fn unescape_raw_text_tail(&mut self) -> Result<(), String> {
        if self.text_unescaped_prefix >= self.text_buf.len() {
            return Ok(());
        }
        let raw_tail = self.text_buf.split_off(self.text_unescaped_prefix);
        let tail_s =
            std::str::from_utf8(&raw_tail).map_err(|_| "invalid UTF-8 in XML text".to_string())?;
        append_unescaped_bytes(tail_s, &mut self.text_buf)?;
        self.text_unescaped_prefix = self.text_buf.len();
        Ok(())
    }

    fn finish_end_tag(
        &mut self,
        data: &[u8],
        start: usize,
        gt: usize,
        sink: &mut impl XmlSink,
    ) -> Result<(), String> {
        if self.depth == 0 {
            return Err("unexpected closing XML tag at depth 0".to_string());
        }
        let raw_name = trim_xml_ws(&data[start + 2..gt]);
        if raw_name.is_empty() {
            return Err("empty closing XML tag".to_string());
        }
        self.pop_and_check_tag(raw_name)?;
        let name = local_name(raw_name);
        let was_collecting = self.collect_depth == Some(self.depth);
        if was_collecting {
            let already_unescaped = if self.text_unescaped_prefix == 0 {
                false
            } else {
                self.unescape_raw_text_tail()?;
                true
            };
            let text = std::str::from_utf8(&self.text_buf)
                .map_err(|_| "invalid UTF-8 in XML text".to_string())?;
            sink.on_end(self.depth, name, text, already_unescaped)?;
            self.text_buf.clear();
            self.text_unescaped_prefix = 0;
            self.collect_depth = None;
        } else {
            sink.on_end(self.depth, name, "", false)?;
        }
        self.depth -= 1;
        Ok(())
    }

    fn finish_start_tag_slow(
        &mut self,
        data: &[u8],
        start: usize,
        gt: usize,
        sink: &mut impl XmlSink,
    ) -> Result<(), String> {
        let tag_inner = &data[start + 1..gt];
        validate_xml_bytes(tag_inner)?;
        let (tag_body, self_closing) = match tag_inner.last() {
            Some(&b'/') => (&tag_inner[..tag_inner.len() - 1], true),
            _ => (tag_inner, false),
        };
        let name_end = tag_body
            .iter()
            .position(|b| b.is_ascii_whitespace())
            .unwrap_or(tag_body.len());
        let raw_name = &tag_body[..name_end];
        if raw_name.is_empty() {
            return Err("empty XML start tag".to_string());
        }
        let name = local_name(raw_name);
        if self.depth == 0 && self.saw_root {
            return Err("multiple root XML elements".to_string());
        }
        self.saw_root = true;
        let next_depth = self.depth + 1;
        if self_closing {
            if next_depth > MAX_XML_DEPTH {
                return Err(format!(
                    "XML nesting depth exceeded maximum of {MAX_XML_DEPTH}"
                ));
            }
            return sink.on_empty(next_depth, name);
        }
        let want_collect = self.collect_depth.is_none() && sink.on_start(next_depth, name)?;
        self.push_tag(raw_name)?;
        self.depth = next_depth;
        if want_collect {
            self.collect_depth = Some(next_depth);
            self.text_buf.clear();
            self.text_unescaped_prefix = 0;
        }
        Ok(())
    }

    fn feed<S: XmlSink>(&mut self, chunk: &[u8], sink: &mut S) -> Result<(), String> {
        if chunk.is_empty() {
            return Ok(());
        }
        let mut rest = chunk;
        if !self.carry.is_empty() {
            // Fast fail before copying an oversized chunk onto a pending unclosed tag.
            if matches!(
                self.pending,
                PendingConstruct::StartTag { .. } | PendingConstruct::EndTag { .. }
            ) {
                let carry_cap = match S::MAX_XML_BYTES {
                    Some(limit) => {
                        MAX_XML_CARRY_BYTES.min(limit.saturating_sub(self.xml_bytes_charged))
                    }
                    None => MAX_XML_CARRY_BYTES,
                };
                let avail = carry_cap.saturating_sub(self.carry.len());
                if chunk.len() > avail && memchr(b'>', &chunk[..avail]).is_none() {
                    return Err(format!("XML tag exceeded maximum of {carry_cap} bytes"));
                }
            }
            // Stitch only enough of `chunk` to finish BOM detection or the split
            // construct in `carry` (up to the next `>`), then parse the remainder
            // zero-copy without copying whole socket buffers. Skip stitching while
            // resuming a `PendingConstruct` so we never double-scan `carry`.
            if !self.saw_bom {
                let need = 3usize.saturating_sub(self.carry.len()).min(chunk.len());
                self.carry.extend_from_slice(&chunk[..need]);
                rest = &chunk[need..];
                if self.carry.len() < 3 {
                    return Ok(());
                }
                self.saw_bom = true;
                if self.carry.starts_with(b"\xEF\xBB\xBF") {
                    self.carry.drain(..3);
                }
                if self.carry.is_empty() {
                    // Pure 3-byte BOM resolved; fall through to parse `rest` zero-copy.
                }
            } else if self.pending == PendingConstruct::None && chunk.len() > 256 {
                let stitch = match memchr(b'>', chunk) {
                    Some(gt) if gt < 256 => gt + 1,
                    _ => chunk.len(),
                };
                self.carry.extend_from_slice(&chunk[..stitch]);
                rest = &chunk[stitch..];
            } else {
                self.carry.extend_from_slice(chunk);
                rest = &[];
            }
            if !self.carry.is_empty() {
                let mut buf = std::mem::take(&mut self.carry);
                let consumed = self.parse_available(&buf, false, sink)?;
                if consumed < buf.len() {
                    let rem = buf.len() - consumed;
                    if rem > MAX_XML_CARRY_BYTES {
                        return Err(format!(
                            "XML construct exceeded maximum carry of {MAX_XML_CARRY_BYTES} bytes"
                        ));
                    }
                    self.check_xml_budget::<S>(rem)?;
                    buf.copy_within(consumed.., 0);
                    buf.truncate(rem);
                    self.carry = buf;
                    if !rest.is_empty() {
                        if matches!(
                            self.pending,
                            PendingConstruct::StartTag { .. } | PendingConstruct::EndTag { .. }
                        ) {
                            let carry_cap = match S::MAX_XML_BYTES {
                                Some(limit) => MAX_XML_CARRY_BYTES
                                    .min(limit.saturating_sub(self.xml_bytes_charged)),
                                None => MAX_XML_CARRY_BYTES,
                            };
                            let avail = carry_cap.saturating_sub(self.carry.len());
                            if rest.len() > avail && memchr(b'>', &rest[..avail]).is_none() {
                                return Err(format!(
                                    "XML tag exceeded maximum of {carry_cap} bytes"
                                ));
                            }
                        }
                        self.carry.extend_from_slice(rest);
                        let mut buf2 = std::mem::take(&mut self.carry);
                        let consumed2 = self.parse_available(&buf2, false, sink)?;
                        if consumed2 < buf2.len() {
                            let rem2 = buf2.len() - consumed2;
                            if rem2 > MAX_XML_CARRY_BYTES {
                                return Err(format!(
                                    "XML construct exceeded maximum carry of {MAX_XML_CARRY_BYTES} bytes"
                                ));
                            }
                            self.check_xml_budget::<S>(rem2)?;
                            buf2.copy_within(consumed2.., 0);
                            buf2.truncate(rem2);
                        } else {
                            buf2.clear();
                        }
                        self.carry = buf2;
                    }
                    return Ok(());
                }
                buf.clear();
                self.carry = buf;
            }
            if rest.is_empty() {
                return Ok(());
            }
        }

        let mut slice = rest;
        if !self.saw_bom {
            if slice.len() >= 3 {
                self.saw_bom = true;
                if slice.starts_with(b"\xEF\xBB\xBF") {
                    slice = &slice[3..];
                }
            } else {
                self.carry.extend_from_slice(slice);
                return Ok(());
            }
        }
        let consumed = self.parse_available(slice, false, sink)?;
        if consumed < slice.len() {
            let rem = slice.len() - consumed;
            if rem > MAX_XML_CARRY_BYTES {
                return Err(format!(
                    "XML construct exceeded maximum carry of {MAX_XML_CARRY_BYTES} bytes"
                ));
            }
            self.check_xml_budget::<S>(rem)?;
            self.carry.extend_from_slice(&slice[consumed..]);
        }
        Ok(())
    }

    fn finish<S: XmlSink>(&mut self, sink: &mut S) -> Result<(), String> {
        if !self.saw_bom {
            self.saw_bom = true;
            if self.carry.starts_with(b"\xEF\xBB\xBF") {
                self.carry.drain(..3);
            }
        }
        let buf = std::mem::take(&mut self.carry);
        let consumed = self.parse_available(&buf, true, sink)?;
        if self.pending != PendingConstruct::None {
            return Err("truncated or unclosed XML construct at EOF".to_string());
        }
        let tail = &buf[consumed..];
        if !tail.iter().all(|b| b.is_ascii_whitespace()) {
            return Err("truncated or malformed trailing XML".to_string());
        }
        if self.depth != 0 {
            return Err(format!(
                "unclosed XML elements at EOF (depth={})",
                self.depth
            ));
        }
        if !self.saw_root {
            return Err("empty XML document".to_string());
        }
        Ok(())
    }

    /// Scan as many complete XML constructs from `data` as possible.
    /// Returns the number of bytes consumed, charging all non-depth-0-whitespace
    /// bytes against `S::MAX_XML_BYTES` when bounded.
    fn parse_available<S: XmlSink>(
        &mut self,
        data: &[u8],
        eof: bool,
        sink: &mut S,
    ) -> Result<usize, String> {
        let mut top_level_ws = 0usize;
        let consumed = self.parse_available_inner(data, eof, sink, &mut top_level_ws)?;
        if let Some(limit) = S::MAX_XML_BYTES {
            let charged = consumed.saturating_sub(top_level_ws);
            self.xml_bytes_charged = self.xml_bytes_charged.saturating_add(charged);
            if self.xml_bytes_charged > limit {
                return Err(format!("XML response exceeded maximum of {limit} bytes"));
            }
        }
        Ok(consumed)
    }

    fn parse_available_inner<S: XmlSink>(
        &mut self,
        data: &[u8],
        eof: bool,
        sink: &mut S,
        top_level_ws: &mut usize,
    ) -> Result<usize, String> {
        let mut pos = 0usize;
        let len = data.len();

        // Resume any cross-chunk unclosed construct in O(chunk_len) without rescanning.
        if self.pending != PendingConstruct::None {
            match self.pending {
                PendingConstruct::None => {}
                PendingConstruct::Comment => {
                    let scan_end = match S::MAX_XML_BYTES {
                        Some(limit) => limit
                            .saturating_sub(self.xml_bytes_charged)
                            .saturating_add(1)
                            .min(len),
                        None => len,
                    };
                    if let Some(end_rel) = memmem::find(&data[..scan_end], b"-->") {
                        self.check_xml_budget::<S>(end_rel + 3)?;
                        let comment_body = &data[..end_rel];
                        if memmem::find(comment_body, b"--").is_some() {
                            return Err("illegal '--' inside XML comment".to_string());
                        }
                        validate_xml_bytes(comment_body)?;
                        self.pending = PendingConstruct::None;
                        pos = end_rel + 3;
                    } else if scan_end < len {
                        return self.check_xml_budget::<S>(scan_end).map(|()| 0);
                    } else if eof {
                        return Err("unclosed XML comment".to_string());
                    } else {
                        self.check_xml_budget::<S>(len)?;
                        let safe = safe_delim_flush_end(data, b'-', 2);
                        if safe > 0 {
                            let prefix = &data[..safe];
                            if memmem::find(prefix, b"--").is_some() {
                                return Err("illegal '--' inside XML comment".to_string());
                            }
                            validate_xml_bytes(prefix)?;
                        }
                        return Ok(safe);
                    }
                }
                PendingConstruct::Cdata => {
                    let collecting = self.collect_depth == Some(self.depth);
                    let scan_end = match S::MAX_XML_BYTES {
                        Some(limit) => limit
                            .saturating_sub(self.xml_bytes_charged)
                            .saturating_add(1)
                            .min(len),
                        None => len,
                    };
                    if let Some(end_rel) = memmem::find(&data[..scan_end], b"]]>") {
                        self.check_xml_budget::<S>(end_rel + 3)?;
                        let cdata = &data[..end_rel];
                        validate_xml_bytes(cdata)?;
                        if collecting {
                            self.push_text_bytes(cdata)?;
                            self.text_unescaped_prefix = self.text_buf.len();
                        }
                        self.pending = PendingConstruct::None;
                        pos = end_rel + 3;
                    } else if scan_end < len {
                        return self.check_xml_budget::<S>(scan_end).map(|()| 0);
                    } else if eof {
                        return Err("unclosed XML CDATA section".to_string());
                    } else {
                        self.check_xml_budget::<S>(len)?;
                        let safe = safe_delim_flush_end(data, b']', 2);
                        if safe > 0 {
                            let prefix = &data[..safe];
                            validate_xml_bytes(prefix)?;
                            if collecting {
                                self.push_text_bytes(prefix)?;
                                self.text_unescaped_prefix = self.text_buf.len();
                            }
                        }
                        return Ok(safe);
                    }
                }
                PendingConstruct::Pi => {
                    let scan_end = match S::MAX_XML_BYTES {
                        Some(limit) => limit
                            .saturating_sub(self.xml_bytes_charged)
                            .saturating_add(1)
                            .min(len),
                        None => len,
                    };
                    if let Some(end_rel) = memmem::find(&data[..scan_end], b"?>") {
                        self.check_xml_budget::<S>(end_rel + 2)?;
                        validate_xml_bytes(&data[..end_rel])?;
                        self.pending = PendingConstruct::None;
                        pos = end_rel + 2;
                    } else if scan_end < len {
                        return self.check_xml_budget::<S>(scan_end).map(|()| 0);
                    } else if eof {
                        return Err("unclosed XML processing instruction".to_string());
                    } else {
                        self.check_xml_budget::<S>(len)?;
                        let safe = safe_delim_flush_end(data, b'?', 1);
                        if safe > 0 {
                            validate_xml_bytes(&data[..safe])?;
                        }
                        return Ok(safe);
                    }
                }
                PendingConstruct::StartTag { scan_pos, quote } => {
                    let scan_limit = MAX_XML_CARRY_BYTES.min(len);
                    match find_tag_end_from(&data[..scan_limit], scan_pos.min(scan_limit), quote) {
                        Ok(gt) => {
                            self.check_xml_budget::<S>(gt + 1)?;
                            self.pending = PendingConstruct::None;
                            self.finish_start_tag_slow(data, 0, gt, sink)?;
                            pos = gt + 1;
                        }
                        Err(new_quote) => {
                            if len > MAX_XML_CARRY_BYTES {
                                return Err(format!(
                                    "XML tag exceeded maximum of {MAX_XML_CARRY_BYTES} bytes"
                                ));
                            }
                            self.check_xml_budget::<S>(len)?;
                            if eof {
                                return Err("unclosed XML start tag".to_string());
                            }
                            self.pending = PendingConstruct::StartTag {
                                scan_pos: len,
                                quote: new_quote,
                            };
                            return Ok(0);
                        }
                    }
                }
                PendingConstruct::EndTag { scan_pos } => {
                    let scan_limit = MAX_XML_CARRY_BYTES.min(len);
                    let start_from = scan_pos.min(scan_limit);
                    if let Some(rel) = memchr(b'>', &data[start_from..scan_limit]) {
                        let gt = start_from + rel;
                        self.check_xml_budget::<S>(gt + 1)?;
                        self.pending = PendingConstruct::None;
                        self.finish_end_tag(data, 0, gt, sink)?;
                        pos = gt + 1;
                    } else if len > MAX_XML_CARRY_BYTES {
                        return Err(format!(
                            "XML closing tag exceeded maximum of {MAX_XML_CARRY_BYTES} bytes"
                        ));
                    } else {
                        self.check_xml_budget::<S>(len)?;
                        if eof {
                            return Err("unclosed XML closing tag".to_string());
                        }
                        self.pending = PendingConstruct::EndTag { scan_pos: len };
                        return Ok(0);
                    }
                }
            }
        }

        while pos < len {
            self.check_xml_budget::<S>(pos.saturating_sub(*top_level_ws))?;
            let collecting = self.collect_depth == Some(self.depth);

            if data[pos] != b'<' {
                let next_lt = memchr(b'<', &data[pos..]).map(|o| pos + o);
                let end = match next_lt {
                    Some(i) => i,
                    None => {
                        if eof {
                            len
                        } else {
                            let safe_end = safe_text_flush_end(&data[pos..]);
                            if safe_end == 0 {
                                break;
                            }
                            pos + safe_end
                        }
                    }
                };
                let slice = &data[pos..end];
                if collecting {
                    self.check_xml_budget::<S>(end.saturating_sub(*top_level_ws))?;
                    // Validate `]]>` on every non-CDATA text chunk so CDATA
                    // elsewhere in the element cannot mask illegal `]]>`.
                    let _ = validate_xml_text_no_cdata_str(slice)?;
                    self.push_text_bytes(slice)?;
                } else if self.depth == 0 {
                    if slice
                        .iter()
                        .any(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
                    {
                        return Err(
                            "unexpected non-whitespace text outside XML root element".to_string()
                        );
                    }
                    if S::MAX_XML_BYTES.is_some() {
                        *top_level_ws = top_level_ws.saturating_add(slice.len());
                    }
                } else {
                    self.check_xml_budget::<S>(end.saturating_sub(*top_level_ws))?;
                    validate_xml_bytes_no_cdata(slice)?;
                }
                pos = end;
                continue;
            }

            // data[pos] == b'<'
            if pos + 1 >= len {
                break;
            }
            match data[pos + 1] {
                b'/' => {
                    let scan_limit = pos.saturating_add(MAX_XML_CARRY_BYTES).min(len);
                    let Some(gt_rel) = memchr(b'>', &data[pos + 2..scan_limit]) else {
                        if len - pos > MAX_XML_CARRY_BYTES {
                            return Err(format!(
                                "XML closing tag exceeded maximum of {MAX_XML_CARRY_BYTES} bytes"
                            ));
                        }
                        if eof {
                            return Err("unclosed XML closing tag".to_string());
                        }
                        self.pending = PendingConstruct::EndTag {
                            scan_pos: len - pos,
                        };
                        break;
                    };
                    let gt = pos + 2 + gt_rel;
                    self.check_xml_budget::<S>((gt + 1).saturating_sub(*top_level_ws))?;
                    self.finish_end_tag(data, pos, gt, sink)?;
                    pos = gt + 1;
                }
                b'!' => {
                    if data[pos..].starts_with(b"<!--") {
                        let body = &data[pos + 4..];
                        let scan_end = match S::MAX_XML_BYTES {
                            Some(limit) => {
                                let already = self
                                    .xml_bytes_charged
                                    .saturating_add((pos + 4).saturating_sub(*top_level_ws));
                                limit
                                    .saturating_sub(already)
                                    .saturating_add(1)
                                    .min(body.len())
                            }
                            None => body.len(),
                        };
                        let Some(end_rel) = memmem::find(&body[..scan_end], b"-->") else {
                            if scan_end < body.len() {
                                return self
                                    .check_xml_budget::<S>(
                                        (pos + 4 + scan_end).saturating_sub(*top_level_ws),
                                    )
                                    .map(|()| 0);
                            }
                            if eof {
                                return Err("unclosed XML comment".to_string());
                            }
                            self.check_xml_budget::<S>(len.saturating_sub(*top_level_ws))?;
                            let safe = safe_delim_flush_end(body, b'-', 2);
                            if safe > 0 {
                                let prefix = &body[..safe];
                                if memmem::find(prefix, b"--").is_some() {
                                    return Err("illegal '--' inside XML comment".to_string());
                                }
                                validate_xml_bytes(prefix)?;
                            }
                            self.pending = PendingConstruct::Comment;
                            pos = pos + 4 + safe;
                            break;
                        };
                        let next_pos = pos + 4 + end_rel + 3;
                        self.check_xml_budget::<S>(next_pos.saturating_sub(*top_level_ws))?;
                        let comment_body = &body[..end_rel];
                        if memmem::find(comment_body, b"--").is_some() {
                            return Err("illegal '--' inside XML comment".to_string());
                        }
                        validate_xml_bytes(comment_body)?;
                        pos = next_pos;
                    } else if data[pos..].starts_with(b"<![CDATA[") {
                        let body = &data[pos + 9..];
                        let scan_end = match S::MAX_XML_BYTES {
                            Some(limit) => {
                                let already = self
                                    .xml_bytes_charged
                                    .saturating_add((pos + 9).saturating_sub(*top_level_ws));
                                limit
                                    .saturating_sub(already)
                                    .saturating_add(1)
                                    .min(body.len())
                            }
                            None => body.len(),
                        };
                        let Some(end_rel) = memmem::find(&body[..scan_end], b"]]>") else {
                            if scan_end < body.len() {
                                return self
                                    .check_xml_budget::<S>(
                                        (pos + 9 + scan_end).saturating_sub(*top_level_ws),
                                    )
                                    .map(|()| 0);
                            }
                            if eof {
                                return Err("unclosed XML CDATA section".to_string());
                            }
                            self.check_xml_budget::<S>(len.saturating_sub(*top_level_ws))?;
                            if collecting {
                                self.unescape_raw_text_tail()?;
                            }
                            let safe = safe_delim_flush_end(body, b']', 2);
                            if safe > 0 {
                                let prefix = &body[..safe];
                                validate_xml_bytes(prefix)?;
                                if collecting {
                                    self.push_text_bytes(prefix)?;
                                    self.text_unescaped_prefix = self.text_buf.len();
                                }
                            }
                            self.pending = PendingConstruct::Cdata;
                            pos = pos + 9 + safe;
                            break;
                        };
                        let next_pos = pos + 9 + end_rel + 3;
                        self.check_xml_budget::<S>(next_pos.saturating_sub(*top_level_ws))?;
                        let cdata = &body[..end_rel];
                        validate_xml_bytes(cdata)?;
                        if collecting {
                            self.unescape_raw_text_tail()?;
                            self.push_text_bytes(cdata)?;
                            self.text_unescaped_prefix = self.text_buf.len();
                        }
                        pos = next_pos;
                    } else if pos + 9 > len && !eof {
                        break;
                    } else {
                        return Err("unsupported XML declaration or DOCTYPE".to_string());
                    }
                }
                b'?' => {
                    let body = &data[pos + 2..];
                    let scan_end = match S::MAX_XML_BYTES {
                        Some(limit) => {
                            let already = self
                                .xml_bytes_charged
                                .saturating_add((pos + 2).saturating_sub(*top_level_ws));
                            limit
                                .saturating_sub(already)
                                .saturating_add(1)
                                .min(body.len())
                        }
                        None => body.len(),
                    };
                    let Some(end_rel) = memmem::find(&body[..scan_end], b"?>") else {
                        if scan_end < body.len() {
                            return self
                                .check_xml_budget::<S>(
                                    (pos + 2 + scan_end).saturating_sub(*top_level_ws),
                                )
                                .map(|()| 0);
                        }
                        if eof {
                            return Err("unclosed XML processing instruction".to_string());
                        }
                        self.check_xml_budget::<S>(len.saturating_sub(*top_level_ws))?;
                        let safe = safe_delim_flush_end(body, b'?', 1);
                        if safe > 0 {
                            validate_xml_bytes(&body[..safe])?;
                        }
                        self.pending = PendingConstruct::Pi;
                        pos = pos + 2 + safe;
                        break;
                    };
                    let next_pos = pos + 2 + end_rel + 2;
                    self.check_xml_budget::<S>(next_pos.saturating_sub(*top_level_ws))?;
                    validate_xml_bytes(&body[..end_rel])?;
                    pos = next_pos;
                }
                _ => {
                    // Single-pass fast path for plain ASCII `<TagName>` (99.9% of S3 tags).
                    let mut fast_gt = None;
                    let mut i = pos + 1;
                    while i < len {
                        let c = data[i];
                        if c == b'>' {
                            fast_gt = Some(i);
                            break;
                        }
                        if !(c.is_ascii_alphanumeric() || c == b'_' || c == b'-') {
                            break;
                        }
                        i += 1;
                    }

                    let (gt, raw_name, name, self_closing) = if let Some(gt) = fast_gt {
                        let raw_name = &data[pos + 1..gt];
                        if raw_name.is_empty() {
                            return Err("empty XML start tag".to_string());
                        }
                        (gt, raw_name, raw_name, false)
                    } else {
                        let scan_limit = pos.saturating_add(MAX_XML_CARRY_BYTES).min(len);
                        let resume_at = i.min(scan_limit);
                        let gt = match find_tag_end_from(&data[..scan_limit], resume_at, 0) {
                            Ok(gt) => gt,
                            Err(quote) => {
                                if len - pos > MAX_XML_CARRY_BYTES {
                                    return Err(format!(
                                        "XML tag exceeded maximum of {MAX_XML_CARRY_BYTES} bytes"
                                    ));
                                }
                                if eof {
                                    return Err("unclosed XML start tag".to_string());
                                }
                                self.pending = PendingConstruct::StartTag {
                                    scan_pos: len - pos,
                                    quote,
                                };
                                break;
                            }
                        };
                        let tag_inner = &data[pos + 1..gt];
                        validate_xml_bytes(tag_inner)?;
                        let (tag_body, self_closing) = match tag_inner.last() {
                            Some(&b'/') => (&tag_inner[..tag_inner.len() - 1], true),
                            _ => (tag_inner, false),
                        };
                        let name_end = tag_body
                            .iter()
                            .position(|b| b.is_ascii_whitespace())
                            .unwrap_or(tag_body.len());
                        let raw_name = &tag_body[..name_end];
                        if raw_name.is_empty() {
                            return Err("empty XML start tag".to_string());
                        }
                        (gt, raw_name, local_name(raw_name), self_closing)
                    };

                    if self.depth == 0 && self.saw_root {
                        return Err("multiple root XML elements".to_string());
                    }
                    self.saw_root = true;
                    let next_depth = self.depth + 1;
                    if next_depth > MAX_XML_DEPTH {
                        return Err(format!(
                            "XML nesting depth exceeded maximum of {MAX_XML_DEPTH}"
                        ));
                    }
                    if self_closing {
                        self.check_xml_budget::<S>((gt + 1).saturating_sub(*top_level_ws))?;
                        sink.on_empty(next_depth, name)?;
                        pos = gt + 1;
                        continue;
                    }

                    let want_collect =
                        self.collect_depth.is_none() && sink.on_start(next_depth, name)?;
                    let body_start = gt + 1;

                    // Zero-copy inline leaf fast path: `<Name>text</Name>` entirely inside `data`.
                    if want_collect {
                        if let Some(lt_rel) = memchr(b'<', &data[body_start..]) {
                            let lt = body_start + lt_rel;
                            let close_start = lt + 2;
                            if close_start < len && data[lt + 1] == b'/' {
                                let expect_gt = close_start + raw_name.len();
                                if expect_gt < len
                                    && data[expect_gt] == b'>'
                                    && &data[close_start..expect_gt] == raw_name
                                {
                                    self.check_xml_budget::<S>(
                                        (expect_gt + 1).saturating_sub(*top_level_ws),
                                    )?;
                                    let raw_leaf = &data[body_start..lt];
                                    if let Some(res) =
                                        sink.on_inline_leaf_bytes(next_depth, name, raw_leaf)
                                    {
                                        res?;
                                        pos = expect_gt + 1;
                                        continue;
                                    }
                                    let (text, has_amp) = scan_leaf_text_no_cdata(raw_leaf)?;
                                    sink.on_end(next_depth, name, text, !has_amp)?;
                                    pos = expect_gt + 1;
                                    continue;
                                }
                            }
                        }
                        self.check_xml_budget::<S>(body_start.saturating_sub(*top_level_ws))?;
                        self.push_tag(raw_name)?;
                        self.depth = next_depth;
                        self.collect_depth = Some(next_depth);
                        self.text_buf.clear();
                        self.text_unescaped_prefix = 0;
                        pos = body_start;
                        continue;
                    }

                    // Fast skip for uncollected leaf tags (e.g. `<LastModified>`/`<ETag>` in
                    // `summary_only` mode or `<ChecksumType>`).
                    if self.collect_depth.is_none()
                        && next_depth >= 3
                        && let Some(lt_rel) = memchr(b'<', &data[body_start..])
                    {
                        let lt = body_start + lt_rel;
                        let close_start = lt + 2;
                        if close_start < len && data[lt + 1] == b'/' {
                            let expect_gt = close_start + raw_name.len();
                            if expect_gt < len
                                && data[expect_gt] == b'>'
                                && &data[close_start..expect_gt] == raw_name
                            {
                                self.check_xml_budget::<S>(
                                    (expect_gt + 1).saturating_sub(*top_level_ws),
                                )?;
                                validate_xml_bytes_no_cdata(&data[body_start..lt])?;
                                pos = expect_gt + 1;
                                continue;
                            }
                        }
                    }

                    self.check_xml_budget::<S>(body_start.saturating_sub(*top_level_ws))?;
                    self.push_tag(raw_name)?;
                    self.depth = next_depth;
                    pos = body_start;
                }
            }
        }
        Ok(pos)
    }
}

/// Find the closing `>` of a start tag starting from `start` with active attribute
/// quote state `quote`, returning `Ok(gt)` if found or `Err(new_quote)` if unclosed.
#[inline]
fn find_tag_end_from(data: &[u8], start: usize, mut quote: u8) -> Result<usize, u8> {
    let mut i = start;
    let len = data.len();
    while i < len {
        let b = data[i];
        if quote != 0 {
            if b == quote {
                quote = 0;
            }
        } else if b == b'>' {
            return Ok(i);
        } else if b == b'"' || b == b'\'' {
            quote = b;
        }
        i += 1;
    }
    Err(quote)
}

#[inline]
fn trim_xml_ws(mut b: &[u8]) -> &[u8] {
    while let Some(&first) = b.first() {
        if matches!(first, b' ' | b'\t' | b'\r' | b'\n') {
            b = &b[1..];
        } else {
            break;
        }
    }
    while let Some(&last) = b.last() {
        if matches!(last, b' ' | b'\t' | b'\r' | b'\n') {
            b = &b[..b.len() - 1];
        } else {
            break;
        }
    }
    b
}

/// Safe prefix length of `slice` that does not split a trailing UTF-8 codepoint
/// or up to `max_trail` bytes of `delim_byte` (for `-->`, `]]>`, or `?>`).
fn safe_delim_flush_end(slice: &[u8], delim_byte: u8, max_trail: usize) -> usize {
    let mut end = slice.len();
    // 1. Back up past any incomplete UTF-8 sequence at the tail (max 3 bytes).
    let back = end.min(4);
    for k in 1..=back {
        let b = slice[end - k];
        if b & 0xC0 != 0x80 {
            let expected = if b < 0x80 {
                1
            } else if b & 0xE0 == 0xC0 {
                2
            } else if b & 0xF0 == 0xE0 {
                3
            } else {
                4
            };
            if k < expected {
                end -= k;
            }
            break;
        }
    }
    // 2. Back up past up to `max_trail` trailing delimiter-prefix bytes.
    let mut trail = 0usize;
    while end > 0 && trail < max_trail && slice[end - 1] == delim_byte {
        end -= 1;
        trail += 1;
    }
    end
}

/// Safe prefix length of `slice` that doesn't split a UTF-8 codepoint or a
/// `]]>` sequence across chunk boundaries. Entity references are buffered raw
/// and unescaped only on CDATA arrival or element close, so arbitrary-length
/// numeric character references never split prematurely.
#[inline]
fn safe_text_flush_end(slice: &[u8]) -> usize {
    safe_delim_flush_end(slice, b']', 2)
}

#[inline]
fn contains_cdata_end(mut bytes: &[u8]) -> bool {
    while let Some(i) = memchr(b']', bytes) {
        if bytes.get(i + 1) == Some(&b']') && bytes.get(i + 2) == Some(&b'>') {
            return true;
        }
        bytes = &bytes[i + 1..];
    }
    false
}

/// Fast SWAR check: returns `true` iff every byte is in `0x20..=0x7F` (clean printable ASCII,
/// guaranteed valid UTF-8 and free of illegal control chars).
#[inline]
fn is_clean_ascii_32_127(bytes: &[u8]) -> bool {
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for &ch in chunks {
        let w = u64::from_ne_bytes(ch);
        if (w | w.wrapping_sub(0x2020_2020_2020_2020)) & 0x8080_8080_8080_8080 != 0 {
            return false;
        }
    }
    remainder.iter().all(|&b| (0x20..0x80).contains(&b))
}

/// Reject illegal XML 1.0 control bytes (< 0x20 except tab/LF/CR) and U+FFFE/FFFF.
#[inline]
fn validate_xml_bytes(bytes: &[u8]) -> Result<(), String> {
    if is_clean_ascii_32_127(bytes) {
        return Ok(());
    }
    validate_xml_bytes_slow(bytes)
}

#[inline]
fn validate_xml_bytes_no_cdata(bytes: &[u8]) -> Result<(), String> {
    const LOW_ONES: u64 = 0x0101_0101_0101_0101;
    const HIGH_BITS: u64 = 0x8080_8080_8080_8080;
    let mut non_clean = 0u64;
    let mut rbracket = 0u64;
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for &ch in chunks {
        let w = u64::from_ne_bytes(ch);
        non_clean |= (w | w.wrapping_sub(0x2020_2020_2020_2020)) & HIGH_BITS;
        let xr = w ^ 0x5d5d_5d5d_5d5d_5d5d;
        rbracket |= xr.wrapping_sub(LOW_ONES) & !xr & HIGH_BITS;
    }
    let mut rem_non_clean = false;
    let mut rem_rbracket = false;
    for &b in remainder {
        rem_non_clean |= !(0x20..0x80).contains(&b);
        rem_rbracket |= b == b']';
    }
    if non_clean == 0 && !rem_non_clean {
        if (rbracket != 0 || rem_rbracket) && contains_cdata_end(bytes) {
            return Err("unexpected ']]>' outside CDATA".to_string());
        }
        return Ok(());
    }
    validate_xml_bytes_slow(bytes)?;
    if contains_cdata_end(bytes) {
        return Err("unexpected ']]>' outside CDATA".to_string());
    }
    Ok(())
}

#[inline]
fn validate_xml_text_str(bytes: &[u8]) -> Result<&str, String> {
    if is_clean_ascii_32_127(bytes) {
        // SAFETY: `is_clean_ascii_32_127` verified every byte is in `0x20..=0x7F` (valid UTF-8).
        return Ok(unsafe { std::str::from_utf8_unchecked(bytes) });
    }
    validate_xml_bytes_slow(bytes)?;
    std::str::from_utf8(bytes).map_err(|_| "invalid UTF-8 in XML body".to_string())
}

#[inline]
fn validate_xml_text_no_cdata_str(bytes: &[u8]) -> Result<&str, String> {
    let s = validate_xml_text_str(bytes)?;
    if contains_cdata_end(bytes) {
        return Err("unexpected ']]>' in XML text".to_string());
    }
    Ok(s)
}

/// Fused single-pass SWAR leaf scanner: simultaneously verifies clean printable
/// ASCII (`0x20..=0x7F`), detects any `]` (only then checking `]]>`), and
/// detects any `&` so clean leaves skip both `contains_cdata_end` and
/// `memchr(b'&')` entity scans.
#[inline]
fn scan_leaf_text_no_cdata(bytes: &[u8]) -> Result<(&str, bool), String> {
    const LOW_ONES: u64 = 0x0101_0101_0101_0101;
    const HIGH_BITS: u64 = 0x8080_8080_8080_8080;
    let mut non_clean = 0u64;
    let mut rbracket = 0u64;
    let mut amp = 0u64;
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for &ch in chunks {
        let w = u64::from_ne_bytes(ch);
        non_clean |= (w | w.wrapping_sub(0x2020_2020_2020_2020)) & HIGH_BITS;
        let xr = w ^ 0x5d5d_5d5d_5d5d_5d5d;
        rbracket |= xr.wrapping_sub(LOW_ONES) & !xr & HIGH_BITS;
        let xa = w ^ 0x2626_2626_2626_2626;
        amp |= xa.wrapping_sub(LOW_ONES) & !xa & HIGH_BITS;
    }
    let mut rem_non_clean = false;
    let mut rem_rbracket = false;
    let mut rem_amp = false;
    for &b in remainder {
        rem_non_clean |= !(0x20..0x80).contains(&b);
        rem_rbracket |= b == b']';
        rem_amp |= b == b'&';
    }
    if non_clean == 0 && !rem_non_clean {
        if (rbracket != 0 || rem_rbracket) && contains_cdata_end(bytes) {
            return Err("unexpected ']]>' in XML text".to_string());
        }
        // SAFETY: every byte was verified in `0x20..=0x7F` (valid UTF-8).
        let s = unsafe { std::str::from_utf8_unchecked(bytes) };
        return Ok((s, amp != 0 || rem_amp));
    }
    let s = validate_xml_text_no_cdata_str(bytes)?;
    Ok((s, memchr(b'&', bytes).is_some()))
}

/// Fused single-pass SWAR scanner for `<Key>` leaves: checks clean printable
/// ASCII (`0x20..=0x7F`), `]`, `&`, `%`, and `+` in one 8-byte-at-a-time loop
/// so clean keys skip both `memchr(b'&')` and `memchr2(b'%', b'+')`.
/// Returns `(text, has_amp, has_url_escape)`.
#[inline]
fn scan_leaf_key_no_cdata(bytes: &[u8]) -> Result<(&str, bool, bool), String> {
    const LOW_ONES: u64 = 0x0101_0101_0101_0101;
    const HIGH_BITS: u64 = 0x8080_8080_8080_8080;
    let mut non_clean = 0u64;
    let mut rbracket = 0u64;
    let mut amp = 0u64;
    let mut url = 0u64;
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for &ch in chunks {
        let w = u64::from_ne_bytes(ch);
        non_clean |= (w | w.wrapping_sub(0x2020_2020_2020_2020)) & HIGH_BITS;
        let xr = w ^ 0x5d5d_5d5d_5d5d_5d5d;
        rbracket |= xr.wrapping_sub(LOW_ONES) & !xr & HIGH_BITS;
        let xa = w ^ 0x2626_2626_2626_2626;
        amp |= xa.wrapping_sub(LOW_ONES) & !xa & HIGH_BITS;
        let xp = w ^ 0x2525_2525_2525_2525; // '%'
        let xpl = w ^ 0x2b2b_2b2b_2b2b_2b2b; // '+'
        url |= (xp.wrapping_sub(LOW_ONES) & !xp & HIGH_BITS)
            | (xpl.wrapping_sub(LOW_ONES) & !xpl & HIGH_BITS);
    }
    let mut rem_non_clean = false;
    let mut rem_rbracket = false;
    let mut rem_amp = false;
    let mut rem_url = false;
    for &b in remainder {
        rem_non_clean |= !(0x20..0x80).contains(&b);
        rem_rbracket |= b == b']';
        rem_amp |= b == b'&';
        rem_url |= b == b'%' || b == b'+';
    }
    if non_clean == 0 && !rem_non_clean {
        if (rbracket != 0 || rem_rbracket) && contains_cdata_end(bytes) {
            return Err("unexpected ']]>' in XML text".to_string());
        }
        // SAFETY: every byte was verified in `0x20..=0x7F` (valid UTF-8).
        let s = unsafe { std::str::from_utf8_unchecked(bytes) };
        return Ok((s, amp != 0 || rem_amp, url != 0 || rem_url));
    }
    let s = validate_xml_text_no_cdata_str(bytes)?;
    Ok((
        s,
        memchr(b'&', bytes).is_some(),
        memchr2(b'%', b'+', bytes).is_some(),
    ))
}

#[inline]
fn parse_u64_ascii_fast(raw: &[u8]) -> Option<u64> {
    if raw.is_empty() || raw.len() > 18 {
        return None;
    }
    let mut n = 0u64;
    for &c in raw {
        let d = c.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        n = n * 10 + u64::from(d);
    }
    Some(n)
}

#[inline]
fn parse_storage_class_ascii_fast(raw: &[u8]) -> Option<u8> {
    // All matched constants are pure ASCII uppercase/underscore (valid XML text, no `&`/`]]>`).
    if raw == b"STANDARD" {
        return Some(storage_class_code("STANDARD"));
    }
    match raw {
        b"STANDARD_IA" => Some(storage_class_code("STANDARD_IA")),
        b"ONEZONE_IA" => Some(storage_class_code("ONEZONE_IA")),
        b"INTELLIGENT_TIERING" => Some(storage_class_code("INTELLIGENT_TIERING")),
        b"GLACIER" => Some(storage_class_code("GLACIER")),
        b"DEEP_ARCHIVE" => Some(storage_class_code("DEEP_ARCHIVE")),
        b"GLACIER_IR" => Some(storage_class_code("GLACIER_IR")),
        b"REDUCED_REDUNDANCY" => Some(storage_class_code("REDUCED_REDUNDANCY")),
        b"OUTPOSTS" => Some(storage_class_code("OUTPOSTS")),
        b"SNOW" => Some(storage_class_code("SNOW")),
        b"EXPRESS_ONEZONE" => Some(storage_class_code("EXPRESS_ONEZONE")),
        b"FSX_OPENZFS" => Some(storage_class_code("FSX_OPENZFS")),
        _ => None,
    }
}

#[cold]
fn validate_xml_bytes_slow(bytes: &[u8]) -> Result<(), String> {
    let mut high = false;
    for &b in bytes {
        if b < 0x20 && !matches!(b, b'\t' | b'\n' | b'\r') {
            return Err(format!("illegal XML control character 0x{b:02x}"));
        }
        high |= b >= 0x80;
    }
    if high {
        if std::str::from_utf8(bytes).is_err() {
            return Err("invalid UTF-8 in XML body".to_string());
        }
        if memmem::find_iter(bytes, b"\xEF\xBF")
            .any(|i| matches!(bytes.get(i + 2), Some(0xBE | 0xBF)))
        {
            return Err("illegal XML non-character U+FFFE/U+FFFF".to_string());
        }
    }
    Ok(())
}

// ── Entity & URL decoding ──────────────────────────────────

fn append_unescaped_bytes(s: &str, out: &mut Vec<u8>) -> Result<(), String> {
    let bytes = s.as_bytes();
    let Some(mut amp) = memchr(b'&', bytes) else {
        out.extend_from_slice(bytes);
        return Ok(());
    };
    out.extend_from_slice(&bytes[..amp]);
    loop {
        let rest = &s[amp + 1..];
        let semi = memchr(b';', rest.as_bytes())
            .ok_or_else(|| "unterminated XML entity reference".to_string())?;
        let entity = &rest[..semi];
        match entity {
            "amp" => out.push(b'&'),
            "lt" => out.push(b'<'),
            "gt" => out.push(b'>'),
            "quot" => out.push(b'"'),
            "apos" => out.push(b'\''),
            _ => {
                let code = if let Some(hex) = entity.strip_prefix("#x") {
                    if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                        return Err(format!("invalid hex XML char ref '&{entity};'"));
                    }
                    u32::from_str_radix(hex, 16)
                        .map_err(|_| format!("invalid hex XML char ref '&{entity};'"))?
                } else if let Some(dec) = entity.strip_prefix('#') {
                    if dec.is_empty() || !dec.bytes().all(|b| b.is_ascii_digit()) {
                        return Err(format!("invalid decimal XML char ref '&{entity};'"));
                    }
                    dec.parse::<u32>()
                        .map_err(|_| format!("invalid decimal XML char ref '&{entity};'"))?
                } else {
                    return Err(format!("unknown XML entity '&{entity};'"));
                };
                if !is_xml_char(code) {
                    return Err(format!("illegal XML character U+{code:04X}"));
                }
                let ch =
                    char::from_u32(code).ok_or_else(|| "invalid Unicode scalar".to_string())?;
                let mut tmp = [0u8; 4];
                out.extend_from_slice(ch.encode_utf8(&mut tmp).as_bytes());
            }
        }
        let after = &rest[semi + 1..];
        match memchr(b'&', after.as_bytes()) {
            Some(next) => {
                out.extend_from_slice(&after.as_bytes()[..next]);
                amp = amp + 1 + semi + 1 + next;
            }
            None => {
                out.extend_from_slice(after.as_bytes());
                return Ok(());
            }
        }
    }
}

#[inline]
fn is_xml_char(code: u32) -> bool {
    matches!(code, 0x01..=0xD7FF | 0xE000..=0xFFFD | 0x10000..=0x10FFFF)
}

#[inline]
fn unescape_into_scratch<'a>(
    raw: &'a str,
    already_unescaped: bool,
    scratch: &'a mut String,
) -> Result<&'a str, String> {
    if already_unescaped || memchr(b'&', raw.as_bytes()).is_none() {
        return Ok(raw);
    }
    scratch.clear();
    let mut buf = std::mem::take(scratch).into_bytes();
    buf.clear();
    let res = append_unescaped_bytes(raw, &mut buf);
    *scratch = String::from_utf8(buf).expect("unescaped XML is valid UTF-8");
    res?;
    Ok(scratch.as_str())
}

/// Decode an S3 `encoding-type=url` form-encoded key (`+` -> space, `%XX` -> byte).
/// Returns `None` when no decoding is needed or if the bytes are not valid UTF-8.
pub fn url_decode_key(encoded: &str) -> Option<String> {
    let bytes = encoded.as_bytes();
    memchr2(b'%', b'+', bytes)?;
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' => match (
                bytes.get(i + 1).copied().and_then(crate::utils::hex_nibble),
                bytes.get(i + 2).copied().and_then(crate::utils::hex_nibble),
            ) {
                (Some(hi), Some(lo)) => {
                    out.push(hi << 4 | lo);
                    i += 3;
                }
                _ => {
                    out.push(b'%');
                    i += 1;
                }
            },
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

/// Zero-allocation direct URL-decode into `dst` (for `ObjectPage::key_data`).
/// Falls back to pushing the raw UTF-8 `text` unchanged if decoded bytes are not valid UTF-8.
#[inline]
fn push_key_decoded(dst: &mut Vec<u8>, text: &str, url_encoded: bool) {
    let bytes = text.as_bytes();
    if !url_encoded {
        dst.extend_from_slice(bytes);
        return;
    }
    let Some(first) = memchr2(b'%', b'+', bytes) else {
        dst.extend_from_slice(bytes);
        return;
    };
    let orig_len = dst.len();
    dst.reserve(bytes.len());
    dst.extend_from_slice(&bytes[..first]);
    let mut i = first;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                dst.push(b' ');
                i += 1;
            }
            b'%' => match (
                bytes.get(i + 1).copied().and_then(crate::utils::hex_nibble),
                bytes.get(i + 2).copied().and_then(crate::utils::hex_nibble),
            ) {
                (Some(hi), Some(lo)) => {
                    dst.push((hi << 4) | lo);
                    i += 3;
                }
                _ => {
                    dst.push(b'%');
                    i += 1;
                }
            },
            b => {
                dst.push(b);
                i += 1;
            }
        }
    }
    if std::str::from_utf8(&dst[orig_len..]).is_err() {
        dst.truncate(orig_len);
        dst.extend_from_slice(bytes);
    }
}

#[inline]
fn decode_string_if_url(text: &str, url_encoded: bool) -> String {
    if url_encoded {
        url_decode_key(text).unwrap_or_else(|| text.to_string())
    } else {
        text.to_string()
    }
}

/// Apply `url_decode_key` strictly across rows `0..count` of an `ObjectPage`
/// (only called in the ultra-rare case where an endpoint emits
/// `<EncodingType>url</EncodingType>` *after* earlier rows; rows at `>= count`
/// were already decoded inline and must NOT be double-decoded).
fn url_decode_page_keys_prefix(page: &mut ObjectPage, count: usize) {
    let count = count.min(page.len());
    if count == 0 || memchr2(b'%', b'+', page.key_data()).is_none() {
        return;
    }
    let n = page.len();
    let mut new_data = Vec::with_capacity(page.key_data().len());
    let mut new_offsets = Vec::with_capacity(n + 1);
    new_offsets.push(0i32);
    for i in 0..n {
        let k = page.key(i);
        push_key_decoded(&mut new_data, k, i < count);
        new_offsets.push(i32::try_from(new_data.len()).expect("key arena fits i32"));
    }
    page.key_data = new_data;
    page.key_offsets = new_offsets;
}

// ── Timestamp & ETag field parsers ─────────────────────────

#[derive(Default)]
struct DateCache {
    ymd: [u8; 10],
    day_ms: i64,
    valid: bool,
    ymd_hms: [u8; 19],
    sec_ms: i64,
    sec_valid: bool,
}

/// Parse RFC 3339 / ISO-8601 S3 timestamp to signed epoch milliseconds
/// (matching `aws-sdk-s3` / `chrono` semantics, including pre-1970 and leap seconds).
#[inline]
fn parse_timestamp_millis(s: &str, cache: &mut DateCache) -> Result<i64, String> {
    if let Some(ms) = parse_canonical_timestamp(s.as_bytes(), cache) {
        return Ok(ms);
    }
    // Fallback for pre-1970, timezone offsets (`+00:00`), or leap second (`:60`).
    if let Ok(ms) = crate::time_util::parse_rfc3339_millis(s) {
        return Ok(crate::core::normalize_last_modified(ms));
    }
    Err(format!("invalid LastModified timestamp '{s}'"))
}

#[inline]
fn parse_2digits(hi: u8, lo: u8) -> Option<i64> {
    let d0 = hi.wrapping_sub(b'0');
    let d1 = lo.wrapping_sub(b'0');
    if d0 > 9 || d1 > 9 {
        return None;
    }
    Some(i64::from(d0) * 10 + i64::from(d1))
}

#[inline]
fn parse_canonical_timestamp(b: &[u8], cache: &mut DateCache) -> Option<i64> {
    // Fast path for the 24-byte S3 canonical form `YYYY-MM-DDTHH:MM:SS.mmmZ`.
    if b.len() == 24 && b[19] == b'.' && b[23] == b'Z' {
        let f0 = b[20].wrapping_sub(b'0');
        let f1 = b[21].wrapping_sub(b'0');
        let f2 = b[22].wrapping_sub(b'0');
        if f0 <= 9 && f1 <= 9 && f2 <= 9 {
            let millis = i64::from(f0) * 100 + i64::from(f1) * 10 + i64::from(f2);
            if cache.sec_valid && b[..19] == cache.ymd_hms {
                return Some(cache.sec_ms + millis);
            }
            if b[4] == b'-' && b[7] == b'-' && b[10] == b'T' && b[13] == b':' && b[16] == b':' {
                let hour = parse_2digits(b[11], b[12])?;
                let minute = parse_2digits(b[14], b[15])?;
                let second = parse_2digits(b[17], b[18])?;
                if hour <= 23 && minute <= 59 && second <= 59 {
                    let day_ms = parse_or_cached_day_ms(&b[..10], cache)?;
                    let sec_ms = day_ms + (hour * 3_600 + minute * 60 + second) * 1_000;
                    cache.ymd_hms.copy_from_slice(&b[..19]);
                    cache.sec_ms = sec_ms;
                    cache.sec_valid = true;
                    return Some(sec_ms + millis);
                }
            }
        }
        return None;
    }
    parse_canonical_timestamp_general(b, cache)
}

#[inline]
fn parse_or_cached_day_ms(ymd: &[u8], cache: &mut DateCache) -> Option<i64> {
    if cache.valid && ymd == cache.ymd {
        return Some(cache.day_ms);
    }
    let y_hi = parse_2digits(ymd[0], ymd[1])?;
    let y_lo = parse_2digits(ymd[2], ymd[3])?;
    let year = y_hi * 100 + y_lo;
    let month = parse_2digits(ymd[5], ymd[6])?;
    let day = parse_2digits(ymd[8], ymd[9])?;
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let days_in_month = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if year < 1970 || day < 1 || day > days_in_month {
        return None;
    }
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let day_ms = days * 86_400_000;
    cache.ymd.copy_from_slice(ymd);
    cache.day_ms = day_ms;
    cache.valid = true;
    Some(day_ms)
}

fn parse_canonical_timestamp_general(b: &[u8], cache: &mut DateCache) -> Option<i64> {
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || b[10] != b'T'
        || b[13] != b':'
        || b[16] != b':'
        || *b.last()? != b'Z'
    {
        return None;
    }
    let fraction = &b[19..b.len() - 1];
    let mut millis = 0i64;
    if !fraction.is_empty() {
        let digits = &fraction[1..];
        if fraction[0] != b'.'
            || digits.is_empty()
            || digits.len() > 9
            || !digits.iter().all(u8::is_ascii_digit)
        {
            return None;
        }
        for i in 0..3 {
            millis = millis * 10 + digits.get(i).map_or(0, |d| i64::from(d - b'0'));
        }
    }
    if cache.sec_valid && b[..19] == cache.ymd_hms {
        return Some(cache.sec_ms + millis);
    }
    let hour = parse_2digits(b[11], b[12])?;
    let minute = parse_2digits(b[14], b[15])?;
    let second = parse_2digits(b[17], b[18])?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let day_ms = parse_or_cached_day_ms(&b[..10], cache)?;
    let sec_ms = day_ms + (hour * 3_600 + minute * 60 + second) * 1_000;
    cache.ymd_hms.copy_from_slice(&b[..19]);
    cache.sec_ms = sec_ms;
    cache.sec_valid = true;
    Some(sec_ms + millis)
}

#[inline]
fn parse_etag_fast(
    raw: &str,
    already_unescaped: bool,
    scratch: &mut String,
) -> Result<([u8; 16], u16, bool, Option<String>), String> {
    if !already_unescaped
        && let Some(inner) = raw
            .strip_prefix("&quot;")
            .and_then(|r| r.strip_suffix("&quot;"))
    {
        // Fast path: valid MD5 hex + optional `-parts` never contains `&`, so
        // if `parse_etag_inner` succeeds we skip the `memchr(b'&')` scan completely.
        if let Some((md5, parts)) = parse_etag_inner(inner.as_bytes()) {
            if let Ok(parts_u16) = u16::try_from(parts) {
                return Ok((md5, parts_u16, true, None));
            }
            return Ok(([0u8; 16], 0, false, Some(inner.to_string())));
        }
        if memchr(b'&', inner.as_bytes()).is_none() {
            let other = (!inner.is_empty()).then(|| inner.to_string());
            return Ok(([0u8; 16], 0, false, other));
        }
    }
    let text = unescape_into_scratch(raw, already_unescaped, scratch)?;
    let parsed = parse_etag(text);
    if parsed.has_md5 {
        if let Ok(parts_u16) = u16::try_from(parsed.parts) {
            return Ok((parsed.md5, parts_u16, true, None));
        }
        let inner = text
            .strip_prefix('"')
            .and_then(|t| t.strip_suffix('"'))
            .unwrap_or(text);
        return Ok(([0u8; 16], 0, false, Some(inner.to_string())));
    }
    Ok(([0u8; 16], 0, false, parsed.other))
}

#[inline]
fn parse_i64_trimmed(s: &str) -> Result<i64, String> {
    let b = s.as_bytes();
    if !b.is_empty() && b.len() <= 18 {
        let mut n: i64 = 0;
        let mut ok = true;
        for &c in b {
            let d = c.wrapping_sub(b'0');
            if d > 9 {
                ok = false;
                break;
            }
            n = n * 10 + i64::from(d);
        }
        if ok {
            return Ok(n);
        }
    }
    s.trim()
        .parse::<i64>()
        .map_err(|_| format!("invalid integer '{s}'"))
}

// ── ListObjectsV2 Sink ─────────────────────────────────────

struct ActiveObject {
    has_key: bool,
    key_start: usize,
    size: u64,
    last_modified: i64,
    etag_md5: [u8; 16],
    etag_parts: u16,
    etag_has_md5: bool,
    etag_other: Option<String>,
    storage_class: u8,
    checksum_mask: u8,
    checksum_unknown: bool,
}

impl Default for ActiveObject {
    fn default() -> Self {
        Self {
            has_key: false,
            key_start: 0,
            size: 0,
            last_modified: LAST_MODIFIED_NULL,
            etag_md5: [0u8; 16],
            etag_parts: 0,
            etag_has_md5: false,
            etag_other: None,
            storage_class: 0,
            checksum_mask: 0,
            checksum_unknown: false,
        }
    }
}

impl ActiveObject {
    #[inline]
    fn reset(&mut self, key_start: usize) {
        self.has_key = false;
        self.key_start = key_start;
        self.size = 0;
        self.last_modified = LAST_MODIFIED_NULL;
        self.etag_md5 = [0u8; 16];
        self.etag_parts = 0;
        self.etag_has_md5 = false;
        self.etag_other = None;
        self.storage_class = 0;
        self.checksum_mask = 0;
        self.checksum_unknown = false;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ListV2Container {
    None,
    Contents,
    CommonPrefixes,
}

struct ListV2Sink {
    summary_only: bool,
    objects: ObjectPage,
    strictly_sorted: bool,
    common_prefixes: Vec<String>,
    is_truncated: bool,
    is_truncated_reported: Option<bool>,
    next_continuation_token: Option<String>,
    key_count: Option<i32>,
    encoding_type_url: bool,
    rows_before_encoding: usize,
    prefixes_before_encoding: usize,
    container: ListV2Container,
    error: Option<S3ErrorXml>,
    active: ActiveObject,
    date_cache: DateCache,
    scratch: String,
}

thread_local! {
    /// Adaptive per-thread estimate of average key length (bytes/row) so
    /// buckets with long keys avoid repeated `key_data` reallocations.
    static LOCAL_KEY_BYTES_PER_ROW: std::cell::Cell<usize> = const { std::cell::Cell::new(64) };
}

#[inline]
fn adaptive_key_bytes(cap: usize) -> usize {
    let avg = LOCAL_KEY_BYTES_PER_ROW.with(|c| c.get());
    // Add 12.5% headroom at allocation time without feeding it back into the EWMA.
    cap.saturating_mul(avg + (avg / 8))
}

#[inline]
fn record_page_key_bytes(rows: usize, bytes: usize) {
    if rows >= 64 {
        let observed = (bytes / rows).clamp(32, 512);
        LOCAL_KEY_BYTES_PER_ROW.with(|c| {
            let prev = c.get();
            let next = ((prev * 3 + observed + 2) / 4).clamp(32, 512);
            c.set(next);
        });
    }
}

impl ListV2Sink {
    fn new(summary_only: bool, cap: usize) -> Self {
        let key_bytes = adaptive_key_bytes(cap);
        let objects = if summary_only {
            ObjectPage::acquire_summary_pooled(cap, key_bytes)
        } else {
            ObjectPage::acquire_pooled(cap, key_bytes)
        };
        Self {
            summary_only,
            objects,
            strictly_sorted: true,
            common_prefixes: Vec::new(),
            is_truncated: false,
            is_truncated_reported: None,
            next_continuation_token: None,
            key_count: None,
            encoding_type_url: false,
            rows_before_encoding: 0,
            prefixes_before_encoding: 0,
            container: ListV2Container::None,
            error: None,
            active: ActiveObject::default(),
            date_cache: DateCache::default(),
            scratch: String::new(),
        }
    }

    fn into_page(mut self) -> Result<ListV2Page, String> {
        if self.encoding_type_url {
            if self.rows_before_encoding > 0 {
                url_decode_page_keys_prefix(&mut self.objects, self.rows_before_encoding);
                // Retroactive URL-decoding can reorder keys (e.g. `"a!b" < "a%20b"`
                // becomes `"a!b" > "a b"`), so leave PAGE_HINT_SORTED unset and let
                // downstream verify ascending order on this rare page.
                self.strictly_sorted = false;
            }
            let prefix_limit = self
                .prefixes_before_encoding
                .min(self.common_prefixes.len());
            for p in &mut self.common_prefixes[..prefix_limit] {
                if let Some(d) = url_decode_key(p) {
                    *p = d;
                }
            }
        }
        if self.strictly_sorted {
            self.objects.page_hints |= crate::core::PAGE_HINT_SORTED;
        }
        record_page_key_bytes(self.objects.len(), self.objects.key_data().len());
        Ok(ListV2Page {
            objects: self.objects,
            common_prefixes: self.common_prefixes,
            is_truncated: self.is_truncated,
            is_truncated_reported: self.is_truncated_reported,
            next_continuation_token: self.next_continuation_token,
            key_count: self.key_count,
            embedded_error: self.error,
        })
    }
}

impl XmlSink for ListV2Sink {
    fn on_start(&mut self, depth: usize, name: &[u8]) -> Result<bool, String> {
        match depth {
            1 => {
                if name == b"Error" {
                    self.error = Some(S3ErrorXml::default());
                    return Ok(false);
                }
                if name != b"ListBucketResult" {
                    return Err(format!(
                        "unexpected root element <{}> for ListObjectsV2",
                        String::from_utf8_lossy(name)
                    ));
                }
                Ok(false)
            }
            2 if self.error.is_some() => Ok(matches!(
                name,
                b"Code" | b"Message" | b"RequestId" | b"HostId"
            )),
            2 => match name {
                b"Contents" => {
                    self.container = ListV2Container::Contents;
                    let key_start = self.objects.key_buf_mut().len();
                    self.active.reset(key_start);
                    Ok(false)
                }
                b"CommonPrefixes" => {
                    self.container = ListV2Container::CommonPrefixes;
                    Ok(false)
                }
                b"IsTruncated" | b"NextContinuationToken" | b"KeyCount" | b"EncodingType" => {
                    Ok(true)
                }
                _ => Ok(false),
            },
            3 if self.error.is_some() => Ok(false),
            3 => match self.container {
                ListV2Container::Contents => {
                    if self.summary_only {
                        Ok(matches!(name, b"Key" | b"Size"))
                    } else {
                        Ok(matches!(
                            name,
                            b"Key"
                                | b"Size"
                                | b"LastModified"
                                | b"ETag"
                                | b"StorageClass"
                                | b"ChecksumAlgorithm"
                        ))
                    }
                }
                ListV2Container::CommonPrefixes => Ok(name == b"Prefix"),
                ListV2Container::None => Ok(false),
            },
            _ => Ok(false),
        }
    }

    fn on_empty(&mut self, depth: usize, name: &[u8]) -> Result<(), String> {
        if depth == 1 {
            if name == b"Error" {
                self.error = Some(S3ErrorXml::default());
                return Ok(());
            }
            if name != b"ListBucketResult" {
                return Err(format!(
                    "unexpected empty root element <{}/> for ListObjectsV2",
                    String::from_utf8_lossy(name)
                ));
            }
            return Ok(());
        }
        if self.error.is_some() {
            return Ok(());
        }
        if depth == 2 && name == b"NextContinuationToken" {
            self.next_continuation_token = Some(String::new());
        } else if depth == 3 {
            match self.container {
                ListV2Container::Contents if name == b"Key" => {
                    if self.active.has_key {
                        self.objects.key_buf_mut().truncate(self.active.key_start);
                    }
                    self.active.has_key = true;
                }
                ListV2Container::Contents if name == b"StorageClass" => {
                    self.active.storage_class = 0;
                }
                ListV2Container::Contents if name == b"ETag" => {
                    self.active.etag_md5 = [0u8; 16];
                    self.active.etag_parts = 0;
                    self.active.etag_has_md5 = false;
                    self.active.etag_other = None;
                }
                ListV2Container::CommonPrefixes if name == b"Prefix" => {
                    self.common_prefixes.push(String::new());
                    if !self.encoding_type_url {
                        self.prefixes_before_encoding = self.common_prefixes.len();
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    #[inline]
    fn on_inline_leaf_bytes(
        &mut self,
        depth: usize,
        name: &[u8],
        raw: &[u8],
    ) -> Option<Result<(), String>> {
        if depth != 3 || self.container != ListV2Container::Contents {
            return None;
        }
        match name {
            b"Key" => {
                let (text, has_amp, has_url) = match scan_leaf_key_no_cdata(raw) {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                };
                if self.active.has_key {
                    self.objects.key_buf_mut().truncate(self.active.key_start);
                }
                if !has_amp {
                    if !self.encoding_type_url || !has_url {
                        self.objects
                            .key_buf_mut()
                            .extend_from_slice(text.as_bytes());
                    } else {
                        push_key_decoded(self.objects.key_buf_mut(), text, true);
                    }
                } else {
                    let s = match unescape_into_scratch(text, false, &mut self.scratch) {
                        Ok(s) => s,
                        Err(e) => return Some(Err(e)),
                    };
                    push_key_decoded(self.objects.key_buf_mut(), s, self.encoding_type_url);
                }
                self.active.has_key = true;
                Some(Ok(()))
            }
            b"Size" => {
                let n = parse_u64_ascii_fast(raw)?;
                self.active.size = n;
                Some(Ok(()))
            }
            b"LastModified" if !self.summary_only => {
                let ms = parse_canonical_timestamp(raw, &mut self.date_cache)?;
                self.active.last_modified = ms;
                Some(Ok(()))
            }
            b"ETag" if !self.summary_only => {
                let inner = raw
                    .strip_prefix(b"&quot;")
                    .and_then(|r| r.strip_suffix(b"&quot;"))
                    .or_else(|| raw.strip_prefix(b"\"").and_then(|r| r.strip_suffix(b"\"")))?;
                let (md5, parts) = parse_etag_inner(inner)?;
                let parts_u16 = u16::try_from(parts).ok()?;
                self.active.etag_md5 = md5;
                self.active.etag_parts = parts_u16;
                self.active.etag_has_md5 = true;
                self.active.etag_other = None;
                Some(Ok(()))
            }
            b"StorageClass" if !self.summary_only => {
                let code = parse_storage_class_ascii_fast(raw)?;
                self.active.storage_class = code;
                Some(Ok(()))
            }
            b"ChecksumAlgorithm" if !self.summary_only => {
                let name = match raw {
                    b"CRC32" => "CRC32",
                    b"CRC32C" => "CRC32C",
                    b"SHA1" => "SHA1",
                    b"SHA256" => "SHA256",
                    b"CRC64NVME" => "CRC64NVME",
                    _ => return None,
                };
                if !self.active.checksum_unknown {
                    self.active.checksum_mask |= checksum_algorithm_bit(name);
                }
                Some(Ok(()))
            }
            _ => None,
        }
    }

    fn on_end(
        &mut self,
        depth: usize,
        name: &[u8],
        text: &str,
        already_unescaped: bool,
    ) -> Result<(), String> {
        if let Some(err) = self.error.as_mut() {
            if depth == 2 {
                let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                match name {
                    b"Code" => err.code = Some(s.trim().to_string()),
                    b"Message" => err.message = Some(s.trim().to_string()),
                    b"RequestId" => err.request_id = Some(s.trim().to_string()),
                    b"HostId" => err.host_id = Some(s.trim().to_string()),
                    _ => {}
                }
            }
            return Ok(());
        }
        match depth {
            2 => match name {
                b"Contents" => {
                    if self.active.has_key {
                        if self.summary_only {
                            self.objects.commit_summary_row(self.active.size);
                        } else {
                            self.objects.commit_columns(
                                self.active.size,
                                self.active.last_modified,
                                self.active.etag_md5,
                                self.active.etag_parts,
                                self.active.etag_has_md5,
                                self.active.storage_class,
                                self.active.checksum_mask,
                                self.active.etag_other.as_deref(),
                                None,
                            );
                        }
                        let n = self.objects.len();
                        if self.strictly_sorted
                            && n >= 2
                            && crate::utils::bytes_cmp_fast(
                                self.objects.key(n - 1).as_bytes(),
                                self.objects.key(n - 2).as_bytes(),
                            ) != std::cmp::Ordering::Greater
                        {
                            self.strictly_sorted = false;
                        }
                        if !self.encoding_type_url {
                            self.rows_before_encoding = n;
                        }
                    }
                    self.container = ListV2Container::None;
                }
                b"CommonPrefixes" => {
                    self.container = ListV2Container::None;
                }
                b"IsTruncated" => {
                    let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                    let val = s.trim().eq_ignore_ascii_case("true");
                    self.is_truncated = val;
                    self.is_truncated_reported = Some(val);
                }
                b"NextContinuationToken" => {
                    let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                    // Continuation tokens are opaque and never URL-decoded per S3 spec.
                    self.next_continuation_token = Some(s.to_string());
                }
                b"KeyCount" => {
                    let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                    let v = s.trim();
                    if !v.is_empty() {
                        self.key_count = v.parse::<i32>().ok();
                    }
                }
                b"EncodingType" => {
                    let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                    self.encoding_type_url = s.trim().eq_ignore_ascii_case("url");
                }
                _ => {}
            },
            3 => match self.container {
                ListV2Container::Contents => match name {
                    b"Key" => {
                        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                        if self.active.has_key {
                            self.objects.key_buf_mut().truncate(self.active.key_start);
                        }
                        push_key_decoded(self.objects.key_buf_mut(), s, self.encoding_type_url);
                        self.active.has_key = true;
                    }
                    b"Size" => {
                        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                        self.active.size = parse_i64_trimmed(s)?.max(0) as u64;
                    }
                    b"LastModified" if !self.summary_only => {
                        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                        let ms = parse_timestamp_millis(s.trim(), &mut self.date_cache)?;
                        self.active.last_modified = ms;
                    }
                    b"ETag" if !self.summary_only => {
                        let (md5, parts, has_md5, other) =
                            parse_etag_fast(text, already_unescaped, &mut self.scratch)?;
                        self.active.etag_md5 = md5;
                        self.active.etag_parts = parts;
                        self.active.etag_has_md5 = has_md5;
                        self.active.etag_other = other;
                    }
                    b"StorageClass" if !self.summary_only => {
                        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                        self.active.storage_class = if s.is_empty() {
                            0
                        } else {
                            storage_class_code(s)
                        };
                    }
                    b"ChecksumAlgorithm" if !self.summary_only => {
                        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                        let bit = checksum_algorithm_bit(s.trim());
                        if bit == 0 {
                            self.active.checksum_unknown = true;
                            self.active.checksum_mask = 0;
                        } else if !self.active.checksum_unknown {
                            self.active.checksum_mask |= bit;
                        }
                    }
                    _ => {}
                },
                ListV2Container::CommonPrefixes if name == b"Prefix" => {
                    let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                    self.common_prefixes
                        .push(decode_string_if_url(s, self.encoding_type_url));
                    if !self.encoding_type_url {
                        self.prefixes_before_encoding = self.common_prefixes.len();
                    }
                }
                _ => {}
            },
            _ => {}
        }
        Ok(())
    }
}

// ── ListObjectVersions Sink ────────────────────────────────

#[derive(Clone, Copy, PartialEq, Eq)]
enum VersionsContainer {
    None,
    Version,
    DeleteMarker,
    CommonPrefixes,
}

struct ActiveVersion {
    has_key: bool,
    size: u64,
    last_modified: i64,
    raw_ms: i64,
    etag_md5: [u8; 16],
    etag_parts: u16,
    etag_has_md5: bool,
    etag_other: Option<String>,
    storage_class: u8,
    is_latest: bool,
    has_version_id: bool,
}

impl Default for ActiveVersion {
    fn default() -> Self {
        Self {
            has_key: false,
            size: 0,
            last_modified: LAST_MODIFIED_NULL,
            raw_ms: LAST_MODIFIED_NULL,
            etag_md5: [0u8; 16],
            etag_parts: 0,
            etag_has_md5: false,
            etag_other: None,
            storage_class: 0,
            is_latest: false,
            has_version_id: false,
        }
    }
}

impl ActiveVersion {
    #[inline]
    fn reset(&mut self) {
        self.has_key = false;
        self.size = 0;
        self.last_modified = LAST_MODIFIED_NULL;
        self.raw_ms = LAST_MODIFIED_NULL;
        self.etag_md5 = [0u8; 16];
        self.etag_parts = 0;
        self.etag_has_md5 = false;
        self.etag_other = None;
        self.storage_class = 0;
        self.is_latest = false;
        self.has_version_id = false;
    }
}

struct ListVersionsSink {
    versions: ObjectPage,
    versions_raw_ms: Vec<i64>,
    markers: ObjectPage,
    markers_raw_ms: Vec<i64>,
    common_prefixes: Vec<String>,
    is_truncated: bool,
    next_key_marker: Option<String>,
    next_version_id_marker: Option<String>,
    encoding_type_url: bool,
    versions_before_encoding: usize,
    markers_before_encoding: usize,
    prefixes_before_encoding: usize,
    next_key_marker_before_encoding: bool,
    container: VersionsContainer,
    error: Option<S3ErrorXml>,
    active: ActiveVersion,
    date_cache: DateCache,
    scratch: String,
    key_scratch: String,
    version_id_scratch: String,
}

impl ListVersionsSink {
    fn new(cap: usize) -> Self {
        let mut versions = ObjectPage::acquire_pooled(cap, cap * 48);
        versions.versioned = true;
        let mut markers = ObjectPage::with_capacity(cap / 8, cap * 6);
        markers.versioned = true;
        Self {
            versions,
            versions_raw_ms: Vec::with_capacity(cap),
            markers,
            markers_raw_ms: Vec::with_capacity(cap / 8),
            common_prefixes: Vec::new(),
            is_truncated: false,
            next_key_marker: None,
            next_version_id_marker: None,
            encoding_type_url: false,
            versions_before_encoding: 0,
            markers_before_encoding: 0,
            prefixes_before_encoding: 0,
            next_key_marker_before_encoding: false,
            container: VersionsContainer::None,
            error: None,
            active: ActiveVersion::default(),
            date_cache: DateCache::default(),
            scratch: String::with_capacity(128),
            key_scratch: String::with_capacity(128),
            version_id_scratch: String::with_capacity(64),
        }
    }

    fn into_page(mut self) -> Result<ListVersionsPage, String> {
        if self.encoding_type_url {
            if self.versions_before_encoding > 0 {
                url_decode_page_keys_prefix(&mut self.versions, self.versions_before_encoding);
            }
            if self.markers_before_encoding > 0 {
                url_decode_page_keys_prefix(&mut self.markers, self.markers_before_encoding);
            }
            let prefix_limit = self
                .prefixes_before_encoding
                .min(self.common_prefixes.len());
            for p in &mut self.common_prefixes[..prefix_limit] {
                if let Some(d) = url_decode_key(p) {
                    *p = d;
                }
            }
            if self.next_key_marker_before_encoding
                && let Some(km) = self.next_key_marker.as_deref()
                && let Some(d) = url_decode_key(km)
            {
                self.next_key_marker = Some(d);
            }
        }
        Ok(ListVersionsPage {
            versions: self.versions,
            versions_raw_ms: self.versions_raw_ms,
            markers: self.markers,
            markers_raw_ms: self.markers_raw_ms,
            common_prefixes: self.common_prefixes,
            is_truncated: self.is_truncated,
            next_key_marker: self.next_key_marker,
            next_version_id_marker: self.next_version_id_marker,
            embedded_error: self.error,
        })
    }
}

impl XmlSink for ListVersionsSink {
    fn on_start(&mut self, depth: usize, name: &[u8]) -> Result<bool, String> {
        match depth {
            1 => {
                if name == b"Error" {
                    self.error = Some(S3ErrorXml::default());
                    return Ok(false);
                }
                if name != b"ListVersionsResult" {
                    return Err(format!(
                        "unexpected root element <{}> for ListObjectVersions",
                        String::from_utf8_lossy(name)
                    ));
                }
                Ok(false)
            }
            2 if self.error.is_some() => Ok(matches!(
                name,
                b"Code" | b"Message" | b"RequestId" | b"HostId"
            )),
            2 => match name {
                b"Version" => {
                    self.container = VersionsContainer::Version;
                    self.active.reset();
                    Ok(false)
                }
                b"DeleteMarker" => {
                    self.container = VersionsContainer::DeleteMarker;
                    self.active.reset();
                    Ok(false)
                }
                b"CommonPrefixes" => {
                    self.container = VersionsContainer::CommonPrefixes;
                    Ok(false)
                }
                b"IsTruncated" | b"NextKeyMarker" | b"NextVersionIdMarker" | b"EncodingType" => {
                    Ok(true)
                }
                _ => Ok(false),
            },
            3 if self.error.is_some() => Ok(false),
            3 => match self.container {
                VersionsContainer::Version => Ok(matches!(
                    name,
                    b"Key"
                        | b"VersionId"
                        | b"IsLatest"
                        | b"LastModified"
                        | b"ETag"
                        | b"Size"
                        | b"StorageClass"
                )),
                VersionsContainer::DeleteMarker => Ok(matches!(
                    name,
                    b"Key" | b"VersionId" | b"IsLatest" | b"LastModified"
                )),
                VersionsContainer::CommonPrefixes => Ok(name == b"Prefix"),
                VersionsContainer::None => Ok(false),
            },
            _ => Ok(false),
        }
    }

    fn on_empty(&mut self, depth: usize, name: &[u8]) -> Result<(), String> {
        if depth == 1 {
            if name == b"Error" {
                self.error = Some(S3ErrorXml::default());
                return Ok(());
            }
            if name != b"ListVersionsResult" {
                return Err(format!(
                    "unexpected empty root element <{}/> for ListObjectVersions",
                    String::from_utf8_lossy(name)
                ));
            }
            return Ok(());
        }
        if self.error.is_some() {
            return Ok(());
        }
        if depth == 2 {
            match name {
                b"NextKeyMarker" => {
                    self.next_key_marker = Some(String::new());
                    self.next_key_marker_before_encoding = !self.encoding_type_url;
                }
                b"NextVersionIdMarker" => self.next_version_id_marker = Some(String::new()),
                _ => {}
            }
        } else if depth == 3 {
            match self.container {
                VersionsContainer::Version | VersionsContainer::DeleteMarker => match name {
                    b"Key" => {
                        self.active.has_key = true;
                        self.key_scratch.clear();
                    }
                    b"VersionId" => {
                        self.active.has_version_id = true;
                        self.version_id_scratch.clear();
                    }
                    b"ETag" => {
                        self.active.etag_md5 = [0u8; 16];
                        self.active.etag_has_md5 = false;
                        self.active.etag_parts = 0;
                        self.active.etag_other = None;
                    }
                    b"IsLatest" => self.active.is_latest = false,
                    b"StorageClass" => self.active.storage_class = 0,
                    _ => {}
                },
                VersionsContainer::CommonPrefixes if name == b"Prefix" => {
                    self.common_prefixes.push(String::new());
                    if !self.encoding_type_url {
                        self.prefixes_before_encoding = self.common_prefixes.len();
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    #[inline]
    fn on_inline_leaf_bytes(
        &mut self,
        depth: usize,
        name: &[u8],
        raw: &[u8],
    ) -> Option<Result<(), String>> {
        if depth != 3
            || !matches!(
                self.container,
                VersionsContainer::Version | VersionsContainer::DeleteMarker
            )
        {
            return None;
        }
        match name {
            b"Key" => {
                let (text, has_amp, _) = match scan_leaf_key_no_cdata(raw) {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                };
                self.key_scratch.clear();
                if !has_amp {
                    self.key_scratch.push_str(text);
                } else {
                    let s = match unescape_into_scratch(text, false, &mut self.scratch) {
                        Ok(s) => s,
                        Err(e) => return Some(Err(e)),
                    };
                    self.key_scratch.push_str(s);
                }
                self.active.has_key = true;
                Some(Ok(()))
            }
            b"VersionId" => {
                let (text, has_amp) = match scan_leaf_text_no_cdata(raw) {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                };
                self.version_id_scratch.clear();
                if !has_amp {
                    self.version_id_scratch.push_str(text);
                } else {
                    let s = match unescape_into_scratch(text, false, &mut self.scratch) {
                        Ok(s) => s,
                        Err(e) => return Some(Err(e)),
                    };
                    self.version_id_scratch.push_str(s);
                }
                self.active.has_version_id = true;
                Some(Ok(()))
            }
            b"IsLatest" => match raw {
                b"true" => {
                    self.active.is_latest = true;
                    Some(Ok(()))
                }
                b"false" => {
                    self.active.is_latest = false;
                    Some(Ok(()))
                }
                _ => None,
            },
            b"Size" => {
                let n = parse_u64_ascii_fast(raw)?;
                self.active.size = n;
                Some(Ok(()))
            }
            b"LastModified" => {
                let ms = parse_canonical_timestamp(raw, &mut self.date_cache)?;
                self.active.raw_ms = ms;
                self.active.last_modified = ms;
                Some(Ok(()))
            }
            b"ETag" => {
                let inner = raw
                    .strip_prefix(b"&quot;")
                    .and_then(|r| r.strip_suffix(b"&quot;"))
                    .or_else(|| raw.strip_prefix(b"\"").and_then(|r| r.strip_suffix(b"\"")))?;
                let (md5, parts) = parse_etag_inner(inner)?;
                let parts_u16 = u16::try_from(parts).ok()?;
                self.active.etag_md5 = md5;
                self.active.etag_parts = parts_u16;
                self.active.etag_has_md5 = true;
                self.active.etag_other = None;
                Some(Ok(()))
            }
            b"StorageClass" => {
                let code = parse_storage_class_ascii_fast(raw)?;
                self.active.storage_class = code;
                Some(Ok(()))
            }
            _ => None,
        }
    }

    fn on_end(
        &mut self,
        depth: usize,
        name: &[u8],
        text: &str,
        already_unescaped: bool,
    ) -> Result<(), String> {
        if let Some(err) = self.error.as_mut() {
            if depth == 2 {
                let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                match name {
                    b"Code" => err.code = Some(s.trim().to_string()),
                    b"Message" => err.message = Some(s.trim().to_string()),
                    b"RequestId" => err.request_id = Some(s.trim().to_string()),
                    b"HostId" => err.host_id = Some(s.trim().to_string()),
                    _ => {}
                }
            }
            return Ok(());
        }
        match depth {
            2 => match name {
                b"Version" => {
                    if self.active.has_key {
                        let rf = if self.active.is_latest {
                            ROW_FLAG_LATEST
                        } else {
                            0
                        };
                        push_key_decoded(
                            self.versions.key_buf_mut(),
                            &self.key_scratch,
                            self.encoding_type_url,
                        );
                        let vid = self
                            .active
                            .has_version_id
                            .then_some(self.version_id_scratch.as_str());
                        self.versions.commit_columns(
                            self.active.size,
                            self.active.last_modified,
                            self.active.etag_md5,
                            self.active.etag_parts,
                            self.active.etag_has_md5,
                            self.active.storage_class,
                            rf,
                            self.active.etag_other.as_deref(),
                            vid,
                        );
                        self.versions_raw_ms.push(self.active.raw_ms);
                        if !self.encoding_type_url {
                            self.versions_before_encoding = self.versions.len();
                        }
                    }
                    self.container = VersionsContainer::None;
                }
                b"DeleteMarker" => {
                    if self.active.has_key {
                        let rf = ROW_FLAG_DELETE_MARKER
                            | if self.active.is_latest {
                                ROW_FLAG_LATEST
                            } else {
                                0
                            };
                        push_key_decoded(
                            self.markers.key_buf_mut(),
                            &self.key_scratch,
                            self.encoding_type_url,
                        );
                        let vid = self
                            .active
                            .has_version_id
                            .then_some(self.version_id_scratch.as_str());
                        self.markers.commit_columns(
                            0,
                            self.active.last_modified,
                            [0u8; 16],
                            0,
                            false,
                            0,
                            rf,
                            None,
                            vid,
                        );
                        self.markers_raw_ms.push(self.active.raw_ms);
                        if !self.encoding_type_url {
                            self.markers_before_encoding = self.markers.len();
                        }
                    }
                    self.container = VersionsContainer::None;
                }
                b"CommonPrefixes" => self.container = VersionsContainer::None,
                b"IsTruncated" => {
                    let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                    self.is_truncated = s.trim().eq_ignore_ascii_case("true");
                }
                b"NextKeyMarker" => {
                    let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                    self.next_key_marker_before_encoding = !self.encoding_type_url;
                    self.next_key_marker = Some(decode_string_if_url(s, self.encoding_type_url));
                }
                b"NextVersionIdMarker" => {
                    let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                    self.next_version_id_marker = Some(s.to_string());
                }
                b"EncodingType" => {
                    let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                    self.encoding_type_url = s.trim().eq_ignore_ascii_case("url");
                }
                _ => {}
            },
            3 => match self.container {
                VersionsContainer::Version | VersionsContainer::DeleteMarker => match name {
                    b"Key" => {
                        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                        self.key_scratch.clear();
                        self.key_scratch.push_str(s);
                        self.active.has_key = true;
                    }
                    b"VersionId" => {
                        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                        self.version_id_scratch.clear();
                        self.version_id_scratch.push_str(s);
                        self.active.has_version_id = true;
                    }
                    b"IsLatest" => {
                        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                        self.active.is_latest = s.trim().eq_ignore_ascii_case("true");
                    }
                    b"LastModified" => {
                        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                        let ms = parse_timestamp_millis(s.trim(), &mut self.date_cache)?;
                        self.active.raw_ms = ms;
                        self.active.last_modified = ms;
                    }
                    b"Size" => {
                        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                        self.active.size = parse_i64_trimmed(s)?.max(0) as u64;
                    }
                    b"ETag" => {
                        let (md5, parts, has_md5, other) =
                            parse_etag_fast(text, already_unescaped, &mut self.scratch)?;
                        self.active.etag_md5 = md5;
                        self.active.etag_parts = parts;
                        self.active.etag_has_md5 = has_md5;
                        self.active.etag_other = other;
                    }
                    b"StorageClass" => {
                        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                        self.active.storage_class = if s.is_empty() {
                            0
                        } else {
                            storage_class_code(s)
                        };
                    }
                    _ => {}
                },
                VersionsContainer::CommonPrefixes if name == b"Prefix" => {
                    let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                    self.common_prefixes
                        .push(decode_string_if_url(s, self.encoding_type_url));
                    if !self.encoding_type_url {
                        self.prefixes_before_encoding = self.common_prefixes.len();
                    }
                }
                _ => {}
            },
            _ => {}
        }
        Ok(())
    }
}

// ── Error, InitiateMultipartUpload & CompleteMultipartUpload Sinks ──

#[derive(Default)]
struct ErrorSink {
    is_error_root: bool,
    out: S3ErrorXml,
    scratch: String,
}

impl XmlSink for ErrorSink {
    fn on_start(&mut self, depth: usize, name: &[u8]) -> Result<bool, String> {
        if depth == 1 {
            self.is_error_root = name == b"Error";
            return Ok(false);
        }
        Ok(self.is_error_root
            && depth == 2
            && matches!(name, b"Code" | b"Message" | b"RequestId" | b"HostId"))
    }

    fn on_empty(&mut self, _depth: usize, _name: &[u8]) -> Result<(), String> {
        Ok(())
    }

    fn on_end(
        &mut self,
        depth: usize,
        name: &[u8],
        text: &str,
        already_unescaped: bool,
    ) -> Result<(), String> {
        if !self.is_error_root || depth != 2 {
            return Ok(());
        }
        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
        match name {
            b"Code" => self.out.code = Some(s.to_string()),
            b"Message" => self.out.message = Some(s.to_string()),
            b"RequestId" => self.out.request_id = Some(s.to_string()),
            b"HostId" => self.out.host_id = Some(s.to_string()),
            _ => {}
        }
        Ok(())
    }
}

#[derive(Default)]
struct UploadIdSink {
    is_init_root: bool,
    upload_id: Option<String>,
    scratch: String,
}

impl XmlSink for UploadIdSink {
    fn on_start(&mut self, depth: usize, name: &[u8]) -> Result<bool, String> {
        if depth == 1 {
            if name != b"InitiateMultipartUploadResult" {
                return Err(format!(
                    "unexpected root element <{}> for CreateMultipartUpload",
                    String::from_utf8_lossy(name)
                ));
            }
            self.is_init_root = true;
            return Ok(false);
        }
        Ok(self.is_init_root && depth == 2 && name == b"UploadId")
    }

    fn on_empty(&mut self, depth: usize, name: &[u8]) -> Result<(), String> {
        if depth == 1 && name != b"InitiateMultipartUploadResult" {
            return Err(format!(
                "unexpected empty root element <{}/> for CreateMultipartUpload",
                String::from_utf8_lossy(name)
            ));
        }
        Ok(())
    }

    fn on_end(
        &mut self,
        depth: usize,
        name: &[u8],
        text: &str,
        already_unescaped: bool,
    ) -> Result<(), String> {
        if self.is_init_root && depth == 2 && name == b"UploadId" {
            let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
            self.upload_id = Some(s.to_string());
        }
        Ok(())
    }
}

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum CompleteMultipartKind {
    #[default]
    Unknown,
    Result,
    Error,
}

#[derive(Default)]
struct CompleteMultipartSink {
    kind: CompleteMultipartKind,
    error: S3ErrorXml,
    scratch: String,
}

impl XmlSink for CompleteMultipartSink {
    const MAX_XML_BYTES: Option<usize> = Some(MAX_COMPLETE_MULTIPART_XML_BYTES);

    fn on_start(&mut self, depth: usize, name: &[u8]) -> Result<bool, String> {
        if depth == 1 {
            match name {
                b"CompleteMultipartUploadResult" => {
                    self.kind = CompleteMultipartKind::Result;
                    return Ok(false);
                }
                b"Error" => {
                    self.kind = CompleteMultipartKind::Error;
                    return Ok(false);
                }
                _ => {
                    return Err(format!(
                        "unexpected root element <{}> for CompleteMultipartUpload",
                        String::from_utf8_lossy(name)
                    ));
                }
            }
        }
        Ok(self.kind == CompleteMultipartKind::Error
            && depth == 2
            && matches!(name, b"Code" | b"Message" | b"RequestId" | b"HostId"))
    }

    fn on_empty(&mut self, depth: usize, name: &[u8]) -> Result<(), String> {
        if depth == 1 {
            match name {
                b"CompleteMultipartUploadResult" => self.kind = CompleteMultipartKind::Result,
                b"Error" => self.kind = CompleteMultipartKind::Error,
                _ => {
                    return Err(format!(
                        "unexpected empty root element <{}/> for CompleteMultipartUpload",
                        String::from_utf8_lossy(name)
                    ));
                }
            }
        }
        Ok(())
    }

    fn on_end(
        &mut self,
        depth: usize,
        name: &[u8],
        text: &str,
        already_unescaped: bool,
    ) -> Result<(), String> {
        if self.kind != CompleteMultipartKind::Error || depth != 2 {
            return Ok(());
        }
        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
        match name {
            b"Code" => self.error.code = Some(s.to_string()),
            b"Message" => self.error.message = Some(s.to_string()),
            b"RequestId" => self.error.request_id = Some(s.to_string()),
            b"HostId" => self.error.host_id = Some(s.to_string()),
            _ => {}
        }
        Ok(())
    }
}

#[derive(Default)]
struct StsCredentialsSink {
    in_result: bool,
    in_credentials: bool,
    out: StsCredentialsXml,
    scratch: String,
}

impl XmlSink for StsCredentialsSink {
    fn on_start(&mut self, depth: usize, name: &[u8]) -> Result<bool, String> {
        match depth {
            2 => {
                self.in_result = matches!(
                    name,
                    b"AssumeRoleResult" | b"AssumeRoleWithWebIdentityResult"
                );
                Ok(false)
            }
            3 => {
                self.in_credentials = self.in_result && name == b"Credentials";
                Ok(false)
            }
            4 => Ok(self.in_credentials
                && matches!(
                    name,
                    b"AccessKeyId" | b"SecretAccessKey" | b"SessionToken" | b"Expiration"
                )),
            _ => Ok(false),
        }
    }

    fn on_empty(&mut self, _depth: usize, _name: &[u8]) -> Result<(), String> {
        Ok(())
    }

    fn on_end(
        &mut self,
        depth: usize,
        name: &[u8],
        text: &str,
        already_unescaped: bool,
    ) -> Result<(), String> {
        match depth {
            2 => self.in_result = false,
            3 => self.in_credentials = false,
            4 if self.in_credentials => {
                let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                match name {
                    b"AccessKeyId" => self.out.access_key_id = Some(s.to_string()),
                    b"SecretAccessKey" => self.out.secret_access_key = Some(s.to_string()),
                    b"SessionToken" => self.out.session_token = Some(s.to_string()),
                    b"Expiration" => self.out.expiration = Some(s.to_string()),
                    _ => {}
                }
            }
            _ => {}
        }
        Ok(())
    }
}

#[derive(Default)]
struct CreateSessionSink {
    saw_root: bool,
    in_credentials: bool,
    out: StsCredentialsXml,
    scratch: String,
}

impl XmlSink for CreateSessionSink {
    fn on_start(&mut self, depth: usize, name: &[u8]) -> Result<bool, String> {
        match depth {
            1 => {
                if name == b"CreateSessionResult" {
                    self.saw_root = true;
                }
                Ok(false)
            }
            2 => {
                self.in_credentials = self.saw_root && name == b"Credentials";
                Ok(false)
            }
            3 => Ok(self.in_credentials
                && matches!(
                    name,
                    b"AccessKeyId" | b"SecretAccessKey" | b"SessionToken" | b"Expiration"
                )),
            _ => Ok(false),
        }
    }

    fn on_empty(&mut self, _depth: usize, _name: &[u8]) -> Result<(), String> {
        Ok(())
    }

    fn on_end(
        &mut self,
        depth: usize,
        name: &[u8],
        text: &str,
        already_unescaped: bool,
    ) -> Result<(), String> {
        match depth {
            2 => self.in_credentials = false,
            3 if self.in_credentials => {
                let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
                match name {
                    b"AccessKeyId" => self.out.access_key_id = Some(s.to_string()),
                    b"SecretAccessKey" => self.out.secret_access_key = Some(s.to_string()),
                    b"SessionToken" => self.out.session_token = Some(s.to_string()),
                    b"Expiration" => self.out.expiration = Some(s.to_string()),
                    _ => {}
                }
            }
            _ => {}
        }
        Ok(())
    }
}

#[derive(Default)]
struct StsErrorSink {
    in_error: bool,
    error_depth: usize,
    out: S3ErrorXml,
    scratch: String,
}

impl XmlSink for StsErrorSink {
    fn on_start(&mut self, depth: usize, name: &[u8]) -> Result<bool, String> {
        if (depth == 1 || depth == 2) && name == b"Error" {
            self.in_error = true;
            self.error_depth = depth;
            return Ok(false);
        }
        Ok(self.in_error && depth == self.error_depth + 1 && matches!(name, b"Code" | b"Message"))
    }

    fn on_empty(&mut self, _depth: usize, _name: &[u8]) -> Result<(), String> {
        Ok(())
    }

    fn on_end(
        &mut self,
        depth: usize,
        name: &[u8],
        text: &str,
        already_unescaped: bool,
    ) -> Result<(), String> {
        if self.in_error && depth == self.error_depth {
            self.in_error = false;
            return Ok(());
        }
        if !self.in_error || depth != self.error_depth + 1 {
            return Ok(());
        }
        let s = unescape_into_scratch(text, already_unescaped, &mut self.scratch)?;
        match name {
            b"Code" => self.out.code = Some(s.to_string()),
            b"Message" => self.out.message = Some(s.to_string()),
            _ => {}
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "xml_tests.rs"]
mod tests;
