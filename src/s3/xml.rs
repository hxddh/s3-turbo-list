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
    ObjectPage, ROW_FLAG_DELETE_MARKER, ROW_FLAG_LATEST, checksum_algorithm_bit, epoch_millis_u64,
    parse_etag, parse_etag_inner, storage_class_code,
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

/// Strictly parse an HTTP 200 `CompleteMultipartUpload` response body.
#[cfg(test)]
pub fn parse_complete_multipart_xml(body: &[u8]) -> Result<CompleteMultipartOutcome, String> {
    let mut parser = CompleteMultipartStreamParser::new();
    parser.feed(body)?;
    parser.finish()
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

#[inline]
fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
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
                bytes.get(i + 1).copied().and_then(decode_hex_nibble),
                bytes.get(i + 2).copied().and_then(decode_hex_nibble),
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
                bytes.get(i + 1).copied().and_then(decode_hex_nibble),
                bytes.get(i + 2).copied().and_then(decode_hex_nibble),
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
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        if dt.timestamp_subsec_nanos() >= 1_000_000_000 {
            return Ok(dt.timestamp() * 1000 + 999);
        }
        return Ok(dt.timestamp_millis());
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

#[derive(Default)]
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

impl ActiveObject {
    #[inline]
    fn reset(&mut self, key_start: usize) {
        self.has_key = false;
        self.key_start = key_start;
        self.size = 0;
        self.last_modified = 0;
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
            ObjectPage::with_summary_capacity(cap, key_bytes)
        } else {
            ObjectPage::with_capacity(cap, key_bytes)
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
        })
    }
}

impl XmlSink for ListV2Sink {
    fn on_start(&mut self, depth: usize, name: &[u8]) -> Result<bool, String> {
        match depth {
            1 => {
                if name != b"ListBucketResult" {
                    return Err(format!(
                        "unexpected root element <{}> for ListObjectsV2",
                        String::from_utf8_lossy(name)
                    ));
                }
                Ok(false)
            }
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
            if name != b"ListBucketResult" {
                return Err(format!(
                    "unexpected empty root element <{}/> for ListObjectsV2",
                    String::from_utf8_lossy(name)
                ));
            }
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
                self.active.last_modified = epoch_millis_u64(ms) as i64;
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
                            && self.objects.key(n - 1) <= self.objects.key(n - 2)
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
                        self.active.last_modified = epoch_millis_u64(ms) as i64;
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

#[derive(Default)]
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

impl ActiveVersion {
    #[inline]
    fn reset(&mut self) {
        self.has_key = false;
        self.size = 0;
        self.last_modified = 0;
        self.raw_ms = 0;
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
    active: ActiveVersion,
    date_cache: DateCache,
    scratch: String,
    key_scratch: String,
    version_id_scratch: String,
}

impl ListVersionsSink {
    fn new(cap: usize) -> Self {
        let mut versions = ObjectPage::with_capacity(cap, cap * 48);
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
        })
    }
}

impl XmlSink for ListVersionsSink {
    fn on_start(&mut self, depth: usize, name: &[u8]) -> Result<bool, String> {
        match depth {
            1 => {
                if name != b"ListVersionsResult" {
                    return Err(format!(
                        "unexpected root element <{}> for ListObjectVersions",
                        String::from_utf8_lossy(name)
                    ));
                }
                Ok(false)
            }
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
            if name != b"ListVersionsResult" {
                return Err(format!(
                    "unexpected empty root element <{}/> for ListObjectVersions",
                    String::from_utf8_lossy(name)
                ));
            }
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
                self.active.last_modified = epoch_millis_u64(ms) as i64;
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
                        self.active.last_modified = epoch_millis_u64(ms) as i64;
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

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_v2_chunks(xml: &[u8], chunk_size: usize) -> ListV2Page {
        let mut p = ListV2StreamParser::new(false, Some(100));
        for ch in xml.chunks(chunk_size) {
            p.feed(ch).unwrap();
        }
        p.finish().unwrap()
    }

    fn parse_versions_chunks(xml: &[u8], chunk_size: usize) -> ListVersionsPage {
        let mut p = ListVersionsStreamParser::new(Some(100));
        for ch in xml.chunks(chunk_size) {
            p.feed(ch).unwrap();
        }
        p.finish().unwrap()
    }

    #[test]
    fn chunk_boundary_invariance_with_namespaces_comments_cdata_and_unicode() {
        let xml = concat!(
            "\u{FEFF}<?xml version=\"1.0\" encoding=\"UTF-8\"?>",
            "<!-- leading comment -->",
            "<s3:ListBucketResult xmlns:s3=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
            "<s3:Name>bucket</s3:Name>",
            "<s3:EncodingType>url</s3:EncodingType>",
            "<s3:KeyCount>3</s3:KeyCount>",
            "<s3:IsTruncated>true</s3:IsTruncated>",
            "<s3:NextContinuationToken>tok+1%2F&amp;x</s3:NextContinuationToken>",
            "<s3:Contents attr=\"x>y\">",
            "<s3:Key xml:space=\"preserve\">a+b%20%E6%97%A5&amp;c</s3:Key>",
            "<s3:LastModified>2026-05-17T01:02:03.456Z</s3:LastModified>",
            "<s3:ETag>&quot;0123456789abcdef0123456789abcdef-4&quot;</s3:ETag>",
            "<s3:Size>42</s3:Size>",
            "<s3:StorageClass>GLACIER</s3:StorageClass>",
            "<s3:ChecksumAlgorithm>CRC64NVME</s3:ChecksumAlgorithm>",
            "<s3:Owner><s3:ID>1</s3:ID><s3:DisplayName>u</s3:DisplayName></s3:Owner>",
            "</s3:Contents>",
            "<!-- middle comment -->",
            "<s3:Contents>",
            "<s3:Key><![CDATA[dir/cdata&raw]]>+%21</s3:Key>",
            "<s3:LastModified>1969-12-31T23:59:59Z</s3:LastModified>",
            "<s3:ETag>\"vendor-non-md5\"</s3:ETag>",
            "<s3:Size>0</s3:Size>",
            "<s3:StorageClass/>",
            "</s3:Contents>",
            "<s3:CommonPrefixes><s3:Prefix>sub+dir/</s3:Prefix></s3:CommonPrefixes>",
            "</s3:ListBucketResult>"
        );

        let full = parse_v2_chunks(xml.as_bytes(), xml.len());
        assert!(full.is_truncated);
        assert_eq!(full.next_continuation_token.as_deref(), Some("tok+1%2F&x"));
        assert_eq!(full.key_count, Some(3));
        assert_eq!(full.common_prefixes, vec!["sub dir/"]);
        assert_eq!(full.objects.len(), 2);
        assert_eq!(full.objects.key(0), "a b 日&c");
        assert_eq!(full.objects.size(0), 42);
        assert_eq!(full.objects.etag_parts_at(0), 4);
        assert_eq!(
            full.objects.storage_class_name_at(0).as_deref(),
            Some("GLACIER")
        );
        assert_eq!(full.objects.key(1), "dir/cdata&raw !");
        assert_eq!(full.objects.etag_other_at(1), Some("vendor-non-md5"));
        assert_eq!(full.objects.last_modified_millis(1), 0); // pre-1970 clamped

        // Verify byte-for-byte identical result at every pathological chunk size.
        for chunk_size in [1, 2, 3, 5, 7, 13, 19, 64] {
            let streamed = parse_v2_chunks(xml.as_bytes(), chunk_size);
            assert_eq!(
                streamed.is_truncated, full.is_truncated,
                "chunk={chunk_size}"
            );
            assert_eq!(
                streamed.next_continuation_token, full.next_continuation_token,
                "chunk={chunk_size}"
            );
            assert_eq!(
                streamed.common_prefixes, full.common_prefixes,
                "chunk={chunk_size}"
            );
            assert_eq!(
                streamed.objects.len(),
                full.objects.len(),
                "chunk={chunk_size}"
            );
            for i in 0..full.objects.len() {
                assert_eq!(
                    streamed.objects.key(i),
                    full.objects.key(i),
                    "chunk={chunk_size} row={i}"
                );
                assert_eq!(
                    streamed.objects.size(i),
                    full.objects.size(i),
                    "chunk={chunk_size} row={i}"
                );
                assert_eq!(
                    streamed.objects.etag_md5_at(i),
                    full.objects.etag_md5_at(i),
                    "chunk={chunk_size} row={i}"
                );
                assert_eq!(
                    streamed.objects.etag_other_at(i),
                    full.objects.etag_other_at(i),
                    "chunk={chunk_size} row={i}"
                );
            }
        }
    }

    #[test]
    fn versions_chunk_boundary_invariance_and_error_xml() {
        let xml = concat!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>",
            "<ListVersionsResult>",
            "<EncodingType>url</EncodingType>",
            "<IsTruncated>true</IsTruncated>",
            "<NextKeyMarker>k+1</NextKeyMarker>",
            "<NextVersionIdMarker>v1</NextVersionIdMarker>",
            "<Version><Key>k+1</Key><VersionId>v2</VersionId><IsLatest>true</IsLatest>",
            "<LastModified>2026-01-01T00:00:00Z</LastModified>",
            "<ETag>&quot;0123456789abcdef0123456789abcdef&quot;</ETag><Size>9</Size>",
            "<StorageClass>STANDARD</StorageClass></Version>",
            "<DeleteMarker><Key>k+2</Key><VersionId>dm1</VersionId><IsLatest>false</IsLatest>",
            "<LastModified>1965-01-01T00:00:00Z</LastModified></DeleteMarker>",
            "</ListVersionsResult>"
        );
        let full = parse_versions_chunks(xml.as_bytes(), xml.len());
        assert!(full.is_truncated);
        assert_eq!(full.next_key_marker.as_deref(), Some("k 1"));
        assert_eq!(full.next_version_id_marker.as_deref(), Some("v1"));
        assert_eq!(full.versions.len(), 1);
        assert_eq!(full.versions.key(0), "k 1");
        assert_eq!(full.versions.version_id_at(0), Some("v2"));
        assert!(full.versions.is_latest_at(0));
        assert_eq!(full.markers.len(), 1);
        assert_eq!(full.markers.key(0), "k 2");
        assert!(full.markers.is_delete_marker_at(0));
        assert!(full.markers_raw_ms[0] < 0);

        for chunk_size in [1, 3, 7, 17] {
            let s = parse_versions_chunks(xml.as_bytes(), chunk_size);
            assert_eq!(s.next_key_marker, full.next_key_marker);
            assert_eq!(s.versions.key(0), full.versions.key(0));
            assert_eq!(s.markers.key(0), full.markers.key(0));
            assert_eq!(s.markers_raw_ms, full.markers_raw_ms);
        }

        let err = parse_error_xml(
            b"<Error><Code>SlowDown</Code><Message>Please reduce &amp; retry</Message><RequestId>R1</RequestId><HostId>H1</HostId></Error>",
        );
        assert_eq!(err.code.as_deref(), Some("SlowDown"));
        assert_eq!(err.message.as_deref(), Some("Please reduce & retry"));
        assert_eq!(err.request_id.as_deref(), Some("R1"));
        assert_eq!(err.host_id.as_deref(), Some("H1"));

        let uid = parse_upload_id_xml(
            b"<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>up-123</UploadId></InitiateMultipartUploadResult>",
        )
        .unwrap();
        assert_eq!(uid, "up-123");
    }

    // ── Differential tests against dev-dependency aws-sdk-s3 ──

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
        fn chance(&mut self, percent: u64) -> bool {
            self.below(100) < percent
        }
        fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[self.below(items.len() as u64) as usize]
        }
    }

    type PropsView = (u8, u8, u16, u32, u64, u64, [u8; 16]);

    fn props_view(p: &crate::core::ObjectProps) -> PropsView {
        (
            p.flags,
            p.status,
            (u16::from(p.storage_class) << 8) | u16::from(p.vflags),
            p.etag_parts,
            p.last_modified,
            p.size,
            p.etag_md5,
        )
    }

    fn page_rows_view(page: &ObjectPage) -> Vec<(String, PropsView)> {
        page.iter()
            .map(|(k, p)| (k.to_string(), props_view(&p)))
            .collect()
    }

    fn other_etags(page: &ObjectPage) -> Vec<Option<String>> {
        page.iter()
            .map(|(_, p)| p.etag_other().map(str::to_string))
            .collect()
    }

    #[test]
    fn timestamps_match_sdk_parser_differential() {
        use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
        let mut samples: Vec<String> = vec![
            "2026-05-17T00:00:00.000Z".into(),
            "2026-05-17T00:00:00Z".into(),
            "2026-05-17T23:59:59.999999999Z".into(),
            "2024-02-29T12:34:56.5Z".into(),
            "2000-02-29T00:00:00Z".into(),
            "1970-01-01T00:00:00Z".into(),
            "1969-12-31T23:59:59.500Z".into(),
            "1900-01-01T00:00:00Z".into(),
            "0001-01-01T00:00:00Z".into(),
            "9999-12-31T23:59:59.999Z".into(),
            "2026-05-17T00:00:00+02:00".into(),
            "2026-05-17T00:00:00.123-07:30".into(),
            "2026-05-17t00:00:00z".into(),
            "2016-12-31T23:59:60Z".into(),
            "2026-05-17T00:00:00.1234567891Z".into(),
        ];
        let mut rng = Rng(0x5eed);
        for _ in 0..2000 {
            let frac = match rng.below(4) {
                0 => String::new(),
                1 => ".000".into(),
                2 => format!(".{}", rng.below(1_000_000)),
                _ => format!(".{:09}", rng.below(1_000_000_000)),
            };
            samples.push(format!(
                "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}{frac}Z",
                1900 + rng.below(250),
                1 + rng.below(12),
                1 + rng.below(28),
                rng.below(24),
                rng.below(60),
                rng.below(60)
            ));
        }
        let mut cache = DateCache::default();
        for s in &samples {
            let sdk = DateTime::from_str(s, DateTimeFormat::DateTimeWithOffset)
                .ok()
                .map(|d| d.to_millis().unwrap_or(0));
            let ours = parse_timestamp_millis(s, &mut cache).ok();
            assert_eq!(ours, sdk, "{s}");
        }
    }

    #[derive(Debug, Clone)]
    struct PageServer {
        pages: std::sync::Arc<Vec<(u16, String)>>,
    }

    impl aws_smithy_runtime_api::client::http::HttpClient for PageServer {
        fn http_connector(
            &self,
            _settings: &aws_smithy_runtime_api::client::http::HttpConnectorSettings,
            _components: &aws_sdk_s3::config::RuntimeComponents,
        ) -> aws_smithy_runtime_api::client::http::SharedHttpConnector {
            aws_smithy_runtime_api::client::http::SharedHttpConnector::new(self.clone())
        }
    }

    impl aws_smithy_runtime_api::client::http::HttpConnector for PageServer {
        fn call(
            &self,
            request: aws_smithy_runtime_api::client::orchestrator::HttpRequest,
        ) -> aws_smithy_runtime_api::client::http::HttpConnectorFuture {
            let uri = request.uri().to_string();
            let index: usize = uri
                .split(['?', '&'])
                .find_map(|part| {
                    part.strip_prefix("continuation-token=")
                        .or_else(|| part.strip_prefix("key-marker="))
                })
                .and_then(|n| n.parse().ok())
                .expect("page index in continuation token");
            let (status, body) = &self.pages[index];
            let sdk_body = aws_sdk_s3::primitives::SdkBody::from(body.as_bytes().to_vec());
            let response = aws_smithy_runtime_api::client::orchestrator::HttpResponse::new(
                aws_smithy_runtime_api::http::StatusCode::try_from(*status).unwrap(),
                sdk_body,
            );
            aws_smithy_runtime_api::client::http::HttpConnectorFuture::ready(Ok(response))
        }
    }

    fn sdk_test_client(pages: Vec<(u16, String)>) -> aws_sdk_s3::Client {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                "AKIDTEST", "secret", None, None, "test",
            ))
            .endpoint_url("http://127.0.0.1:9")
            .force_path_style(true)
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .http_client(PageServer {
                pages: std::sync::Arc::new(pages),
            })
            .build();
        aws_sdk_s3::Client::from_conf(config)
    }

    const KEY_CHARS: &[char] = &[
        'a', 'b', 'z', 'A', 'Z', '0', '9', '/', '/', '-', '_', '.', ' ', '=', '+', '%', '&', '<',
        '>', '"', '\'', ';', '#', 'é', 'ß', '中', '日', '🍕', '\u{1}', '\u{1f}', '\u{7f}', '\t',
        '\n', '\r', '\u{a0}', '\u{fffd}',
    ];

    fn escape_key_char(rng: &mut Rng, c: char, out: &mut String) {
        let numeric = |rng: &mut Rng, out: &mut String| {
            if rng.chance(50) {
                out.push_str(&format!("&#{};", c as u32));
            } else if rng.chance(50) {
                out.push_str(&format!("&#x{:x};", c as u32));
            } else {
                out.push_str(&format!("&#x{:X};", c as u32));
            }
        };
        match c {
            '&' => match rng.below(3) {
                0 => out.push_str("&amp;"),
                _ => numeric(rng, out),
            },
            '<' => match rng.below(3) {
                0 => out.push_str("&lt;"),
                _ => numeric(rng, out),
            },
            '>' if rng.chance(50) => out.push_str("&gt;"),
            '"' if rng.chance(50) => out.push_str("&quot;"),
            '\'' if rng.chance(50) => out.push_str("&apos;"),
            c if (c as u32) < 0x20 && !matches!(c, '\t' | '\n' | '\r') => numeric(rng, out),
            _ if rng.chance(8) => numeric(rng, out),
            c => out.push(c),
        }
    }

    fn gen_key(rng: &mut Rng) -> String {
        let len = if rng.chance(2) { 0 } else { 1 + rng.below(40) };
        let mut xml = String::new();
        for _ in 0..len {
            let c = *rng.pick(KEY_CHARS);
            escape_key_char(rng, c, &mut xml);
        }
        xml
    }

    fn gen_hex(rng: &mut Rng, len: usize) -> String {
        let digits = if rng.chance(20) {
            "0123456789ABCDEF"
        } else {
            "0123456789abcdef"
        };
        (0..len)
            .map(|_| digits.as_bytes()[rng.below(16) as usize] as char)
            .collect()
    }

    fn gen_etag(rng: &mut Rng) -> Option<String> {
        let hex = gen_hex(rng, 32);
        Some(match rng.below(12) {
            0 => return None,
            1 => format!("\"{hex}\""),
            2 => format!("&quot;{hex}-{}&quot;", 1 + rng.below(10_000)),
            3 => format!("&#34;{hex}&#x22;"),
            4 => format!("&quot;{}g&quot;", &hex[..31]),
            5 => format!("&quot;{hex}-x&quot;"),
            6 => format!("&quot;{hex}-&quot;"),
            7 => String::new(),
            8 => format!("\"é{}\"", &hex[..30]),
            _ => format!("&quot;{hex}&quot;"),
        })
    }

    fn gen_timestamp(rng: &mut Rng) -> Option<String> {
        let frac = match rng.below(5) {
            0 => String::new(),
            1 => ".000".into(),
            2 => format!(".{}", rng.below(10)),
            3 => format!(".{:06}", rng.below(1_000_000)),
            _ => format!(".{:09}", rng.below(1_000_000_000)),
        };
        let base = format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}{frac}",
            1960 + rng.below(80),
            1 + rng.below(12),
            1 + rng.below(28),
            rng.below(24),
            rng.below(60),
            rng.below(60)
        );
        Some(match rng.below(20) {
            0 => return None,
            1 => format!("{base}+05:30"),
            2 => format!("{base}-08:00"),
            3 => base.replace('T', "t") + "z",
            4 => "2016-12-31T23:59:60Z".into(),
            _ => format!("{base}Z"),
        })
    }

    fn gen_size(rng: &mut Rng) -> Option<String> {
        Some(match rng.below(20) {
            0 => return None,
            1 => format!("+{}", rng.below(1000)),
            2 => format!("-{}", rng.below(1000)),
            3 => format!("{:05}", rng.below(1000)),
            4 => (i64::MAX).to_string(),
            _ => (rng.next() >> (1 + rng.below(63))).to_string(),
        })
    }

    fn gen_contents(rng: &mut Rng, pretty: bool) -> String {
        let mut children: Vec<String> = Vec::new();
        children.push(format!("<Key>{}</Key>", gen_key(rng)));
        if let Some(ts) = gen_timestamp(rng) {
            children.push(format!("<LastModified>{ts}</LastModified>"));
        }
        if let Some(etag) = gen_etag(rng) {
            children.push(if etag.is_empty() && rng.chance(50) {
                "<ETag/>".into()
            } else {
                format!("<ETag>{etag}</ETag>")
            });
        }
        if let Some(size) = gen_size(rng) {
            children.push(format!("<Size>{size}</Size>"));
        }
        if rng.chance(60) {
            children.push(format!(
                "<StorageClass>{}</StorageClass>",
                rng.pick(&["STANDARD", "GLACIER", "INTELLIGENT_TIERING", "X&amp;Y"])
            ));
        }
        if rng.chance(20) {
            children.push("<StorageClass/>".into());
        }
        for _ in 0..rng.below(3) {
            children.push(format!(
                "<ChecksumAlgorithm>{}</ChecksumAlgorithm>",
                rng.pick(&["CRC32", "CRC32C", "SHA1", "SHA256", "CRC64NVME"])
            ));
        }
        if rng.chance(30) {
            children.push("<ChecksumType>FULL_OBJECT</ChecksumType>".into());
        }
        if rng.chance(20) {
            children.push(format!(
                "<Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner>",
                gen_hex(rng, 16),
                gen_key(rng)
            ));
        }
        if rng.chance(15) {
            children.push(format!("<FutureField>{}</FutureField>", gen_key(rng)));
        }
        if rng.chance(10) {
            children.push("<!-- note -->".into());
        }
        for i in (1..children.len()).rev() {
            let j = rng.below(i as u64 + 1) as usize;
            children.swap(i, j);
        }
        let sep = if pretty { "\n    " } else { "" };
        let mut xml = String::from("<Contents>");
        for child in children {
            xml.push_str(sep);
            xml.push_str(&child);
        }
        xml.push_str(if pretty {
            "\n  </Contents>"
        } else {
            "</Contents>"
        });
        xml
    }

    fn gen_v2_page(rng: &mut Rng) -> String {
        let pretty = rng.chance(30);
        let nl = if pretty { "\n  " } else { "" };
        let mut parts: Vec<String> = Vec::new();
        for _ in 0..rng.below(25) {
            parts.push(gen_contents(rng, pretty));
        }
        for _ in 0..rng.below(4) {
            let at = rng.below(parts.len() as u64 + 1) as usize;
            parts.insert(
                at,
                format!(
                    "<CommonPrefixes><Prefix>{}/</Prefix></CommonPrefixes>",
                    gen_key(rng)
                ),
            );
        }
        let mut body = String::new();
        if rng.chance(80) {
            body.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
        }
        body.push_str(if rng.chance(80) {
            "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
        } else {
            "<ListBucketResult>"
        });
        body.push_str(&format!("{nl}<Name>bucket</Name>{nl}<Prefix></Prefix>"));
        body.push_str(&format!("{nl}<KeyCount>{}</KeyCount>", parts.len()));
        body.push_str(&format!("{nl}<MaxKeys>1000</MaxKeys>"));
        match rng.below(3) {
            0 => body.push_str(&format!("{nl}<IsTruncated>true</IsTruncated>")),
            1 => body.push_str(&format!("{nl}<IsTruncated>false</IsTruncated>")),
            _ => {}
        }
        if rng.chance(50) {
            body.push_str(&format!(
                "{nl}<NextContinuationToken>{}</NextContinuationToken>",
                gen_key(rng)
            ));
        }
        for part in parts {
            body.push_str(nl);
            body.push_str(&part);
        }
        body.push_str(if pretty {
            "\n</ListBucketResult>\n"
        } else {
            "</ListBucketResult>"
        });
        body
    }

    #[tokio::test]
    async fn list_v2_differential_against_sdk_deserializer() {
        let mut rng = Rng(0x0123_4567_89ab_cdef);
        let generated: Vec<String> = (0..600).map(|_| gen_v2_page(&mut rng)).collect();
        let client = sdk_test_client(generated.iter().map(|b| (200u16, b.clone())).collect());

        let mut rows_compared = 0usize;
        for (index, body) in generated.iter().enumerate() {
            let sdk = client
                .list_objects_v2()
                .bucket("bucket")
                .continuation_token(index.to_string())
                .send()
                .await
                .unwrap_or_else(|e| panic!("SDK rejected page {index}: {e}\n{body}"));

            // Feed through streaming parser in variable pseudo-random chunk sizes.
            let mut parser = ListV2StreamParser::new(false, Some(100));
            let bytes = body.as_bytes();
            let mut at = 0;
            let mut step = (index % 7) * 97 + 13;
            while at < bytes.len() {
                let end = (at + step).min(bytes.len());
                parser
                    .feed(&bytes[at..end])
                    .unwrap_or_else(|e| panic!("page {index} feed failed: {e}\n{body}"));
                at = end;
                step = step * 3 % 4093 + 1;
            }
            let page = parser
                .finish()
                .unwrap_or_else(|e| panic!("page {index} finish failed: {e}\n{body}"));

            let expected_rows: Vec<(String, PropsView)> = sdk
                .contents()
                .iter()
                .filter_map(|o| {
                    Some((
                        o.key()?.to_string(),
                        props_view(&crate::core::ObjectProps::from(o)),
                    ))
                })
                .collect();
            let sdk_page: ObjectPage = sdk
                .contents()
                .iter()
                .filter_map(|o| {
                    Some((
                        crate::core::ObjectKey::from(o.key()?),
                        crate::core::ObjectProps::from(o),
                    ))
                })
                .collect();

            rows_compared += expected_rows.len();
            assert_eq!(
                page_rows_view(&page.objects),
                expected_rows,
                "page {index}: {body}"
            );
            assert_eq!(
                other_etags(&page.objects),
                other_etags(&sdk_page),
                "page {index}: {body}"
            );
            assert_eq!(
                page.is_truncated,
                sdk.is_truncated().unwrap_or(false),
                "page {index}"
            );
            assert_eq!(
                page.next_continuation_token.as_deref(),
                sdk.next_continuation_token(),
                "page {index}"
            );
            assert_eq!(page.key_count, sdk.key_count(), "page {index}");
            let expected_cps: Vec<String> = sdk
                .common_prefixes()
                .iter()
                .filter_map(|cp| cp.prefix().map(str::to_string))
                .collect();
            assert_eq!(page.common_prefixes, expected_cps, "page {index}");
        }
        assert!(rows_compared > 5_000, "rows_compared={rows_compared}");
    }

    fn gen_version(rng: &mut Rng, marker: bool, pretty: bool) -> String {
        let mut children: Vec<String> = Vec::new();
        children.push(format!("<Key>{}</Key>", gen_key(rng)));
        if rng.chance(95) {
            children.push(if rng.chance(3) {
                "<VersionId/>".into()
            } else {
                format!("<VersionId>{}</VersionId>", gen_key(rng))
            });
        }
        if rng.chance(95) {
            let latest = if rng.chance(50) { "true" } else { "false" };
            children.push(format!("<IsLatest>{latest}</IsLatest>"));
        }
        if let Some(ts) = gen_timestamp(rng) {
            children.push(format!("<LastModified>{ts}</LastModified>"));
        }
        if rng.chance(20) {
            children.push(format!(
                "<Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner>",
                gen_hex(rng, 16),
                gen_key(rng)
            ));
        }
        if !marker {
            if let Some(etag) = gen_etag(rng) {
                children.push(if etag.is_empty() && rng.chance(50) {
                    "<ETag/>".into()
                } else {
                    format!("<ETag>{etag}</ETag>")
                });
            }
            if let Some(size) = gen_size(rng) {
                children.push(format!("<Size>{size}</Size>"));
            }
            if rng.chance(60) {
                children.push(format!(
                    "<StorageClass>{}</StorageClass>",
                    rng.pick(&["STANDARD", "GLACIER", "DEEP_ARCHIVE", "X&amp;Y"])
                ));
            }
        }
        if rng.chance(15) {
            children.push(format!("<FutureField>{}</FutureField>", gen_key(rng)));
        }
        for i in (1..children.len()).rev() {
            let j = rng.below(i as u64 + 1) as usize;
            children.swap(i, j);
        }
        let name = if marker { "DeleteMarker" } else { "Version" };
        let sep = if pretty { "\n    " } else { "" };
        let mut xml = format!("<{name}>");
        for child in children {
            xml.push_str(sep);
            xml.push_str(&child);
        }
        xml.push_str(&format!("{}</{name}>", if pretty { "\n  " } else { "" }));
        xml
    }

    fn gen_versions_page(rng: &mut Rng) -> String {
        let pretty = rng.chance(30);
        let nl = if pretty { "\n  " } else { "" };
        let mut body = String::new();
        if rng.chance(80) {
            body.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
        }
        body.push_str("<ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");
        body.push_str(&format!(
            "{nl}<Name>bucket</Name>{nl}<Prefix></Prefix>{nl}<KeyMarker></KeyMarker>{nl}<VersionIdMarker></VersionIdMarker>{nl}<MaxKeys>1000</MaxKeys>"
        ));
        match rng.below(3) {
            0 => body.push_str(&format!("{nl}<IsTruncated>true</IsTruncated>")),
            1 => body.push_str(&format!("{nl}<IsTruncated>false</IsTruncated>")),
            _ => {}
        }
        for _ in 0..rng.below(25) {
            let marker = rng.chance(25);
            body.push_str(nl);
            body.push_str(&gen_version(rng, marker, pretty));
        }
        if rng.chance(20) {
            body.push_str(&format!(
                "{nl}<CommonPrefixes><Prefix>{}/</Prefix></CommonPrefixes>",
                gen_key(rng)
            ));
        }
        if rng.chance(50) {
            body.push_str(&format!(
                "{nl}<NextKeyMarker>{}</NextKeyMarker>{nl}<NextVersionIdMarker>{}</NextVersionIdMarker>",
                gen_key(rng),
                gen_key(rng)
            ));
        }
        body.push_str(if pretty {
            "\n</ListVersionsResult>\n"
        } else {
            "</ListVersionsResult>"
        });
        body
    }

    #[tokio::test]
    async fn list_versions_differential_against_sdk_deserializer() {
        let mut rng = Rng(0x0fed_cba9_8765_4321);
        let generated: Vec<String> = (0..600).map(|_| gen_versions_page(&mut rng)).collect();
        let client = sdk_test_client(generated.iter().map(|b| (200u16, b.clone())).collect());

        let mut rows_compared = 0usize;
        for (index, body) in generated.iter().enumerate() {
            let sdk = client
                .list_object_versions()
                .bucket("bucket")
                .key_marker(index.to_string())
                .send()
                .await
                .unwrap_or_else(|e| panic!("SDK rejected versions page {index}: {e}\n{body}"));

            let mut parser = ListVersionsStreamParser::new(Some(100));
            let bytes = body.as_bytes();
            let mut at = 0;
            let mut step = (index % 5) * 89 + 11;
            while at < bytes.len() {
                let end = (at + step).min(bytes.len());
                parser
                    .feed(&bytes[at..end])
                    .unwrap_or_else(|e| panic!("versions page {index} feed failed: {e}\n{body}"));
                at = end;
                step = step * 3 % 4093 + 1;
            }
            let page = parser
                .finish()
                .unwrap_or_else(|e| panic!("versions page {index} finish failed: {e}\n{body}"));

            let mut expected = Vec::new();
            for v in sdk.versions() {
                let Some(key) = v.key() else { continue };
                let mut props = crate::core::ObjectProps::new_open(
                    0,
                    v.size().map_or(0, |s| s.max(0) as u64),
                    [0; 16],
                );
                if let Some(etag) = v.e_tag() {
                    props.set_etag(etag);
                }
                let ms = v
                    .last_modified()
                    .and_then(|t| t.to_millis().ok())
                    .unwrap_or(0);
                props.set_last_modified_millis(crate::core::epoch_millis_u64(ms));
                if let Some(class) = v.storage_class() {
                    props.set_storage_class(class.as_str());
                }
                props.set_version(
                    v.version_id().map(str::to_string),
                    v.is_latest() == Some(true),
                    false,
                );
                expected.push((
                    key.to_string(),
                    props_view(&props),
                    props.version_id().map(str::to_string),
                    props.etag_other().map(str::to_string),
                    ms,
                ));
            }
            for m in sdk.delete_markers() {
                let Some(key) = m.key() else { continue };
                let mut props = crate::core::ObjectProps::new_open(0, 0, [0; 16]);
                let ms = m
                    .last_modified()
                    .and_then(|t| t.to_millis().ok())
                    .unwrap_or(0);
                props.set_last_modified_millis(crate::core::epoch_millis_u64(ms));
                props.set_version(
                    m.version_id().map(str::to_string),
                    m.is_latest() == Some(true),
                    true,
                );
                expected.push((
                    key.to_string(),
                    props_view(&props),
                    props.version_id().map(str::to_string),
                    props.etag_other().map(str::to_string),
                    ms,
                ));
            }

            let actual: Vec<_> = page
                .versions
                .iter()
                .zip(page.versions_raw_ms.iter())
                .chain(page.markers.iter().zip(page.markers_raw_ms.iter()))
                .map(|((k, p), ms)| {
                    (
                        k.to_string(),
                        props_view(&p),
                        p.version_id().map(str::to_string),
                        p.etag_other().map(str::to_string),
                        *ms,
                    )
                })
                .collect();

            rows_compared += expected.len();
            assert_eq!(actual, expected, "versions page {index}: {body}");
            assert_eq!(
                page.is_truncated,
                sdk.is_truncated().unwrap_or(false),
                "page {index}"
            );
            assert_eq!(
                page.next_key_marker.as_deref(),
                sdk.next_key_marker(),
                "page {index}"
            );
            assert_eq!(
                page.next_version_id_marker.as_deref(),
                sdk.next_version_id_marker(),
                "page {index}"
            );
            assert_eq!(
                page.common_prefixes.len(),
                sdk.common_prefixes().len(),
                "page {index}"
            );
        }
        assert!(rows_compared > 5_000, "rows_compared={rows_compared}");
    }

    #[test]
    fn complete_multipart_xml_catches_namespaced_errors_and_truncated_bodies() {
        // Standard AWS S3 / compatible HTTP-200 error with xmlns attribute.
        let namespaced_err = br#"<?xml version="1.0" encoding="UTF-8"?>
<Error xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message><RequestId>req-1</RequestId></Error>"#;
        match parse_complete_multipart_xml(namespaced_err).unwrap() {
            CompleteMultipartOutcome::Error(err) => {
                assert_eq!(err.code.as_deref(), Some("InternalError"));
                assert_eq!(err.request_id.as_deref(), Some("req-1"));
            }
            CompleteMultipartOutcome::Ok => panic!("namespaced <Error> must not succeed"),
        }

        // Prefixed error root `<s3:Error>`.
        let prefixed_err = br#"<s3:Error xmlns:s3="http://s3.amazonaws.com/doc/2006-03-01/"><s3:Code>SlowDown</s3:Code><s3:Message>slow down</s3:Message></s3:Error>"#;
        match parse_complete_multipart_xml(prefixed_err).unwrap() {
            CompleteMultipartOutcome::Error(err) => {
                assert_eq!(err.code.as_deref(), Some("SlowDown"));
            }
            CompleteMultipartOutcome::Ok => panic!("prefixed <s3:Error> must not succeed"),
        }

        // Empty / whitespace-only or truncated 200 body must return Err.
        assert!(parse_complete_multipart_xml(b"   \n\t  ").is_err());
        assert!(
            parse_complete_multipart_xml(b"<CompleteMultipartUploadResult><ETag>\"abc\"").is_err()
        );
        assert!(parse_complete_multipart_xml(b"<UnexpectedRoot/>").is_err());

        // Valid CompleteMultipartUploadResult (with leading whitespace heartbeat).
        let ok_body = b"   \n<CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Location>https://example/b/k</Location><Bucket>b</Bucket><Key>k</Key><ETag>\"abc-2\"</ETag></CompleteMultipartUploadResult>";
        assert!(matches!(
            parse_complete_multipart_xml(ok_body).unwrap(),
            CompleteMultipartOutcome::Ok
        ));
    }

    #[test]
    fn all_zero_md5_etag_is_preserved_distinct_from_missing_etag() {
        let xml = br#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>b</Name>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>zero-md5</Key>
    <LastModified>2026-01-01T00:00:00.000Z</LastModified>
    <ETag>&quot;00000000000000000000000000000000&quot;</ETag>
    <Size>12</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
  <Contents>
    <Key>no-etag</Key>
    <LastModified>2026-01-01T00:00:00.000Z</LastModified>
    <Size>12</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
</ListBucketResult>"#;
        let mut parser = ListV2StreamParser::new(false, None);
        parser.feed(xml).unwrap();
        let page = parser.finish().unwrap();
        assert_eq!(page.objects.len(), 2);
        // Row 0 has valid all-zero single-part MD5 ETag (recorded in zero_md5_rows, NOT etag_other).
        let mut buf = [0u8; 43];
        assert!(page.objects.is_zero_md5_at(0));
        assert!(page.objects.etag_other_at(0).is_none());
        assert_eq!(
            page.objects.props_at(0).etag_text(&mut buf),
            Some("00000000000000000000000000000000")
        );
        // Row 1 has no ETag at all.
        assert!(!page.objects.is_zero_md5_at(1));
        assert!(page.objects.etag_other_at(1).is_none());
        assert_eq!(page.objects.props_at(1).etag_text(&mut buf), None);
    }

    #[test]
    fn self_closing_unexpected_root_elements_are_rejected() {
        let mut v2 = ListV2StreamParser::new(false, Some(10));
        assert!(v2.feed(b"<UnexpectedRoot/>").is_err());

        let mut ver = ListVersionsStreamParser::new(Some(10));
        assert!(ver.feed(b"<UnexpectedRoot/>").is_err());

        assert!(parse_upload_id_xml(b"<UnexpectedRoot/>").is_err());
        assert!(parse_complete_multipart_xml(b"<UnexpectedRoot/>").is_err());

        let mut ok_v2 = ListV2StreamParser::new(false, Some(10));
        ok_v2.feed(b"<ListBucketResult/>").unwrap();
        assert!(ok_v2.finish().unwrap().objects.is_empty());
    }

    #[test]
    fn complete_multipart_stream_tolerates_post_declaration_keepalive_ws_and_rejects_root_garbage()
    {
        let mut p = CompleteMultipartStreamParser::new();
        p.feed(b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n")
            .unwrap();
        let spaces = vec![b' '; 8192];
        for _ in 0..16 {
            p.feed(&spaces).unwrap();
        }
        p.feed(
            b"<CompleteMultipartUploadResult><ETag>\"ok\"</ETag></CompleteMultipartUploadResult>",
        )
        .unwrap();
        assert!(matches!(p.finish().unwrap(), CompleteMultipartOutcome::Ok));

        // Non-whitespace garbage outside the root element (depth == 0) must fail.
        assert!(parse_complete_multipart_xml(b"garbage<CompleteMultipartUploadResult/>").is_err());
        assert!(
            parse_complete_multipart_xml(b"<CompleteMultipartUploadResult/>HTTP/1.1 500").is_err()
        );
        let mut v2 = ListV2StreamParser::new(false, Some(10));
        assert!(v2.feed(b"garbage<ListBucketResult/>").is_err());
    }

    #[test]
    fn rejects_multiple_root_xml_elements() {
        assert!(
            parse_complete_multipart_xml(
                b"<CompleteMultipartUploadResult/><Error><Code>InternalError</Code></Error>"
            )
            .is_err()
        );
        let mut v2 = ListV2StreamParser::new(false, Some(10));
        assert!(
            v2.feed(b"<ListBucketResult/><ListBucketResult/>")
                .and_then(|_| v2.finish().map(|_| ()))
                .is_err()
        );
    }

    #[test]
    fn xml_char_refs_reject_plus_and_minus_signs() {
        for bad in [
            b"<ListBucketResult><Contents><Key>&#+65;</Key></Contents></ListBucketResult>"
                .as_slice(),
            b"<ListBucketResult><Contents><Key>&#x+41;</Key></Contents></ListBucketResult>",
            b"<ListBucketResult><Contents><Key>&#-65;</Key></Contents></ListBucketResult>",
            b"<ListBucketResult><Contents><Key>&#x-41;</Key></Contents></ListBucketResult>",
        ] {
            let mut p = ListV2StreamParser::new(false, Some(10));
            assert!(
                p.feed(bad).and_then(|_| p.finish().map(|_| ())).is_err(),
                "signed char ref must fail: {:?}",
                String::from_utf8_lossy(bad)
            );
        }
        let mut ok = ListV2StreamParser::new(false, Some(10));
        ok.feed(
            b"<ListBucketResult><Contents><Key>&#65;&#x42;</Key></Contents></ListBucketResult>",
        )
        .unwrap();
        let page = ok.finish().unwrap();
        assert_eq!(page.objects.key(0), "AB");
    }

    fn splitmix64(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn oracle_seeds(default: usize) -> usize {
        std::env::var("S3TL_ORACLE_SEEDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|&n| n > 0)
            .unwrap_or(default)
    }

    fn assert_pages_equal(a: &ObjectPage, b: &ObjectPage, ctx: &str) {
        assert_eq!(a.len(), b.len(), "{ctx}: len");
        for i in 0..a.len() {
            assert_eq!(a.key(i), b.key(i), "{ctx}: key[{i}]");
            assert_eq!(a.size(i), b.size(i), "{ctx}: size[{i}]");
            assert_eq!(
                a.last_modified_millis(i),
                b.last_modified_millis(i),
                "{ctx}: lm[{i}]"
            );
            assert_eq!(a.etag_md5_at(i), b.etag_md5_at(i), "{ctx}: md5[{i}]");
            assert_eq!(a.etag_parts_at(i), b.etag_parts_at(i), "{ctx}: parts[{i}]");
            assert_eq!(
                a.has_etag_md5_at(i),
                b.has_etag_md5_at(i),
                "{ctx}: has_md5[{i}]"
            );
            assert_eq!(a.etag_other_at(i), b.etag_other_at(i), "{ctx}: other[{i}]");
            assert_eq!(
                a.storage_class_at(i),
                b.storage_class_at(i),
                "{ctx}: sc[{i}]"
            );
            assert_eq!(a.version_id_at(i), b.version_id_at(i), "{ctx}: vid[{i}]");
            assert_eq!(a.is_latest_at(i), b.is_latest_at(i), "{ctx}: latest[{i}]");
            assert_eq!(
                a.is_delete_marker_at(i),
                b.is_delete_marker_at(i),
                "{ctx}: dm[{i}]"
            );
        }
    }

    fn feed_random_chunks(
        xml: &[u8],
        rng: &mut u64,
        mut feed_fn: impl FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut off = 0usize;
        while off < xml.len() {
            let step = match splitmix64(rng) % 6 {
                0 => 1,
                1 => 2,
                2 => 3,
                3 => 7,
                4 => 35,
                _ => ((splitmix64(rng) % 64) + 1) as usize,
            };
            let end = (off + step).min(xml.len());
            feed_fn(&xml[off..end])?;
            off = end;
        }
        Ok(())
    }

    /// Oracle 1: Chunk-Split Invariance & Bounded-Work Oracle across ListV2,
    /// ListVersions, and CompleteMultipartUpload parsers.
    #[test]
    fn oracle1_streaming_xml_chunk_split_invariance_and_bounded_work() {
        let seeds = oracle_seeds(24);
        let long_dec_a = format!("&#{}65;", "0".repeat(40));
        let long_hex_b = format!("&#x{}42;", "0".repeat(38));

        for seed in 0..seeds {
            let mut rng =
                0x584D_4C31_0000_0001u64 ^ (seed as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let url_enc = seed % 2 == 0;
            let n_items = (splitmix64(&mut rng) % 6 + 2) as usize;

            // 1) Randomized ListBucketResult
            let mut v2_xml = String::from(
                "\u{FEFF}<?xml version=\"1.0\" encoding=\"UTF-8\"?><!-- lead - dash --><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
            );
            if url_enc {
                v2_xml.push_str("<EncodingType>url</EncodingType>");
            }
            v2_xml.push_str("<IsTruncated>true</IsTruncated><NextContinuationToken>tok&amp;1</NextContinuationToken>");
            for i in 0..n_items {
                let kind = splitmix64(&mut rng) % 5;
                v2_xml.push_str("<!-- mid -->");
                v2_xml.push_str("<Contents attr=\"a>b\">");
                let key_xml = match kind {
                    0 => format!("<![CDATA[dir/中文-🚀-{seed}-{i}]]>{long_dec_a}&amp;{long_hex_b}"),
                    1 => format!("p/{seed}/&lt;{i}&gt;+{long_dec_a}<![CDATA[&raw]]>"),
                    2 => format!("k/{seed}/%E6%97%A5+%21/{i}"),
                    3 => format!("<![CDATA[a]]><![CDATA[b]]>{long_hex_b}"),
                    _ => format!("plain/{seed}/{i}&apos;&quot;"),
                };
                v2_xml.push_str(&format!("<Key>{key_xml}</Key>"));
                v2_xml.push_str(&format!("<Size>{}</Size>", splitmix64(&mut rng) % 100_000));
                v2_xml.push_str("<LastModified>2026-05-17T01:02:03.456Z</LastModified>");
                match kind {
                    0 => {
                        v2_xml.push_str("<ETag>\"d41d8cd98f00b204e9800998ecf8427e\"</ETag><ETag/>")
                    }
                    1 => v2_xml
                        .push_str("<ETag>&quot;0123456789abcdef0123456789abcdef-3&quot;</ETag>"),
                    2 => v2_xml.push_str("<ETag>\"00000000000000000000000000000000\"</ETag>"),
                    3 => v2_xml.push_str("<ETag>\"opaque-etag\"</ETag>"),
                    _ => v2_xml.push_str("<ETag/>"),
                }
                v2_xml.push_str("<StorageClass>STANDARD</StorageClass>");
                v2_xml.push_str("</Contents>");
            }
            v2_xml.push_str("<?pi data ?><CommonPrefixes><Prefix>sub+dir/</Prefix></CommonPrefixes></ListBucketResult>");
            let v2_bytes = v2_xml.as_bytes();
            let full_v2 = parse_v2_chunks(v2_bytes, v2_bytes.len());
            // Verify repeated <ETag> + <ETag/> left zeroed MD5 and absent ETag!
            for i in 0..full_v2.objects.len() {
                if !full_v2.objects.has_etag_md5_at(i) {
                    assert_eq!(full_v2.objects.etag_md5_at(i), &[0u8; 16]);
                }
            }
            // Random chunking + 1-byte chunking (on first 4 seeds) must be 100% identical.
            let mut p_rand = ListV2StreamParser::new(false, Some(16));
            feed_random_chunks(v2_bytes, &mut rng, |ch| p_rand.feed(ch)).unwrap();
            let streamed_v2 = p_rand.finish().unwrap();
            assert_pages_equal(&full_v2.objects, &streamed_v2.objects, "v2 random");
            assert_eq!(full_v2.common_prefixes, streamed_v2.common_prefixes);
            assert_eq!(
                full_v2.next_continuation_token,
                streamed_v2.next_continuation_token
            );
            if seed < 4 {
                let b1 = parse_v2_chunks(v2_bytes, 1);
                assert_pages_equal(&full_v2.objects, &b1.objects, "v2 1-byte");
            }

            // 2) Randomized ListVersionsResult (including repeated <ETag> + <ETag/> & <IsLatest/>)
            let mut ver_xml = String::from(
                "<?xml version=\"1.0\"?><ListVersionsResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>",
            );
            for i in 0..n_items {
                ver_xml.push_str("<Version>");
                ver_xml.push_str(&format!(
                    "<Key><![CDATA[v/{seed}/]]>{long_dec_a}%E4%B8%AD-{i}</Key>"
                ));
                ver_xml.push_str(&format!("<VersionId>vid-{seed}-{i}</VersionId>"));
                if i % 2 == 0 {
                    ver_xml.push_str("<IsLatest>true</IsLatest><IsLatest/>");
                    ver_xml.push_str("<ETag>\"d41d8cd98f00b204e9800998ecf8427e\"</ETag><ETag/>");
                } else {
                    ver_xml.push_str("<IsLatest>true</IsLatest>");
                    ver_xml.push_str("<ETag>\"0123456789abcdef0123456789abcdef\"</ETag>");
                }
                ver_xml.push_str("<LastModified>2026-05-17T01:02:03.000Z</LastModified>");
                ver_xml.push_str("<Size>123</Size></Version>");
            }
            ver_xml.push_str("</ListVersionsResult>");
            let ver_bytes = ver_xml.as_bytes();
            let full_ver = parse_versions_chunks(ver_bytes, ver_bytes.len());
            for i in 0..full_ver.versions.len() {
                if i % 2 == 0 {
                    assert!(!full_ver.versions.has_etag_md5_at(i));
                    assert_eq!(full_ver.versions.etag_md5_at(i), &[0u8; 16]);
                    assert!(!full_ver.versions.is_latest_at(i));
                } else {
                    assert!(full_ver.versions.has_etag_md5_at(i));
                    assert!(full_ver.versions.is_latest_at(i));
                }
            }
            let mut pv_rand = ListVersionsStreamParser::new(Some(16));
            feed_random_chunks(ver_bytes, &mut rng, |ch| pv_rand.feed(ch)).unwrap();
            let streamed_ver = pv_rand.finish().unwrap();
            assert_pages_equal(&full_ver.versions, &streamed_ver.versions, "ver random");
            if seed < 4 {
                let b1 = parse_versions_chunks(ver_bytes, 1);
                assert_pages_equal(&full_ver.versions, &b1.versions, "ver 1-byte");
            }

            // 3) CompleteMultipartUploadResult with leading & post-prolog keepalive whitespace
            let is_err = seed % 3 == 0;
            let ws = " \n\t ".repeat(64);
            let cmp_xml = if is_err {
                format!(
                    "{ws}<?xml version=\"1.0\"?>{ws}<Error><Code>InternalError</Code><Message><![CDATA[msg-]]>{long_dec_a}</Message></Error>{ws}"
                )
            } else {
                format!(
                    "{ws}<?xml version=\"1.0\"?>{ws}<CompleteMultipartUploadResult><ETag>\"abc\"</ETag></CompleteMultipartUploadResult>{ws}"
                )
            };
            let full_cmp = parse_complete_multipart_xml(cmp_xml.as_bytes()).unwrap();
            let mut pc = CompleteMultipartStreamParser::new();
            feed_random_chunks(cmp_xml.as_bytes(), &mut rng, |ch| pc.feed(ch)).unwrap();
            assert_eq!(pc.finish().unwrap(), full_cmp);
        }

        // 4) Bounded-memory & O(N) linear work on adversarial unclosed/oversized streams:
        //    (a) 1 MiB unclosed comment/CDATA/PI fed in 4 KiB chunks stays O(1) carry & errors at EOF.
        let chunk_4k = vec![b'a'; 4096];
        for (open, label) in [
            (b"<ListBucketResult><!-- ".as_slice(), "comment"),
            (b"<ListBucketResult><?pi ".as_slice(), "pi"),
            (
                b"<ListBucketResult><Ignored><![CDATA[".as_slice(),
                "uncollected_cdata",
            ),
        ] {
            let mut p = ListV2StreamParser::new(false, Some(4));
            p.feed(open).unwrap();
            for _ in 0..256 {
                p.feed(&chunk_4k).unwrap();
                assert!(
                    p.xml.carry.len() <= 8,
                    "{label}: carry must stay O(1), got {}",
                    p.xml.carry.len()
                );
            }
            assert!(p.finish().is_err(), "{label}: unclosed construct must fail");
        }
        //    (b) Unclosed <StartTag ... and </EndTag ... exceeding MAX_XML_CARRY_BYTES fail cleanly.
        {
            let mut p = ListV2StreamParser::new(false, Some(4));
            p.feed(b"<ListBucketResult attr=\"").unwrap();
            let mut failed = false;
            for _ in 0..100 {
                if p.feed(&chunk_4k).is_err() {
                    failed = true;
                    break;
                }
            }
            assert!(failed, "oversized unclosed start tag must fail bounded");
        }
        {
            let mut p = ListV2StreamParser::new(false, Some(4));
            p.feed(b"<ListBucketResult></ListBucketResult").unwrap();
            let spaces = vec![b' '; 4096];
            let mut failed = false;
            for _ in 0..100 {
                if p.feed(&spaces).is_err() {
                    failed = true;
                    break;
                }
            }
            assert!(failed, "oversized unclosed closing tag must fail bounded");
        }
        //    (c) Oversized collected leaf text (including unterminated `&...`) fails cleanly.
        {
            let mut p = ListV2StreamParser::new(false, Some(4));
            p.feed(b"<ListBucketResult><Contents><Key>&").unwrap();
            let mut failed = false;
            for _ in 0..100 {
                if p.feed(&chunk_4k).is_err() {
                    failed = true;
                    break;
                }
            }
            assert!(failed, "oversized leaf text must fail bounded");
        }
        //    (d) Deep nesting > MAX_XML_DEPTH fails cleanly.
        {
            let mut p = ListV2StreamParser::new(false, Some(4));
            let mut deep = String::new();
            for i in 0..=MAX_XML_DEPTH {
                deep.push_str(&format!("<n{i}>"));
            }
            assert!(p.feed(deep.as_bytes()).is_err());
        }
        //    (e) CompleteMultipartStreamParser exact chunk-split-invariant accounting:
        //        - >256 KiB depth-0 keepalive whitespace MUST pass even when preceded by
        //          split BOM, split 1-byte space, split `<?xml ...?>`, split `<!-- ... -->`,
        //          split `<` carry, or trailing after `</CompleteMultipartUploadResult>`.
        //        - Single-chunk leading-space bypass, repeated depth-0 comments/PIs, and
        //          exact `MAX_COMPLETE_MULTIPART_XML_BYTES` vs `+1` MUST be chunk-split invariant.
        {
            let ws_300k = vec![b' '; 300 * 1024];
            let cases: Vec<(&str, Vec<&[u8]>)> = vec![
                (
                    "split BOM + 300k ws",
                    vec![
                        &b"\xEF"[..],
                        &b"\xBB\xBF"[..],
                        &ws_300k,
                        b"<CompleteMultipartUploadResult/>",
                    ],
                ),
                (
                    "1B leading space + 300k ws",
                    vec![
                        &b" "[..],
                        &b" "[..],
                        &ws_300k,
                        b"<CompleteMultipartUploadResult/>",
                    ],
                ),
                (
                    "split <?xml?> + 300k ws",
                    vec![
                        b"<?xml version=\"1.0\"",
                        b" encoding=\"UTF-8\"?>",
                        &ws_300k,
                        b"<CompleteMultipartUploadResult/>",
                    ],
                ),
                (
                    "split comment + 300k ws",
                    vec![
                        b"<!-- keepalive",
                        b" ok -->",
                        &ws_300k,
                        b"<CompleteMultipartUploadResult/>",
                    ],
                ),
                (
                    "split '<' carry + 300k ws",
                    vec![
                        b"   <",
                        b"?xml version=\"1.0\"?>",
                        &ws_300k,
                        b"<CompleteMultipartUploadResult/>",
                    ],
                ),
                (
                    "post-root trailing 300k ws attached to close tag",
                    vec![
                        b"<CompleteMultipartUploadResult>",
                        b"</CompleteMultipartUploadResult>",
                        &ws_300k,
                    ],
                ),
            ];
            for (label, chunks) in cases {
                let mut p = CompleteMultipartStreamParser::new();
                for ch in chunks {
                    p.feed(ch)
                        .unwrap_or_else(|e| panic!("case '{label}' failed: {e}"));
                }
                assert_eq!(p.finish().unwrap(), CompleteMultipartOutcome::Ok, "{label}");
            }

            // Randomized chunk-split invariance on BOM + XML decl + comment + >256 KiB depth-0 ws
            // both before and after the root element.
            let mut full_keepalive = Vec::with_capacity(610 * 1024);
            full_keepalive
                .extend_from_slice(b"\xEF\xBB\xBF   <?xml version=\"1.0\"?>  <!-- c --> ");
            full_keepalive.extend_from_slice(&ws_300k);
            full_keepalive.extend_from_slice(b"<CompleteMultipartUploadResult/>");
            full_keepalive.extend_from_slice(&ws_300k);
            let mut rng = 0xC0DE_5335_0001u64;
            let mut p_rand = CompleteMultipartStreamParser::new();
            feed_random_chunks(&full_keepalive, &mut rng, |ch| p_rand.feed(ch)).unwrap();
            assert_eq!(p_rand.finish().unwrap(), CompleteMultipartOutcome::Ok);
        }
        {
            let mut rng = 0xC0DE_5335_0002u64;
            // Single-chunk bypass attempts (with and without leading space) MUST fail.
            for prefix in [&b" "[..], &b""[..]] {
                let mut payload = Vec::with_capacity(300 * 1024);
                payload.extend_from_slice(prefix);
                payload.extend_from_slice(b"<CompleteMultipartUploadResult>");
                payload.resize(payload.len() + 300 * 1024, b' ');
                payload.extend_from_slice(b"</CompleteMultipartUploadResult>");
                let mut p = CompleteMultipartStreamParser::new();
                assert!(
                    p.feed(&payload).is_err(),
                    "single-chunk in-element >256 KiB payload must be rejected"
                );
            }

            // Repeated depth-0 whitespace comments & PIs MUST NOT bypass 256 KiB budget.
            for (open, close) in [(&b"<!--"[..], &b"-->"[..]), (&b"<?pi "[..], &b"?>"[..])] {
                let mut chunk = Vec::with_capacity(64 * 1024 + 16);
                chunk.extend_from_slice(open);
                chunk.resize(chunk.len() + 64 * 1024, b' ');
                chunk.extend_from_slice(close);
                let mut p = CompleteMultipartStreamParser::new();
                let mut failed = false;
                for _ in 0..6 {
                    if p.feed(&chunk).is_err() {
                        failed = true;
                        break;
                    }
                }
                assert!(failed, "repeated depth-0 comments/PIs must be bounded");
            }

            // Exact boundary: MAX_COMPLETE_MULTIPART_XML_BYTES passes under both 1-chunk and
            // random-chunk feeds; MAX_COMPLETE_MULTIPART_XML_BYTES + 1 fails under BOTH.
            let make_exact = |total_non_idle: usize| -> Vec<u8> {
                let open = b"<CompleteMultipartUploadResult>";
                let close = b"</CompleteMultipartUploadResult>";
                let inner_len = total_non_idle - open.len() - close.len();
                let mut out = Vec::with_capacity(total_non_idle + 600 * 1024);
                out.extend_from_slice(b"\xEF\xBB\xBF");
                out.resize(out.len() + 260 * 1024, b' ');
                out.extend_from_slice(open);
                out.resize(out.len() + inner_len, b' ');
                out.extend_from_slice(close);
                out.resize(out.len() + 260 * 1024, b'\n');
                out
            };
            let ok_doc = make_exact(MAX_COMPLETE_MULTIPART_XML_BYTES);
            let mut p1 = CompleteMultipartStreamParser::new();
            p1.feed(&ok_doc).unwrap();
            assert_eq!(p1.finish().unwrap(), CompleteMultipartOutcome::Ok);
            let mut p2 = CompleteMultipartStreamParser::new();
            feed_random_chunks(&ok_doc, &mut rng, |ch| p2.feed(ch)).unwrap();
            assert_eq!(p2.finish().unwrap(), CompleteMultipartOutcome::Ok);

            let over_doc = make_exact(MAX_COMPLETE_MULTIPART_XML_BYTES + 1);
            let mut p3 = CompleteMultipartStreamParser::new();
            assert!(p3.feed(&over_doc).is_err());
            let mut p4 = CompleteMultipartStreamParser::new();
            assert!(feed_random_chunks(&over_doc, &mut rng, |ch| p4.feed(ch)).is_err());
        }
    }

    #[test]
    fn list_v2_sets_page_hint_sorted_only_on_strictly_ascending_pages() {
        let sorted_xml = br#"<ListBucketResult>
            <IsTruncated>false</IsTruncated>
            <Contents><Key>a/001</Key><Size>1</Size><ETag>"d41d8cd98f00b204e9800998ecf8427e"</ETag></Contents>
            <Contents><Key>a/002</Key><Size>2</Size><ETag>"d41d8cd98f00b204e9800998ecf8427e"</ETag></Contents>
            <Contents><Key>a/003</Key><Size>3</Size><ETag>"d41d8cd98f00b204e9800998ecf8427e"</ETag></Contents>
        </ListBucketResult>"#;
        for summary in [false, true] {
            let mut p = ListV2StreamParser::new(summary, Some(16));
            p.feed(sorted_xml).unwrap();
            let page = p.finish().unwrap();
            assert_ne!(
                page.objects.page_hints & crate::core::PAGE_HINT_SORTED,
                0,
                "strictly ascending ListV2 page (summary={summary}) must set PAGE_HINT_SORTED"
            );
        }

        // Duplicate or out-of-order keys must NOT set PAGE_HINT_SORTED.
        for bad_xml in [
            br#"<ListBucketResult><IsTruncated>false</IsTruncated>
                <Contents><Key>a/002</Key><Size>1</Size></Contents>
                <Contents><Key>a/002</Key><Size>2</Size></Contents>
            </ListBucketResult>"#
                .as_slice(),
            br#"<ListBucketResult><IsTruncated>false</IsTruncated>
                <Contents><Key>a/003</Key><Size>1</Size></Contents>
                <Contents><Key>a/001</Key><Size>2</Size></Contents>
            </ListBucketResult>"#
                .as_slice(),
        ] {
            let mut p = ListV2StreamParser::new(false, Some(8));
            p.feed(bad_xml).unwrap();
            let page = p.finish().unwrap();
            assert_eq!(
                page.objects.page_hints & crate::core::PAGE_HINT_SORTED,
                0,
                "duplicate or out-of-order page must not set PAGE_HINT_SORTED"
            );
        }

        // Late <EncodingType>url</EncodingType> retroactively decodes earlier rows
        // ("a!b" < "a%20b" becomes "a!b" > "a b"): MUST suppress PAGE_HINT_SORTED!
        let late_url_xml = br#"<ListBucketResult>
            <IsTruncated>false</IsTruncated>
            <Contents><Key>a!b</Key><Size>1</Size></Contents>
            <Contents><Key>a%20b</Key><Size>2</Size></Contents>
            <EncodingType>url</EncodingType>
        </ListBucketResult>"#;
        let mut p = ListV2StreamParser::new(false, Some(8));
        p.feed(late_url_xml).unwrap();
        let page = p.finish().unwrap();
        assert_eq!(page.objects.key(0), "a!b");
        assert_eq!(page.objects.key(1), "a b");
        assert_eq!(
            page.objects.page_hints & crate::core::PAGE_HINT_SORTED,
            0,
            "retroactive URL-decoding must suppress PAGE_HINT_SORTED"
        );
    }
}
