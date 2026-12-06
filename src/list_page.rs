//! Fast path for the `<Contents>` elements of a ListObjectsV2 page.
//!
//! Profiling a large local listing put ~80% of the listing CPU in the SDK's
//! XML deserialization of ListObjectsV2: every `<Object>` is tokenized, each
//! field is copied into an owned `String`, and the engine then converts the
//! result into its own `(ObjectKey, ObjectProps)` rows.  This module does that
//! conversion straight from the response bytes.
//!
//! The flat-list loop attaches a [`FastContentsInterceptor`] to each
//! ListObjectsV2 request.  For an HTTP 200 response it wraps the body; once
//! the body is fully read, [`parse_list_page`] makes one forward pass over it,
//! builds the rows for every top-level `<Contents>` element, and hands the SDK
//! the same document with those elements cut out.  The SDK therefore still
//! parses everything else — `IsTruncated`, `NextContinuationToken`,
//! `KeyCount`, `CommonPrefixes`, and error documents — exactly as before, but
//! over a few hundred bytes instead of the whole page.  The rows go into the
//! request's own [`ParsedPageSlot`]; nothing is shared between requests.
//!
//! The parser only accepts a strict, well-formed subset of XML.  Anything
//! outside it — CDATA, comments, processing instructions (other than the XML
//! declaration), a DOCTYPE, namespace-prefixed element names, attributes on
//! anything but the root, non-UTF-8 input, characters XML forbids, an unknown
//! entity or an invalid character reference, nested markup in a field,
//! duplicate fields, a `<Contents>` without a `<Key>`, a field value the SDK
//! would reject — makes it give up on that page: the body is passed to the SDK
//! untouched, the slot stays empty, and the page takes the SDK path.  The
//! fallback is per page and automatic, so the fast path can only change how a
//! page is parsed, never what it lists.

use crate::core::ObjectPage;
use aws_sdk_s3::config::interceptors::BeforeDeserializationInterceptorContextMut;
use aws_sdk_s3::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_s3::primitives::{DateTime, DateTimeFormat, SdkBody};
use aws_smithy_runtime_api::box_error::BoxError;
use bytes::Bytes;
use memchr::{memchr, memchr2, memmem};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

/// Rows of one page, in document order.
pub(crate) type PageObjects = ObjectPage;

/// Nesting allowed below the root before the parser gives up on a page.
const MAX_DEPTH: usize = 32;

// ── Per-request hand-off ───────────────────────────────────

/// Where one request's interceptor leaves the rows it parsed.  Each request
/// gets a fresh slot, so a page can never be attributed to another request.
#[derive(Debug)]
pub(crate) struct ParsedSlot<T>(Arc<Mutex<Option<T>>>);

impl<T> Clone for ParsedSlot<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Default for ParsedSlot<T> {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(None)))
    }
}

impl<T> ParsedSlot<T> {
    /// The rows parsed from the response, or `None` when the page must be read
    /// from the SDK output (fallback, non-200 response, or no response).
    pub(crate) fn take(&self) -> Option<T> {
        self.lock().take()
    }

    fn put(&self, objects: Option<T>) {
        *self.lock() = objects;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<T>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// The slot of a ListObjectsV2 request.
pub(crate) type ParsedPageSlot = ParsedSlot<PageObjects>;

/// The slot of a ListObjectVersions request.
pub(crate) type ParsedVersionsSlot = ParsedSlot<VersionRows>;

/// How a page's bytes become rows plus the document left for the SDK.
type PageParser<T> = fn(&[u8]) -> Option<(T, Vec<u8>)>;

/// Operation-level interceptor that routes a ListObjectsV2 response body
/// through [`parse_list_page`].  Attach it with
/// `.customize().interceptor(FastContentsInterceptor::new(slot))`.
pub(crate) struct FastContentsInterceptor<T = PageObjects> {
    slot: ParsedSlot<T>,
    parse: PageParser<T>,
}

impl<T> std::fmt::Debug for FastContentsInterceptor<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FastContentsInterceptor")
    }
}

impl FastContentsInterceptor {
    pub(crate) fn new(slot: ParsedPageSlot) -> Self {
        Self {
            slot,
            parse: parse_list_page,
        }
    }

    /// Summary-only fast path (`s3tl list` without `-o`): parses only `<Key>`
    /// and `<Size>` while still validating XML syntax and stripping `<Contents>`.
    pub(crate) fn summary(slot: ParsedPageSlot) -> Self {
        Self {
            slot,
            parse: parse_list_page_summary,
        }
    }
}

impl FastContentsInterceptor<VersionRows> {
    /// The ListObjectVersions counterpart: `<Version>` and `<DeleteMarker>`
    /// elements are parsed here (see [`parse_versions_page`]).
    pub(crate) fn versions(slot: ParsedVersionsSlot) -> Self {
        Self {
            slot,
            parse: parse_versions_page,
        }
    }
}

impl<T: Send + Sync + 'static> Intercept for FastContentsInterceptor<T> {
    fn name(&self) -> &'static str {
        "S3TurboListFastContents"
    }

    fn modify_before_deserialization(
        &self,
        context: &mut BeforeDeserializationInterceptorContextMut<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        // A new attempt must never see a previous attempt's rows.
        self.slot.put(None);
        let response = context.response_mut();
        if response.status().as_u16() != 200 {
            return Ok(());
        }
        // The body is still streaming here (the SDK reads it after this hook),
        // so wrap it: the rewrite happens when the SDK reads it to the end.
        let inner = std::mem::replace(response.body_mut(), SdkBody::taken());
        *response.body_mut() = SdkBody::from_body_1_x(StripContentsBody {
            inner,
            first: None,
            rest: Vec::new(),
            slot: self.slot.clone(),
            parse: self.parse,
            done: false,
        });
        Ok(())
    }
}

/// Response body wrapper: collects the whole body, then yields either the
/// document with its `<Contents>` elements removed (rows go to the slot) or
/// the original bytes unchanged.
struct StripContentsBody<T> {
    inner: SdkBody,
    /// First data chunk, kept as-is so a single-chunk body is never copied.
    first: Option<Bytes>,
    /// Concatenation of all chunks once a second one arrives.
    rest: Vec<u8>,
    slot: ParsedSlot<T>,
    parse: PageParser<T>,
    done: bool,
}

/// Upper bound on the up-front reservation taken from a body's size hint (a
/// ListObjectsV2 page of 1,000 long keys is a few hundred KiB).
const MAX_RESERVE_HINT: usize = 16 * 1024 * 1024;

impl<T> StripContentsBody<T> {
    fn push(&mut self, chunk: Bytes) {
        if chunk.is_empty() {
            return;
        }
        match self.first.take() {
            None if self.rest.is_empty() => self.first = Some(chunk),
            None => self.rest.extend_from_slice(&chunk),
            Some(first) => {
                // The body's declared size, capped: a hostile Content-Length
                // must not turn into a multi-gigabyte allocation.
                let hint = (http_body::Body::size_hint(&self.inner).lower() as usize)
                    .min(MAX_RESERVE_HINT);
                self.rest
                    .reserve(first.len() + chunk.len() + hint.saturating_sub(chunk.len()));
                self.rest.extend_from_slice(&first);
                self.rest.extend_from_slice(&chunk);
            }
        }
    }

    fn finish(&mut self) -> Bytes {
        let original = match self.first.take() {
            Some(first) => first,
            None => Bytes::from(std::mem::take(&mut self.rest)),
        };
        match (self.parse)(&original) {
            Some((objects, stripped)) => {
                self.slot.put(Some(objects));
                Bytes::from(stripped)
            }
            None => original,
        }
    }
}

impl<T> http_body::Body for StripContentsBody<T> {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, BoxError>>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        loop {
            match http_body::Body::poll_frame(Pin::new(&mut this.inner), cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Err(err))) => return Poll::Ready(Some(Err(err))),
                Poll::Ready(Some(Ok(frame))) => {
                    // ListObjectsV2 has no trailers; anything but data is
                    // dropped, as the SDK's own body collection ignores it.
                    if let Ok(data) = frame.into_data() {
                        this.push(data);
                    }
                }
                Poll::Ready(None) => {
                    this.done = true;
                    let body = this.finish();
                    return Poll::Ready(Some(Ok(http_body::Frame::data(body))));
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.done
    }
}

// ── Field conversions (mirror `ObjectProps::from(&Object)`) ─

/// ETag text (entity-unescaped) → its MD5, part count and verbatim other
/// form, by the same rules as `ObjectProps::from(&Object)`.
/// An ETag still escaped as `&quot;<md5>&quot;`, how every S3 endpoint
/// sends it: read the inner text in place instead of unescaping. `None`
/// for any other form (`parse_etag` on the unescaped text then).
fn quoted_etag(raw: &str) -> Option<([u8; 16], u32, Option<String>)> {
    let inner = raw
        .strip_prefix("&quot;")
        .and_then(|r| r.strip_suffix("&quot;"))
        .filter(|inner| memchr(b'&', inner.as_bytes()).is_none())?;
    let (md5, parts) = crate::core::parse_etag_inner(inner.as_bytes());
    let other = (parts == 0 && md5 == [0u8; 16] && !inner.is_empty()).then(|| inner.to_string());
    Some((md5, parts, other))
}

fn parse_etag(raw: &str) -> ([u8; 16], u32, Option<String>) {
    crate::core::parse_etag(raw)
}

/// Epoch milliseconds of an RFC 3339 timestamp, as the SDK parses
/// `LastModified` (`DateTime::from_str(.., DateTimeWithOffset)`, then
/// `to_millis()`, which truncates sub-millisecond digits).  `None` where the
/// SDK would reject the value.
/// Single-slot `YYYY-MM-DD` → epoch-day-ms cache shared across all rows of one
/// listing page: objects in a page almost always share dates, skipping year /
/// month / day parsing and Hinnant's calendar arithmetic on hits.
#[derive(Default)]
struct DateCache {
    ymd: [u8; 10],
    day_ms: i64,
    valid: bool,
}

fn parse_timestamp_millis(s: &str) -> Option<i64> {
    parse_timestamp_millis_cached(s, &mut DateCache::default())
}

fn parse_timestamp_millis_cached(s: &str, cache: &mut DateCache) -> Option<i64> {
    if let Some(ms) = parse_canonical_timestamp(s.as_bytes(), cache) {
        return Some(ms);
    }
    let dt = DateTime::from_str(s, DateTimeFormat::DateTimeWithOffset).ok()?;
    Some(dt.to_millis().unwrap_or(0))
}

/// The form S3 endpoints actually send — `YYYY-MM-DDTHH:MM:SS[.f{1,9}]Z`,
/// year 1970 or later, every field in range — parsed without the SDK's
/// general RFC 3339 parser, to epoch milliseconds.  Anything else returns
/// `None` and is left to `DateTime::from_str`, so unusual input keeps the
/// SDK's exact semantics.
fn parse_canonical_timestamp(b: &[u8], cache: &mut DateCache) -> Option<i64> {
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
    let num = |range: std::ops::Range<usize>| -> Option<i64> {
        let mut value = 0i64;
        for &c in &b[range] {
            if !c.is_ascii_digit() {
                return None;
            }
            value = value * 10 + i64::from(c - b'0');
        }
        Some(value)
    };
    let hour = num(11..13)?;
    let minute = num(14..16)?;
    let second = num(17..19)?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let day_ms = if cache.valid && b[..10] == cache.ymd {
        cache.day_ms
    } else {
        let year = num(0..4)?;
        let month = num(5..7)?;
        let day = num(8..10)?;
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
        // Days from civil (proleptic Gregorian), Howard Hinnant's algorithm.
        let y = if month <= 2 { year - 1 } else { year };
        let era = y.div_euclid(400);
        let yoe = y - era * 400;
        let mp = (month + 9) % 12;
        let doy = (153 * mp + 2) / 5 + day - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        let days = era * 146_097 + doe - 719_468;
        let day_ms = days * 86_400_000;
        cache.ymd.copy_from_slice(&b[..10]);
        cache.day_ms = day_ms;
        cache.valid = true;
        day_ms
    };
    Some(day_ms + (hour * 3_600 + minute * 60 + second) * 1_000 + millis)
}

// ── XML text ───────────────────────────────────────────────

/// Append the entity-unescaped form of `s` to `out`, with exactly the rules of
/// the SDK's XML decoder (`aws_smithy_xml`): the five predefined entities,
/// `&#NN;` and `&#xHH;` references to any valid `char` (control characters
/// included), and `None` for anything else.
fn unescape_into(s: &str, out: &mut String) -> Option<()> {
    let bytes = s.as_bytes();
    let Some(first) = memchr(b'&', bytes) else {
        out.push_str(s);
        return Some(());
    };
    out.reserve(s.len());
    out.push_str(&s[..first]);
    let mut amp = first;
    loop {
        let start = amp + 1;
        let next_amp = memchr(b'&', &bytes[start..]).map(|i| start + i);
        let section = &s[start..next_amp.unwrap_or(bytes.len())];
        let semi = memchr(b';', section.as_bytes())?;
        match &section[..semi] {
            "lt" => out.push('<'),
            "gt" => out.push('>'),
            "amp" => out.push('&'),
            "quot" => out.push('"'),
            "apos" => out.push('\''),
            entity => {
                let (digits, radix) = if let Some(hex) = entity.strip_prefix("#x") {
                    (hex, 16)
                } else {
                    (entity.strip_prefix('#')?, 10)
                };
                let code = u32::from_str_radix(digits, radix).ok()?;
                out.push(char::from_u32(code)?);
            }
        }
        out.push_str(&section[semi + 1..]);
        match next_amp {
            Some(next) => amp = next,
            None => return Some(()),
        }
    }
}

/// Unescape into the reusable scratch buffer; returns the text.
fn unescape_scratch<'s>(s: &str, scratch: &'s mut String) -> Option<&'s str> {
    scratch.clear();
    unescape_into(s, scratch)?;
    Some(scratch.as_str())
}

/// Check that a text node the SDK would unescape is valid, without keeping it.
fn validate_text(s: &str, scratch: &mut String) -> Option<()> {
    if memchr(b'&', s.as_bytes()).is_some() {
        unescape_scratch(s, scratch)?;
    }
    Some(())
}

#[inline]
fn is_xml_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\r')
}

fn all_xml_space(b: &[u8]) -> bool {
    b.iter().all(|&c| is_xml_space(c))
}

/// Characters the XML tokenizer rejects anywhere in a document are C0
/// controls other than tab/LF/CR, and U+FFFE / U+FFFF.  Returns
/// `(forbidden control present, any byte >= 0x80, any ']')`; branch-free per
/// 64-byte chunk so it vectorizes.
fn scan_page(b: &[u8]) -> (bool, bool, bool) {
    let (mut ctl, mut hi, mut br) = (0u8, 0u8, 0u8);
    for chunk in b.chunks(64) {
        let (mut c1, mut h1, mut b1) = (0u8, 0u8, 0u8);
        for &c in chunk {
            let is_ws = (c == b'\t') | (c == b'\n') | (c == b'\r');
            c1 |= ((c < 0x20) & !is_ws) as u8;
            h1 |= c;
            b1 |= (c == b']') as u8;
        }
        ctl |= c1;
        hi |= h1;
        br |= b1;
    }
    (ctl != 0, hi >= 0x80, br != 0)
}

// ── Tags ───────────────────────────────────────────────────

/// End of an element name starting at `start`: ASCII `[A-Za-z_][A-Za-z0-9_.-]*`
/// followed by whitespace, `>` or `/`.  Namespace prefixes (`:`) and
/// non-ASCII names are outside the fast subset.
#[inline]
fn name_end(b: &[u8], start: usize) -> Option<usize> {
    let first = *b.get(start)?;
    if NAME_CLASS[first as usize] != NAME_START {
        return None;
    }
    let mut i = start + 1;
    while let Some(&c) = b.get(i) {
        match NAME_CLASS[c as usize] {
            NAME_START | NAME_CHAR => i += 1,
            NAME_END => return Some(i),
            _ => return None,
        }
    }
    None
}

/// Byte classes for [`name_end`]: one table load per byte instead of a chain
/// of range checks (element names are ~1/4 of a page's bytes).
const NAME_OTHER: u8 = 0;
const NAME_START: u8 = 1; // [A-Za-z_]
const NAME_CHAR: u8 = 2; // [0-9.-]
const NAME_END: u8 = 3; // XML space, '>' or '/'
const NAME_CLASS: [u8; 256] = {
    let mut t = [NAME_OTHER; 256];
    let mut c = 0;
    while c < 256 {
        let b = c as u8;
        t[c] = if b.is_ascii_alphabetic() || b == b'_' {
            NAME_START
        } else if b.is_ascii_digit() || b == b'-' || b == b'.' {
            NAME_CHAR
        } else if matches!(b, b' ' | b'\t' | b'\n' | b'\r' | b'>' | b'/') {
            NAME_END
        } else {
            NAME_OTHER
        };
        c += 1;
    }
    t
};

#[inline]
fn skip_space(b: &[u8], mut i: usize) -> usize {
    while b.get(i).is_some_and(|&c| is_xml_space(c)) {
        i += 1;
    }
    i
}

/// Start tag at `lt` (`b[lt] == '<'`) without attributes: returns
/// `(name, index after '>', self_closing)`.
#[inline]
fn open_tag(b: &[u8], lt: usize) -> Option<(&[u8], usize, bool)> {
    let end = name_end(b, lt + 1)?;
    let name = &b[lt + 1..end];
    let i = skip_space(b, end);
    match b.get(i)? {
        b'>' => Some((name, i + 1, false)),
        b'/' if b.get(i + 1) == Some(&b'>') => Some((name, i + 2, true)),
        _ => None,
    }
}

/// End tag at `lt` (`b[lt..]` starts with `</`): returns `(name, index after '>')`.
#[inline]
fn close_tag(b: &[u8], lt: usize) -> Option<(&[u8], usize)> {
    let end = name_end(b, lt + 2)?;
    let i = skip_space(b, end);
    (b.get(i) == Some(&b'>')).then(|| (&b[lt + 2..end], i + 1))
}

/// Text-only element body starting at `start` (just after the start tag of
/// `name`): returns `(text, index after the matching end tag)`.  Nested markup
/// of any kind is outside the fast subset.
#[inline]
fn leaf_text<'a>(text: &'a str, start: usize, name: &[u8]) -> Option<(&'a str, usize, bool)> {
    let b = text.as_bytes();
    // One scan finds the end of the text and whether it holds a reference.
    let mut lt = start + memchr2(b'<', b'&', &b[start..])?;
    let has_ref = b[lt] == b'&';
    if has_ref {
        lt += memchr(b'<', &b[lt..])?;
    }
    if b.get(lt + 1) != Some(&b'/') {
        return None;
    }
    // Fast path: `</name>` exactly (the name was validated by `open_tag`).
    let after_name = lt + 2 + name.len();
    if b.get(lt + 2..after_name) == Some(name) && b.get(after_name) == Some(&b'>') {
        return Some((&text[start..lt], after_name + 1, has_ref));
    }
    let (close, after) = close_tag(b, lt)?;
    (close == name).then(|| (&text[start..lt], after, has_ref))
}

// ── Page parser ────────────────────────────────────────────

/// Parse a ListObjectsV2 response body.  Returns the rows of its top-level
/// `<Contents>` elements and the document with those elements removed, or
/// `None` when the page is outside the fast subset (the caller then passes
/// the body to the SDK unchanged).
pub(crate) fn parse_list_page(body: &[u8]) -> Option<(PageObjects, Vec<u8>)> {
    parse_list_page_inner::<false>(body)
}

/// Summary-only ListObjectsV2 fast parser (`s3tl list` without `-o`): parses
/// only `<Key>` and `<Size>` while keeping XML validation and SDK fallback.
pub(crate) fn parse_list_page_summary(body: &[u8]) -> Option<(PageObjects, Vec<u8>)> {
    parse_list_page_inner::<true>(body)
}

fn parse_list_page_inner<const SUMMARY_ONLY: bool>(body: &[u8]) -> Option<(PageObjects, Vec<u8>)> {
    let est_rows = (body.len() / 256).min(1024);
    let est_key_bytes = (body.len() / 5).min(64 * 1024);
    let mut objects = ObjectPage::with_capacity(est_rows, est_key_bytes);
    let mut date_cache = DateCache::default();
    let stripped = strip_page(
        body,
        b"ListBucketResult",
        |text, name, after, top_level, self_closing, scratch| {
            if name != b"Contents" {
                return Some(None);
            }
            // The SDK treats the children of elements it does not know as
            // siblings, so a nested `<Contents>` could still be read as an
            // object.  Only top-level ones are cut out.
            if !top_level || self_closing {
                return None;
            }
            let end = parse_contents::<SUMMARY_ONLY>(
                text,
                after,
                scratch,
                &mut date_cache,
                &mut objects,
            )?;
            Some(Some(end))
        },
    )?;
    Some((objects, stripped))
}

/// What one element of a page is to [`strip_page`]'s caller: `None` gives up
/// on the page, `Some(None)` leaves the element to the SDK, `Some(Some(end))`
/// says the caller parsed it up to `end` and it is cut out.
type ElementVerdict = Option<Option<usize>>;

/// The one forward pass over a listing page shared by the fast paths: checks
/// the page is in the fast subset, and cuts out the top-level elements
/// `element` parses (given the text, the element's name, the index after its
/// start tag, whether it is a child of the root, whether it is
/// self-closing, and a scratch buffer). Returns the document left for the
/// SDK.
fn strip_page(
    body: &[u8],
    root: &[u8],
    mut element: impl FnMut(&str, &[u8], usize, bool, bool, &mut String) -> ElementVerdict,
) -> Option<Vec<u8>> {
    // One vectorized pass finds forbidden controls, whether any byte is
    // non-ASCII and whether any `]` occurs; the UTF-8 check, the U+FFFE/FFFF
    // scan and the `]]>` search then run only on pages that need them.
    let (controls, high, bracket) = scan_page(body);
    if controls {
        return None;
    }
    let text = if high {
        let text = std::str::from_utf8(body).ok()?;
        if memmem::find_iter(body, b"\xEF\xBF")
            .any(|i| matches!(body.get(i + 2), Some(0xBE | 0xBF)))
        {
            return None;
        }
        text
    } else {
        // SAFETY: every byte is < 0x80, so the page is ASCII and valid UTF-8.
        unsafe { std::str::from_utf8_unchecked(body) }
    };
    if bracket && memmem::find(body, b"]]>").is_some() {
        return None;
    }
    let b = body;

    // Prolog: an optional XML declaration, then whitespace.
    let mut pos = 0;
    if b.starts_with(b"<?xml ") {
        pos = 6 + memmem::find(&b[6..], b"?>")? + 2;
    }
    pos = skip_space(b, pos);

    // Root start tag.  Its attributes (the S3 namespace) pass through to the
    // SDK untouched; only the end of the tag has to be found.
    if !b[pos..].starts_with(b"<") || name_end(b, pos + 1)? != pos + 1 + root.len() {
        return None;
    }
    if &b[pos + 1..pos + 1 + root.len()] != root {
        return None;
    }
    pos = root_tag_end(b, pos + 1 + root.len())?;

    let mut stripped: Vec<u8> = Vec::with_capacity(1024);
    let mut copied = 0;
    let mut scratch = String::new();
    // Open elements below the root.
    let mut stack: Vec<&[u8]> = Vec::with_capacity(8);

    loop {
        let lt = pos + memchr(b'<', &b[pos..])?;
        // Text directly under the root may only be whitespace: cutting an
        // element out would otherwise join two text runs.
        if stack.is_empty() && !all_xml_space(&b[pos..lt]) {
            return None;
        }
        match *b.get(lt + 1)? {
            b'/' => {
                let (name, after) = close_tag(b, lt)?;
                match stack.pop() {
                    Some(open) if open == name => pos = after,
                    Some(_) => return None,
                    None => {
                        if name != root || !all_xml_space(&b[after..]) {
                            return None;
                        }
                        stripped.extend_from_slice(&b[copied..]);
                        return Some(stripped);
                    }
                }
            }
            b'!' | b'?' => return None,
            _ => {
                let (name, after, self_closing) = open_tag(b, lt)?;
                match element(
                    text,
                    name,
                    after,
                    stack.is_empty(),
                    self_closing,
                    &mut scratch,
                )? {
                    Some(end) => {
                        stripped.extend_from_slice(&b[copied..lt]);
                        copied = end;
                        pos = end;
                    }
                    None => {
                        if !self_closing {
                            if stack.len() >= MAX_DEPTH {
                                return None;
                            }
                            stack.push(name);
                        }
                        pos = after;
                    }
                }
            }
        }
    }
}

/// A ListObjectVersions page's rows: its versions and its delete markers,
/// each in document order inside columnar `ObjectPage` arenas (zero per-row
/// heap allocations), paired with raw LastModified timestamps for tie-breaking.
#[derive(Debug, Default)]
pub(crate) struct VersionRows {
    pub(crate) versions: ObjectPage,
    pub(crate) versions_raw_ms: Vec<i64>,
    pub(crate) markers: ObjectPage,
    pub(crate) markers_raw_ms: Vec<i64>,
}

/// Parse a ListObjectVersions response body: the rows of its top-level
/// `<Version>` and `<DeleteMarker>` elements and the document without them,
/// or `None` when the page is outside the fast subset (the SDK parses it).
pub(crate) fn parse_versions_page(body: &[u8]) -> Option<(VersionRows, Vec<u8>)> {
    let est = (body.len() / 320).min(1024);
    let est_key_bytes = (body.len() / 6).min(64 * 1024);
    let mut versions = ObjectPage::with_capacity(est, est_key_bytes);
    versions.versioned = true;
    let mut markers = ObjectPage::new();
    markers.versioned = true;
    let mut rows = VersionRows {
        versions,
        versions_raw_ms: Vec::with_capacity(est),
        markers,
        markers_raw_ms: Vec::new(),
    };
    let mut date_cache = DateCache::default();
    let mut vid_scratch = String::new();
    let mut etag_scratch = String::new();
    let stripped = strip_page(
        body,
        b"ListVersionsResult",
        |text, name, after, top_level, self_closing, scratch| {
            let marker = match name {
                b"Version" => false,
                b"DeleteMarker" => true,
                _ => return Some(None),
            };
            // Only top-level ones, as for `<Contents>`.
            if !top_level || self_closing {
                return None;
            }
            let (page, raw_ms) = if marker {
                (&mut rows.markers, &mut rows.markers_raw_ms)
            } else {
                (&mut rows.versions, &mut rows.versions_raw_ms)
            };
            let end = parse_version(
                text,
                after,
                marker,
                scratch,
                &mut vid_scratch,
                &mut etag_scratch,
                &mut date_cache,
                page,
                raw_ms,
            )?;
            Some(Some(end))
        },
    )?;
    Some((rows, stripped))
}

/// One `<Version>` or `<DeleteMarker>` element, starting just after its
/// start tag; commits directly into `page`'s columnar buffers. Returns the
/// index after its end tag.
#[allow(clippy::too_many_arguments)]
fn parse_version(
    text: &str,
    mut pos: usize,
    marker: bool,
    scratch: &mut String,
    vid_scratch: &mut String,
    etag_scratch: &mut String,
    date_cache: &mut DateCache,
    page: &mut ObjectPage,
    raw_ms_out: &mut Vec<i64>,
) -> Option<usize> {
    let result = (|| -> Option<usize> {
        let b = text.as_bytes();
        let close: &[u8] = if marker { b"DeleteMarker" } else { b"Version" };
        let mut has_key = false;
        let mut has_version_id = false;
        vid_scratch.clear();
        etag_scratch.clear();
        let mut has_etag_other = false;
        let mut latest: Option<bool> = None;
        let mut last_modified: Option<i64> = None;
        let mut etag: Option<([u8; 16], u32)> = None;
        let mut size: Option<i64> = None;
        let mut storage_class: Option<u8> = None;

        loop {
            let lt = if b.get(pos) == Some(&b'<') {
                pos
            } else {
                pos + memchr(b'<', &b[pos..])?
            };
            if lt > pos && memchr(b'&', &b[pos..lt]).is_some() {
                return None;
            }
            match *b.get(lt + 1)? {
                b'/' => {
                    let (name, after) = close_tag(b, lt)?;
                    if name != close {
                        return None;
                    }
                    pos = after;
                    break;
                }
                b'!' | b'?' => return None,
                _ => {}
            }
            let (name, after, self_closing) = open_tag(b, lt)?;
            let field = match (name, marker) {
                (b"Key", _) => Some(Field::Key),
                (b"LastModified", _) => Some(Field::LastModified),
                (b"Owner", _) => Some(Field::Owner),
                (b"VersionId" | b"IsLatest", _) => None,
                (b"ETag", false) => Some(Field::ETag),
                (b"Size", false) => Some(Field::Size),
                (b"StorageClass", false) => Some(Field::StorageClass),
                (b"RestoreStatus", false) => Some(Field::RestoreStatus),
                _ => Some(Field::Other),
            };
            if let Some(field @ (Field::Owner | Field::RestoreStatus)) = field {
                pos = if self_closing {
                    after
                } else {
                    parse_struct(text, after, name, field, scratch)?
                };
                continue;
            }
            let (raw, end, has_ref) = if self_closing {
                ("", after, false)
            } else {
                leaf_text(text, after, name)?
            };
            pos = end;
            macro_rules! value {
                () => {
                    if has_ref {
                        unescape_scratch(raw, scratch)?
                    } else {
                        raw
                    }
                };
            }
            match (name, field) {
                (b"VersionId", _) => {
                    if has_version_id {
                        return None;
                    }
                    vid_scratch.push_str(value!());
                    has_version_id = true;
                }
                (b"IsLatest", _) => {
                    if latest.is_some() {
                        return None;
                    }
                    latest = Some(match value!() {
                        "true" => true,
                        "false" => false,
                        _ => return None,
                    });
                }
                (_, Some(Field::Key)) => {
                    if has_key {
                        return None;
                    }
                    page.key_buf_mut().extend_from_slice(value!().as_bytes());
                    has_key = true;
                }
                (_, Some(Field::LastModified)) => {
                    if last_modified.is_some() {
                        return None;
                    }
                    last_modified = Some(parse_timestamp_millis_cached(value!(), date_cache)?);
                }
                (_, Some(Field::ETag)) => {
                    if etag.is_some() {
                        return None;
                    }
                    let (md5, parts, other) = match quoted_etag(raw) {
                        Some(parsed) => parsed,
                        None => parse_etag(value!()),
                    };
                    if let Some(o) = other {
                        etag_scratch.push_str(&o);
                        has_etag_other = true;
                    }
                    etag = Some((md5, parts));
                }
                (_, Some(Field::Size)) => {
                    if size.is_some() {
                        return None;
                    }
                    size = Some(value!().parse::<i64>().ok()?);
                }
                (_, Some(Field::StorageClass)) => {
                    storage_class = Some(crate::core::storage_class_code(value!()));
                }
                _ if has_ref => validate_text(raw, scratch)?,
                _ => {}
            }
        }

        if !has_key {
            return None;
        }
        let ms = last_modified.unwrap_or(0);
        let (mut md5, parts_u32) = etag.unwrap_or(([0u8; 16], 0));
        let parts_u16 = match u16::try_from(parts_u32) {
            Ok(p) => p,
            Err(_) => {
                if !has_etag_other {
                    let mut buf = [0u8; 43];
                    etag_scratch.push_str(crate::core::format_md5_etag(&md5, parts_u32, &mut buf));
                    has_etag_other = true;
                }
                md5 = [0; 16];
                0
            }
        };
        let mut rf = 0u8;
        if latest == Some(true) {
            rf |= crate::core::ROW_FLAG_LATEST;
        }
        if marker {
            rf |= crate::core::ROW_FLAG_DELETE_MARKER;
        }
        page.commit_columns(
            size.map_or(0, |s| s.max(0) as u64),
            ms.max(0),
            md5,
            parts_u16,
            storage_class.unwrap_or(0),
            rf,
            has_etag_other.then_some(etag_scratch.as_str()),
            has_version_id.then_some(vid_scratch.as_str()),
        );
        raw_ms_out.push(ms);
        Some(pos)
    })();
    if result.is_none() {
        page.abort_key();
    }
    result
}

/// Skip the root's attributes (`S Name S? = S? "value"`), returning the index
/// after its `>`.  A self-closing root is outside the fast subset.
fn root_tag_end(b: &[u8], mut i: usize) -> Option<usize> {
    loop {
        let spaced = b.get(i).is_some_and(|&c| is_xml_space(c));
        i = skip_space(b, i);
        match *b.get(i)? {
            b'>' => return Some(i + 1),
            b'/' | b'<' => return None,
            _ if !spaced => return None,
            _ => {}
        }
        while b
            .get(i)
            .is_some_and(|&c| !is_xml_space(c) && !matches!(c, b'=' | b'>' | b'/' | b'<'))
        {
            i += 1;
        }
        i = skip_space(b, i);
        if b.get(i) != Some(&b'=') {
            return None;
        }
        i = skip_space(b, i + 1);
        let quote = *b.get(i)?;
        if quote != b'"' && quote != b'\'' {
            return None;
        }
        let close = i + 1 + memchr(quote, &b[i + 1..])?;
        if memchr(b'<', &b[i + 1..close]).is_some() {
            return None;
        }
        i = close + 1;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Field {
    Key,
    LastModified,
    ETag,
    Size,
    StorageClass,
    ChecksumAlgorithm,
    /// A child the SDK reads as text but that does not affect a row
    /// (`ChecksumType`, ... and unknown elements).
    Other,
    Owner,
    RestoreStatus,
}

/// One `<Contents>` element, starting just after its start tag. Appends the
/// row directly into `objects`'s columnar buffers and returns the index after
/// `</Contents>`.
fn parse_contents<const SUMMARY_ONLY: bool>(
    text: &str,
    mut pos: usize,
    scratch: &mut String,
    date_cache: &mut DateCache,
    objects: &mut ObjectPage,
) -> Option<usize> {
    let result = (|| -> Option<usize> {
        let b = text.as_bytes();
        let mut has_key = false;
        let mut last_modified: Option<i64> = None;
        let mut etag: Option<([u8; 16], u32, Option<String>)> = None;
        let mut seen_last_modified = false;
        let mut seen_etag = false;
        let mut size: Option<i64> = None;
        let mut storage_class: Option<u8> = None;
        let mut checksum_mask = 0u8;
        let mut unknown_checksum = false;

        loop {
            let lt = if b.get(pos) == Some(&b'<') {
                pos
            } else {
                pos + memchr(b'<', &b[pos..])?
            };
            if lt > pos && memchr(b'&', &b[pos..lt]).is_some() {
                return None;
            }
            let rest = &b[lt..];
            let (field, name, after, self_closing): (Field, &[u8], usize, bool) =
                if rest.starts_with(b"</Contents>") {
                    pos = lt + b"</Contents>".len();
                    break;
                } else if rest.starts_with(b"<Key>") {
                    (Field::Key, b"Key", lt + 5, false)
                } else if rest.starts_with(b"<LastModified>") {
                    (Field::LastModified, b"LastModified", lt + 14, false)
                } else if rest.starts_with(b"<ETag>") {
                    (Field::ETag, b"ETag", lt + 6, false)
                } else if rest.starts_with(b"<Size>") {
                    (Field::Size, b"Size", lt + 6, false)
                } else if rest.starts_with(b"<StorageClass>") {
                    (Field::StorageClass, b"StorageClass", lt + 14, false)
                } else if rest.starts_with(b"<ChecksumAlgorithm>") {
                    (
                        Field::ChecksumAlgorithm,
                        b"ChecksumAlgorithm",
                        lt + 19,
                        false,
                    )
                } else {
                    match *b.get(lt + 1)? {
                        b'/' => {
                            let (name, after) = close_tag(b, lt)?;
                            if name != b"Contents" {
                                return None;
                            }
                            pos = after;
                            break;
                        }
                        b'!' | b'?' => return None,
                        _ => {}
                    }
                    let (name, after, self_closing) = open_tag(b, lt)?;
                    let field = match name {
                        b"Key" => Field::Key,
                        b"LastModified" => Field::LastModified,
                        b"ETag" => Field::ETag,
                        b"Size" => Field::Size,
                        b"StorageClass" => Field::StorageClass,
                        b"ChecksumAlgorithm" => Field::ChecksumAlgorithm,
                        b"Owner" => Field::Owner,
                        b"RestoreStatus" => Field::RestoreStatus,
                        _ => Field::Other,
                    };
                    (field, name, after, self_closing)
                };
            if matches!(field, Field::Owner | Field::RestoreStatus) {
                pos = if self_closing {
                    after
                } else {
                    parse_struct(text, after, name, field, scratch)?
                };
                continue;
            }
            let (raw, end, has_ref) = if self_closing {
                ("", after, false)
            } else {
                leaf_text(text, after, name)?
            };
            pos = end;
            macro_rules! value {
                () => {
                    if has_ref {
                        unescape_scratch(raw, scratch)?
                    } else {
                        raw
                    }
                };
            }
            match field {
                Field::Key => {
                    if has_key {
                        return None;
                    }
                    let val = value!();
                    objects.key_buf_mut().extend_from_slice(val.as_bytes());
                    has_key = true;
                }
                Field::LastModified => {
                    if SUMMARY_ONLY {
                        if seen_last_modified {
                            return None;
                        }
                        seen_last_modified = true;
                        if has_ref {
                            validate_text(raw, scratch)?;
                        }
                    } else {
                        if last_modified.is_some() {
                            return None;
                        }
                        last_modified = Some(parse_timestamp_millis_cached(value!(), date_cache)?);
                    }
                }
                Field::ETag => {
                    if SUMMARY_ONLY {
                        if seen_etag {
                            return None;
                        }
                        seen_etag = true;
                        if has_ref {
                            let rb = raw.as_bytes();
                            let simple_quoted = rb.len() >= 12
                                && rb.starts_with(b"&quot;")
                                && rb.ends_with(b"&quot;")
                                && memchr(b'&', &rb[6..rb.len() - 6]).is_none();
                            if !simple_quoted {
                                validate_text(raw, scratch)?;
                            }
                        }
                    } else {
                        if etag.is_some() {
                            return None;
                        }
                        etag = Some(match quoted_etag(raw) {
                            Some(parsed) => parsed,
                            None => parse_etag(value!()),
                        });
                    }
                }
                Field::Size => {
                    if size.is_some() {
                        return None;
                    }
                    size = Some(value!().parse::<i64>().ok()?);
                }
                Field::StorageClass => {
                    if SUMMARY_ONLY {
                        if has_ref {
                            validate_text(raw, scratch)?;
                        }
                    } else {
                        storage_class = Some(crate::core::storage_class_code(value!()));
                    }
                }
                Field::ChecksumAlgorithm => {
                    if SUMMARY_ONLY {
                        if has_ref {
                            validate_text(raw, scratch)?;
                        }
                    } else {
                        let bit = crate::core::checksum_algorithm_bit(value!());
                        if bit == 0 {
                            unknown_checksum = true;
                        } else {
                            checksum_mask |= bit;
                        }
                    }
                }
                _ if has_ref => validate_text(raw, scratch)?,
                _ => {}
            }
        }

        if !has_key {
            return None;
        }
        let mut md5 = [0u8; 16];
        let mut parts_u16 = 0u16;
        let mut other_owned: Option<String> = None;
        let mut lm = 0i64;
        let mut sc = 0u8;
        let mut rf = 0u8;
        if !SUMMARY_ONLY {
            if let Some((m, p, o)) = etag {
                if let Ok(p16) = u16::try_from(p) {
                    md5 = m;
                    parts_u16 = p16;
                    other_owned = o;
                } else {
                    let mut buf = [0u8; 43];
                    other_owned = o.or_else(|| {
                        Some(crate::core::format_md5_etag(&m, p, &mut buf).to_string())
                    });
                }
            }
            lm = last_modified.map_or(0, |ms| ms.max(0));
            sc = storage_class.unwrap_or(0);
            if !unknown_checksum {
                rf = checksum_mask & crate::core::ROW_FLAG_CHECKSUM_MASK;
            }
        }
        objects.commit_columns(
            size.map_or(0, |s| s.max(0) as u64),
            lm,
            md5,
            parts_u16,
            sc,
            rf,
            other_owned.as_deref(),
            None,
        );
        Some(pos)
    })();
    if result.is_none() {
        objects.abort_key();
    }
    result
}

/// `<Owner>` / `<RestoreStatus>`: children must be text-only; the values the
/// SDK parses into typed fields must be ones it accepts.
fn parse_struct(
    text: &str,
    mut pos: usize,
    struct_name: &[u8],
    field: Field,
    scratch: &mut String,
) -> Option<usize> {
    let b = text.as_bytes();
    loop {
        // Fields are usually back to back: skip the search when `pos` is
        // already at the next tag.
        let lt = if b.get(pos) == Some(&b'<') {
            pos
        } else {
            pos + memchr(b'<', &b[pos..])?
        };
        if lt > pos && memchr(b'&', &b[pos..lt]).is_some() {
            return None;
        }
        match *b.get(lt + 1)? {
            b'/' => {
                let (name, after) = close_tag(b, lt)?;
                return (name == struct_name).then_some(after);
            }
            b'!' | b'?' => return None,
            _ => {}
        }
        let (name, after, self_closing) = open_tag(b, lt)?;
        let (raw, end, _) = if self_closing {
            ("", after, false)
        } else {
            leaf_text(text, after, name)?
        };
        pos = end;
        let value = unescape_scratch(raw, scratch)?;
        if field == Field::RestoreStatus {
            match name {
                b"IsRestoreInProgress" => {
                    value.parse::<bool>().ok()?;
                }
                b"RestoreExpiryDate" => {
                    parse_timestamp_millis(value)?;
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests;

/// A key as S3 encodes it with `encoding-type=url` (form encoding: `+` is a
/// space, `%XX` a byte), decoded; `None` when it needs no decoding (the
/// common case, found with one memchr pass) or does not decode to UTF-8.
pub(crate) fn url_decode_key(encoded: &str) -> Option<String> {
    let bytes = encoded.as_bytes();
    memchr::memchr2(b'%', b'+', bytes)?;
    let hex = |b: u8| match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    };
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' => match (
                bytes.get(i + 1).copied().and_then(hex),
                bytes.get(i + 2).copied().and_then(hex),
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

/// `key` as a request with `encoding-type=url` sent it back: decoded when
/// the response says it is URL-encoded (`url`), else as-is.
pub(crate) fn response_key(url: bool, key: &str) -> String {
    match url {
        true => url_decode_key(key).unwrap_or_else(|| key.to_string()),
        false => key.to_string(),
    }
}
