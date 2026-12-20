//! Cached daily AWS Signature Version 4 (SigV4) signer for S3.
//!
//! AWS SigV4's signing key (`kSigning = HMAC(HMAC(HMAC(HMAC("AWS4"+secret,
//! yyyymmdd), region), "s3"), "aws4_request")`) depends ONLY on the UTC date,
//! region, and credential secret. Caching `kSigning` in an `ArcSwap` cuts
//! per-request cryptographic work from 6 HMAC/SHA-256 operations + multiple
//! heap allocations down to 1 SHA-256 (canonical request) + 1 HMAC-SHA256
//! (signature) with precomputed empty-payload hashes.
//!
//! Differential tests at the bottom of this file verify byte-for-byte parity
//! with `aws-sigv4` across path-style, virtual-hosted, custom ports, STS
//! session tokens, special-character keys/queries, and binary payloads.

use crate::s3::credentials::CachedCredentials;
use crate::s3::endpoint::encode_uri_component_into;
use arc_swap::ArcSwapOption;
use aws_lc_rs::digest::{Context as Sha256Context, SHA256, digest as sha256_digest};
use aws_lc_rs::hmac::{Context as HmacContext, HMAC_SHA256, Key as HmacKey, sign as hmac_sign};
use http::HeaderValue;
use std::cell::RefCell;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// SHA-256 hex digest of an empty request body (`""`).
pub const EMPTY_PAYLOAD_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

struct CachedAmzSecond {
    unix_sec: u64,
    date_stamp: [u8; 8],
    amz_date: [u8; 16],
    amz_date_header: HeaderValue,
}

thread_local! {
    static LOCAL_AMZ_SECOND: RefCell<Option<CachedAmzSecond>> = const { RefCell::new(None) };
}

#[inline]
fn amz_timestamps_cached(now: SystemTime) -> ([u8; 8], [u8; 16], HeaderValue) {
    if let Ok(dur) = now.duration_since(UNIX_EPOCH) {
        let unix_sec = dur.as_secs();
        return LOCAL_AMZ_SECOND.with(|cell| {
            let mut slot = cell.borrow_mut();
            if let Some(c) = slot.as_ref()
                && c.unix_sec == unix_sec
            {
                return (c.date_stamp, c.amz_date, c.amz_date_header.clone());
            }
            let (date_stamp, amz_date) = crate::time_util::format_amz_timestamps(now);
            let amz_date_header =
                HeaderValue::from_bytes(&amz_date).expect("ASCII amz date is valid HeaderValue");
            *slot = Some(CachedAmzSecond {
                unix_sec,
                date_stamp,
                amz_date,
                amz_date_header: amz_date_header.clone(),
            });
            (date_stamp, amz_date, amz_date_header)
        });
    }
    let (date_stamp, amz_date) = crate::time_util::format_amz_timestamps(now);
    let amz_date_header =
        HeaderValue::from_bytes(&amz_date).expect("ASCII amz date is valid HeaderValue");
    (date_stamp, amz_date, amz_date_header)
}

struct DailySigningKey {
    date_stamp: [u8; 8],
    region: String,
    service: &'static str,
    session_token_header: &'static str,
    access_key_id: String,
    secret_fingerprint: u64,
    /// Pre-initialized hardware-accelerated HMAC-SHA256 signing key.
    signing_key: HmacKey,
    /// Pre-formatted `"AWS4-HMAC-SHA256 Credential={akid}/{yyyymmdd}/{region}/{service}/aws4_request, SignedHeaders="`.
    auth_prefix: String,
}

impl std::fmt::Debug for DailySigningKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DailySigningKey")
            .field("date_stamp", &std::str::from_utf8(&self.date_stamp))
            .field("region", &self.region)
            .field("service", &self.service)
            .field("access_key_id", &self.access_key_id)
            .finish()
    }
}

/// Thread-safe SigV4 signer with lock-free cached daily signing key.
#[derive(Debug)]
pub struct SigV4Signer {
    cache: ArcSwapOption<DailySigningKey>,
    service: &'static str,
    session_token_header: &'static str,
}

impl Default for SigV4Signer {
    fn default() -> Self {
        Self::new()
    }
}

/// Signed headers produced for an S3 HTTP request.
#[derive(Debug, Clone)]
pub struct SignedHeaders {
    pub amz_date_header: HeaderValue,
    pub authorization: String,
}

/// Extra header to include in the SigV4 signed-header set (name must be
/// lowercase ASCII; value must be trimmed).
#[derive(Debug, Clone, Copy)]
pub struct ExtraHeader<'a> {
    pub name: &'a str,
    pub value: &'a str,
}

impl SigV4Signer {
    pub fn new() -> Self {
        Self::new_for_service("s3", "x-amz-security-token")
    }

    /// SigV4 signer for AWS S3 Express One Zone data-plane requests
    /// (`service = "s3express"`, session token header `x-amz-s3session-token`).
    pub fn new_s3_express() -> Self {
        Self::new_for_service("s3express", "x-amz-s3session-token")
    }

    /// SigV4 signer for a specific AWS service and session token header name
    /// (e.g. `("s3express", "x-amz-security-token")` for `CreateSession`).
    pub fn new_for_service(service: &'static str, session_token_header: &'static str) -> Self {
        Self {
            cache: ArcSwapOption::empty(),
            service,
            session_token_header,
        }
    }

    /// Compute SHA-256 lowercase hex digest of `payload` using hardware-accelerated
    /// `aws-lc-rs`. Returns the static empty-body constant with zero hashing when
    /// `payload` is empty.
    #[inline]
    pub fn payload_sha256(payload: &[u8]) -> String {
        if payload.is_empty() {
            return EMPTY_PAYLOAD_SHA256.to_string();
        }
        let digest = sha256_digest(&SHA256, payload);
        hex_lower_32(digest.as_ref())
    }

    /// Sign an S3 request at `now`.
    #[allow(clippy::too_many_arguments)]
    pub fn sign(
        &self,
        method: &str,
        canonical_uri: &str,
        canonical_query: &str,
        host_header: &str,
        region: &str,
        creds: &CachedCredentials,
        payload_sha256: &str,
        extra_headers: &[ExtraHeader<'_>],
        now: SystemTime,
    ) -> SignedHeaders {
        let (date_stamp, amz_date, amz_date_header) = amz_timestamps_cached(now);

        // Borrow directly through the ArcSwap guard on cache hit to avoid
        // cross-core atomic Arc refcount increments/decrements per request.
        let guard = self.cache.load();
        if let Some(entry) = guard.as_ref()
            && entry.date_stamp == date_stamp
            && entry.secret_fingerprint == creds.secret_fingerprint
            && entry.region == region
            && entry.access_key_id == creds.access_key_id
        {
            return sign_with_daily(
                entry,
                date_stamp,
                amz_date,
                amz_date_header,
                method,
                canonical_uri,
                canonical_query,
                host_header,
                region,
                creds,
                payload_sha256,
                extra_headers,
            );
        }
        drop(guard);
        let entry = self.derive_and_store_daily_key(&date_stamp, region, creds);
        sign_with_daily(
            &entry,
            date_stamp,
            amz_date,
            amz_date_header,
            method,
            canonical_uri,
            canonical_query,
            host_header,
            region,
            creds,
            payload_sha256,
            extra_headers,
        )
    }

    fn derive_and_store_daily_key(
        &self,
        date_stamp: &[u8; 8],
        region: &str,
        creds: &CachedCredentials,
    ) -> Arc<DailySigningKey> {
        let date_str = unsafe { std::str::from_utf8_unchecked(date_stamp) };
        let key = derive_signing_key_for_service(
            date_stamp,
            region,
            self.service,
            &creds.secret_access_key,
        );
        let signing_key = HmacKey::new(HMAC_SHA256, &key);
        let auth_prefix = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}/{}/{}/aws4_request, SignedHeaders=",
            creds.access_key_id, date_str, region, self.service
        );
        let entry = Arc::new(DailySigningKey {
            date_stamp: *date_stamp,
            region: region.to_string(),
            service: self.service,
            session_token_header: self.session_token_header,
            access_key_id: creds.access_key_id.clone(),
            secret_fingerprint: creds.secret_fingerprint,
            signing_key,
            auth_prefix,
        });
        self.cache.store(Some(Arc::clone(&entry)));
        entry
    }
}

#[allow(clippy::too_many_arguments)]
fn sign_with_daily(
    daily: &DailySigningKey,
    date_stamp: [u8; 8],
    amz_date: [u8; 16],
    amz_date_header: HeaderValue,
    method: &str,
    canonical_uri: &str,
    canonical_query: &str,
    host_header: &str,
    region: &str,
    creds: &CachedCredentials,
    payload_sha256: &str,
    extra_headers: &[ExtraHeader<'_>],
) -> SignedHeaders {
    let amz_date_str = unsafe { std::str::from_utf8_unchecked(&amz_date) };

    // Collect all headers to sign, sorted strictly by lowercase header name.
    let mut headers: [(&str, &str); 8] = [("", ""); 8];
    let mut hlen = 0usize;
    headers[hlen] = ("host", host_header);
    hlen += 1;
    headers[hlen] = ("x-amz-content-sha256", payload_sha256);
    hlen += 1;
    headers[hlen] = ("x-amz-date", amz_date_str);
    hlen += 1;
    if let Some(tok) = creds.session_token.as_deref() {
        headers[hlen] = (daily.session_token_header, tok);
        hlen += 1;
    }
    for eh in extra_headers {
        debug_assert!(hlen < headers.len(), "too many signed headers");
        headers[hlen] = (eh.name, eh.value.trim());
        hlen += 1;
    }
    let headers = &mut headers[..hlen];
    if !extra_headers.is_empty() {
        headers.sort_unstable_by(|a, b| a.0.cmp(b.0));
    }

    // 1. Hash the canonical request directly into SHA-256 (zero intermediate String).
    let mut req_hasher = Sha256Context::new(&SHA256);
    req_hasher.update(method.as_bytes());
    req_hasher.update(b"\n");
    req_hasher.update(canonical_uri.as_bytes());
    req_hasher.update(b"\n");
    req_hasher.update(canonical_query.as_bytes());
    req_hasher.update(b"\n");
    for (k, v) in headers.iter() {
        req_hasher.update(k.as_bytes());
        req_hasher.update(b":");
        req_hasher.update(v.as_bytes());
        req_hasher.update(b"\n");
    }
    req_hasher.update(b"\n");
    let mut sh_buf = [0u8; 256];
    let mut sh_len = 0usize;
    for (i, (k, _)) in headers.iter().enumerate() {
        if i > 0 {
            sh_buf[sh_len] = b';';
            sh_len += 1;
        }
        let kb = k.as_bytes();
        sh_buf[sh_len..sh_len + kb.len()].copy_from_slice(kb);
        sh_len += kb.len();
    }
    let signed_headers = unsafe { std::str::from_utf8_unchecked(&sh_buf[..sh_len]) };
    req_hasher.update(&sh_buf[..sh_len]);
    req_hasher.update(b"\n");
    req_hasher.update(payload_sha256.as_bytes());
    let req_digest = req_hasher.finish();
    let canonical_req_hash = hex_lower_32_bytes(req_digest.as_ref());

    // 2. Compute Signature = HMAC-SHA256(kSigning, StringToSign) via one
    // contiguous stack buffer (avoids 8 separate HMAC update calls).
    let region_bytes = region.as_bytes();
    let service_bytes = daily.service.as_bytes();
    let sts_len = 17 + 16 + 1 + 8 + 1 + region_bytes.len() + 1 + service_bytes.len() + 14 + 64;
    let sig_tag = if sts_len <= 256 {
        let mut sts = [0u8; 256];
        let mut p = 0usize;
        let mut push = |s: &[u8]| {
            sts[p..p + s.len()].copy_from_slice(s);
            p += s.len();
        };
        push(b"AWS4-HMAC-SHA256\n");
        push(&amz_date);
        push(b"\n");
        push(&date_stamp);
        push(b"/");
        push(region_bytes);
        push(b"/");
        push(service_bytes);
        push(b"/aws4_request\n");
        push(&canonical_req_hash);
        hmac_sign(&daily.signing_key, &sts[..p])
    } else {
        let mut mac = HmacContext::with_key(&daily.signing_key);
        mac.update(b"AWS4-HMAC-SHA256\n");
        mac.update(&amz_date);
        mac.update(b"\n");
        mac.update(&date_stamp);
        mac.update(b"/");
        mac.update(region_bytes);
        mac.update(b"/");
        mac.update(service_bytes);
        mac.update(b"/aws4_request\n");
        mac.update(&canonical_req_hash);
        mac.sign()
    };
    let signature = hex_lower_32_bytes(sig_tag.as_ref());
    let sig_str = unsafe { std::str::from_utf8_unchecked(&signature) };

    let mut authorization =
        String::with_capacity(daily.auth_prefix.len() + signed_headers.len() + 12 + 64);
    authorization.push_str(&daily.auth_prefix);
    authorization.push_str(signed_headers);
    authorization.push_str(", Signature=");
    authorization.push_str(sig_str);

    SignedHeaders {
        amz_date_header,
        authorization,
    }
}

/// Append a canonical SigV4 query string directly into `out`.
fn append_canonical_query_into(params: &[(&str, &str)], out: &mut String) {
    if params.is_empty() {
        return;
    }
    let strictly_sorted_simple = params
        .iter()
        .all(|(k, _)| k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'))
        && params.windows(2).all(|w| w[0].0 < w[1].0);
    if strictly_sorted_simple {
        for (i, &(k, v)) in params.iter().enumerate() {
            if i > 0 {
                out.push('&');
            }
            out.push_str(k);
            out.push('=');
            encode_uri_component_into(v, out);
        }
        return;
    }

    let mut encoded: Vec<(String, String)> = Vec::with_capacity(params.len());
    for &(k, v) in params {
        let mut ek = String::with_capacity(k.len());
        encode_uri_component_into(k, &mut ek);
        let mut ev = String::with_capacity(v.len());
        encode_uri_component_into(v, &mut ev);
        encoded.push((ek, ev));
    }
    encoded.sort_unstable();
    for (i, (k, v)) in encoded.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(k);
        out.push('=');
        out.push_str(v);
    }
}

/// Build `canonical_uri[?canonical_query]` in one allocation and return
/// `(path_and_query, query_start)` so `&path_and_query[query_start..]` is the
/// exact canonical SigV4 query string and `Bytes::from(path_and_query)` feeds
/// `PathAndQuery::from_maybe_shared` with zero copies.
pub fn build_path_and_query(canonical_uri: &str, params: &[(&str, &str)]) -> (String, usize) {
    if params.is_empty() {
        let out = canonical_uri.to_string();
        let len = out.len();
        return (out, len);
    }
    let qcap: usize = params.iter().map(|(k, v)| k.len() + v.len() + 8).sum();
    let mut out = String::with_capacity(canonical_uri.len() + 1 + qcap);
    out.push_str(canonical_uri);
    out.push('?');
    let query_start = out.len();
    append_canonical_query_into(params, &mut out);
    (out, query_start)
}

fn derive_signing_key_for_service(
    date_stamp: &[u8; 8],
    region: &str,
    service: &str,
    secret: &str,
) -> [u8; 32] {
    let mut k_secret = Vec::with_capacity(4 + secret.len());
    k_secret.extend_from_slice(b"AWS4");
    k_secret.extend_from_slice(secret.as_bytes());

    let k_date = hmac_sha256(&k_secret, date_stamp);
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    hmac_sha256(&k_service, b"aws4_request")
}

/// One-shot SigV4 signing for non-S3 AWS control-plane services (e.g. `sts`).
/// Keeps the hot-path S3 [`SigV4Signer`] daily-key cache untouched.
#[allow(clippy::too_many_arguments)]
pub fn sign_for_service(
    service: &str,
    method: &str,
    canonical_uri: &str,
    canonical_query: &str,
    host_header: &str,
    region: &str,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: Option<&str>,
    payload_sha256: &str,
    extra_headers: &[ExtraHeader<'_>],
    now: SystemTime,
) -> SignedHeaders {
    let (date_stamp, amz_date, amz_date_header) = amz_timestamps_cached(now);
    let date_str = std::str::from_utf8(&date_stamp).expect("ASCII date");
    let amz_date_str = std::str::from_utf8(&amz_date).expect("ASCII amz date");

    let mut headers: Vec<(&str, &str)> = Vec::with_capacity(4 + extra_headers.len());
    headers.push(("host", host_header));
    headers.push(("x-amz-date", amz_date_str));
    if let Some(tok) = session_token {
        headers.push(("x-amz-security-token", tok));
    }
    for eh in extra_headers {
        headers.push((eh.name, eh.value.trim()));
    }
    headers.sort_unstable_by(|a, b| a.0.cmp(b.0));

    let mut req_hasher = Sha256Context::new(&SHA256);
    req_hasher.update(method.as_bytes());
    req_hasher.update(b"\n");
    req_hasher.update(canonical_uri.as_bytes());
    req_hasher.update(b"\n");
    req_hasher.update(canonical_query.as_bytes());
    req_hasher.update(b"\n");
    for &(k, v) in &headers {
        req_hasher.update(k.as_bytes());
        req_hasher.update(b":");
        req_hasher.update(v.as_bytes());
        req_hasher.update(b"\n");
    }
    req_hasher.update(b"\n");
    let signed_headers: String = headers
        .iter()
        .map(|(k, _)| *k)
        .collect::<Vec<_>>()
        .join(";");
    req_hasher.update(signed_headers.as_bytes());
    req_hasher.update(b"\n");
    req_hasher.update(payload_sha256.as_bytes());
    let req_digest = req_hasher.finish();
    let canonical_req_hash = hex_lower_32_bytes(req_digest.as_ref());

    let key = derive_signing_key_for_service(&date_stamp, region, service, secret_access_key);
    let signing_key = HmacKey::new(HMAC_SHA256, &key);
    let mut mac = HmacContext::with_key(&signing_key);
    mac.update(b"AWS4-HMAC-SHA256\n");
    mac.update(&amz_date);
    mac.update(b"\n");
    mac.update(&date_stamp);
    mac.update(b"/");
    mac.update(region.as_bytes());
    mac.update(b"/");
    mac.update(service.as_bytes());
    mac.update(b"/aws4_request\n");
    mac.update(&canonical_req_hash);
    let sig_tag = mac.sign();
    let signature = hex_lower_32_bytes(sig_tag.as_ref());
    let sig_str = std::str::from_utf8(&signature).expect("ASCII hex");

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key_id}/{date_str}/{region}/{service}/aws4_request, SignedHeaders={signed_headers}, Signature={sig_str}"
    );
    SignedHeaders {
        amz_date_header,
        authorization,
    }
}

#[inline]
fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let k = HmacKey::new(HMAC_SHA256, key);
    let tag = hmac_sign(&k, data);
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

#[inline]
fn hex_lower_32_bytes(bytes: &[u8]) -> [u8; 64] {
    let mut out = [0u8; 64];
    for i in 0..32 {
        let pair = crate::utils::HEX_LOWER_PAIRS[bytes[i] as usize];
        out[i * 2] = pair[0];
        out[i * 2 + 1] = pair[1];
    }
    out
}

#[inline]
fn hex_lower_32(bytes: &[u8]) -> String {
    crate::utils::encode_lower_hex(bytes)
}

#[cfg(test)]
#[path = "sigv4_tests.rs"]
mod tests;
