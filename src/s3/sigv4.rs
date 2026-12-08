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
use chrono::{DateTime, Datelike, Timelike, Utc};
use http::HeaderValue;
use std::cell::RefCell;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// SHA-256 hex digest of an empty request body (`""`).
pub const EMPTY_PAYLOAD_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

const LOWER_HEX: &[u8; 16] = b"0123456789abcdef";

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
            let dt: DateTime<Utc> = now.into();
            let (date_stamp, amz_date) = format_amz_timestamps(&dt);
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
    let dt: DateTime<Utc> = now.into();
    let (date_stamp, amz_date) = format_amz_timestamps(&dt);
    let amz_date_header =
        HeaderValue::from_bytes(&amz_date).expect("ASCII amz date is valid HeaderValue");
    (date_stamp, amz_date, amz_date_header)
}

struct DailySigningKey {
    date_stamp: [u8; 8],
    region: String,
    access_key_id: String,
    secret_fingerprint: u64,
    /// Pre-initialized hardware-accelerated HMAC-SHA256 signing key.
    signing_key: HmacKey,
    /// Pre-formatted `"AWS4-HMAC-SHA256 Credential={akid}/{yyyymmdd}/{region}/s3/aws4_request, SignedHeaders="`.
    auth_prefix: String,
}

impl std::fmt::Debug for DailySigningKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DailySigningKey")
            .field("date_stamp", &std::str::from_utf8(&self.date_stamp))
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .finish()
    }
}

/// Thread-safe SigV4 signer with lock-free cached daily signing key.
#[derive(Debug, Default)]
pub struct SigV4Signer {
    cache: ArcSwapOption<DailySigningKey>,
}

/// Signed headers produced for an S3 HTTP request.
#[derive(Debug, Clone)]
pub struct SignedHeaders {
    #[cfg(test)]
    pub amz_date: [u8; 16],
    pub amz_date_header: HeaderValue,
    pub authorization: String,
}

#[cfg(test)]
impl SignedHeaders {
    #[inline]
    pub fn amz_date_str(&self) -> &str {
        unsafe { std::str::from_utf8_unchecked(&self.amz_date) }
    }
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
        Self {
            cache: ArcSwapOption::empty(),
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
        let key = derive_signing_key(date_stamp, region, &creds.secret_access_key);
        let signing_key = HmacKey::new(HMAC_SHA256, &key);
        let auth_prefix = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}/{}/s3/aws4_request, SignedHeaders=",
            creds.access_key_id, date_str, region
        );
        let entry = Arc::new(DailySigningKey {
            date_stamp: *date_stamp,
            region: region.to_string(),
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
        headers[hlen] = ("x-amz-security-token", tok);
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
    let sts_len = 17 + 16 + 1 + 8 + 1 + region_bytes.len() + 17 + 64;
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
        push(b"/s3/aws4_request\n");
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
        mac.update(b"/s3/aws4_request\n");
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
        #[cfg(test)]
        amz_date,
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

/// Build a canonical SigV4 query string from `(name, value)` pairs.
/// Fast-paths strictly ascending pure-unreserved parameter names with a single
/// allocation (used by `ListObjectsV2`, `ListObjectVersions`, and multipart ops).
pub fn build_canonical_query(params: &[(&str, &str)]) -> String {
    if params.is_empty() {
        return String::new();
    }
    let cap: usize = params.iter().map(|(k, v)| k.len() + v.len() + 8).sum();
    let mut out = String::with_capacity(cap);
    append_canonical_query_into(params, &mut out);
    out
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

fn derive_signing_key(date_stamp: &[u8; 8], region: &str, secret: &str) -> [u8; 32] {
    let mut k_secret = Vec::with_capacity(4 + secret.len());
    k_secret.extend_from_slice(b"AWS4");
    k_secret.extend_from_slice(secret.as_bytes());

    let k_date = hmac_sha256(&k_secret, date_stamp);
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    hmac_sha256(&k_service, b"aws4_request")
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
fn format_amz_timestamps(dt: &DateTime<Utc>) -> ([u8; 8], [u8; 16]) {
    let year = dt.year() as u32;
    let month = dt.month();
    let day = dt.day();
    let hour = dt.hour();
    let minute = dt.minute();
    let second = dt.second();

    let date = [
        b'0' + ((year / 1000) % 10) as u8,
        b'0' + ((year / 100) % 10) as u8,
        b'0' + ((year / 10) % 10) as u8,
        b'0' + (year % 10) as u8,
        b'0' + ((month / 10) % 10) as u8,
        b'0' + (month % 10) as u8,
        b'0' + ((day / 10) % 10) as u8,
        b'0' + (day % 10) as u8,
    ];
    let full = [
        date[0],
        date[1],
        date[2],
        date[3],
        date[4],
        date[5],
        date[6],
        date[7],
        b'T',
        b'0' + ((hour / 10) % 10) as u8,
        b'0' + (hour % 10) as u8,
        b'0' + ((minute / 10) % 10) as u8,
        b'0' + (minute % 10) as u8,
        b'0' + ((second / 10) % 10) as u8,
        b'0' + (second % 10) as u8,
        b'Z',
    ];
    (date, full)
}

#[inline]
fn hex_lower_32_bytes(bytes: &[u8]) -> [u8; 64] {
    let mut out = [0u8; 64];
    for i in 0..32 {
        let b = bytes[i];
        out[i * 2] = LOWER_HEX[(b >> 4) as usize];
        out[i * 2 + 1] = LOWER_HEX[(b & 0x0F) as usize];
    }
    out
}

#[inline]
fn hex_lower_32(bytes: &[u8]) -> String {
    let buf = hex_lower_32_bytes(bytes);
    String::from_utf8(buf.to_vec()).expect("ASCII hex")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::s3::endpoint::BucketEndpoint;
    use aws_credential_types::Credentials;
    use aws_sigv4::http_request::{
        PayloadChecksumKind, SignableBody, SignableRequest, SigningSettings, sign as aws_sign,
    };
    use aws_sigv4::sign::v4::SigningParams;
    use aws_smithy_runtime_api::client::identity::Identity;
    use std::time::Duration;

    fn aws_reference_auth(
        method: &str,
        uri: &str,
        host: &str,
        region: &str,
        creds: &CachedCredentials,
        payload: &[u8],
        extra_headers: &[ExtraHeader<'_>],
        now: SystemTime,
    ) -> (String, String, String) {
        let aws_creds = Credentials::new(
            &creds.access_key_id,
            &creds.secret_access_key,
            creds.session_token.clone(),
            None,
            "test",
        );
        let identity = Identity::new(aws_creds, None);
        let mut settings = SigningSettings::default();
        settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
        settings.percent_encoding_mode = aws_sigv4::http_request::PercentEncodingMode::Single;
        let params = SigningParams::builder()
            .identity(&identity)
            .region(region)
            .name("s3")
            .time(now)
            .settings(settings)
            .build()
            .unwrap()
            .into();

        let mut hdrs: Vec<(String, String)> = vec![("host".into(), host.into())];
        for eh in extra_headers {
            hdrs.push((eh.name.into(), eh.value.into()));
        }
        let body = if payload.is_empty() {
            SignableBody::Bytes(b"")
        } else {
            SignableBody::Bytes(payload)
        };
        let signable = SignableRequest::new(
            method,
            uri,
            hdrs.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            body,
        )
        .unwrap();
        let (instructions, _) = aws_sign(signable, &params).unwrap().into_parts();
        let mut auth = String::new();
        let mut date = String::new();
        let mut sha = String::new();
        for (k, v) in instructions.headers() {
            match k.to_ascii_lowercase().as_str() {
                "authorization" => auth = v.to_string(),
                "x-amz-date" => date = v.to_string(),
                "x-amz-content-sha256" => sha = v.to_string(),
                _ => {}
            }
        }
        (auth, date, sha)
    }

    #[test]
    fn differential_parity_with_aws_sigv4_across_operations_and_edge_cases() {
        let signer = SigV4Signer::new();
        let base_time = SystemTime::UNIX_EPOCH + Duration::from_secs(1_767_225_600); // 2026-01-01T00:00:00Z

        let creds_cases = vec![
            CachedCredentials::from_aws(Credentials::new(
                "AKIAEXAMPLE000000001",
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
                None,
                None,
                "t",
            )),
            CachedCredentials::from_aws(Credentials::new(
                "ASIAEXAMPLE000000002",
                "secret+with/special=chars&more",
                Some("FwoGZXIvYXdzEBYaDExampleSessionToken+/==".to_string()),
                None,
                "t",
            )),
        ];

        let endpoint_cases = vec![
            BucketEndpoint::resolve("my-bucket", "us-east-1", None, false).unwrap(),
            BucketEndpoint::resolve("my-bucket", "eu-central-1", None, true).unwrap(),
            BucketEndpoint::resolve(
                "mock-bucket",
                "ap-northeast-1",
                Some("http://127.0.0.1:9000"),
                true,
            )
            .unwrap(),
            BucketEndpoint::resolve(
                "data-prod",
                "cn-north-1",
                Some("https://s3.custom.local:8443/gw"),
                true,
            )
            .unwrap(),
        ];

        let op_cases: Vec<(&str, Option<&str>, Vec<(&str, &str)>, &[u8], Vec<ExtraHeader<'_>>)> = vec![
            // ListObjectsV2 with prefix, start-after, continuation-token, special chars
            (
                "GET",
                None,
                vec![
                    ("list-type", "2"),
                    ("encoding-type", "url"),
                    ("prefix", "logs/2026/a b+c&d=e/日/"),
                    ("start-after", "logs/2026/key~1_2-3.4!*'()/"),
                    ("continuation-token", "1abc+def/ghi=="),
                    ("max-keys", "1000"),
                ],
                b"",
                vec![],
            ),
            // ListObjectVersions with delimiter and markers
            (
                "GET",
                None,
                vec![
                    ("versions", ""),
                    ("encoding-type", "url"),
                    ("prefix", "v/"),
                    ("key-marker", "v/a b"),
                    ("version-id-marker", "null"),
                    ("delimiter", "/"),
                ],
                b"",
                vec![],
            ),
            // HeadBucket
            ("HEAD", None, vec![], b"", vec![]),
            // HeadObject with checksum mode
            (
                "HEAD",
                Some("dir/sub dir/file+name#1?x=y&z=2.parquet"),
                vec![],
                b"",
                vec![ExtraHeader {
                    name: "x-amz-checksum-mode",
                    value: "ENABLED",
                }],
            ),
            // PutObject with body and content-type
            (
                "PUT",
                Some("out/part-00000.parquet"),
                vec![],
                b"PAR1\x00\x01\x02hello world binary payload",
                vec![ExtraHeader {
                    name: "content-type",
                    value: "application/vnd.apache.parquet",
                }],
            ),
            // CreateMultipartUpload
            (
                "POST",
                Some("out/part-00001.parquet"),
                vec![("uploads", "")],
                b"",
                vec![ExtraHeader {
                    name: "content-type",
                    value: "application/vnd.apache.parquet",
                }],
            ),
            // UploadPart
            (
                "PUT",
                Some("out/part-00001.parquet"),
                vec![("partNumber", "3"), ("uploadId", "upload-id/with+chars==")],
                b"part-bytes-0123456789abcdef",
                vec![],
            ),
            // CompleteMultipartUpload
            (
                "POST",
                Some("out/part-00001.parquet"),
                vec![("uploadId", "upload-id/with+chars==")],
                b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"abc\"</ETag></Part></CompleteMultipartUpload>",
                vec![ExtraHeader {
                    name: "content-type",
                    value: "application/xml",
                }],
            ),
            // AbortMultipartUpload / DeleteObject
            (
                "DELETE",
                Some("out/part-00001.parquet"),
                vec![("uploadId", "upload-1")],
                b"",
                vec![],
            ),
        ];

        // Also test day rollover so the cached daily signing key invalidates cleanly.
        let times = [
            base_time,
            base_time + Duration::from_secs(3600),
            base_time + Duration::from_secs(86_400 + 42),
        ];

        let mut total_checked = 0usize;
        for &now in &times {
            for creds in &creds_cases {
                for ep in &endpoint_cases {
                    for (method, key, params, payload, extra) in &op_cases {
                        let canonical_uri = match key {
                            Some(k) => ep.object_path(k),
                            None => ep.bucket_path().to_string(),
                        };
                        let canonical_query = build_canonical_query(params);
                        let full_uri = if canonical_query.is_empty() {
                            format!("{}://{}{}", ep.scheme, ep.host_header, canonical_uri)
                        } else {
                            format!(
                                "{}://{}{}?{}",
                                ep.scheme, ep.host_header, canonical_uri, canonical_query
                            )
                        };
                        let sha = SigV4Signer::payload_sha256(payload);
                        let ours = signer.sign(
                            method,
                            &canonical_uri,
                            &canonical_query,
                            &ep.host_header,
                            &ep.region,
                            creds,
                            &sha,
                            extra,
                            now,
                        );
                        let (ref_auth, ref_date, ref_sha) = aws_reference_auth(
                            method,
                            &full_uri,
                            &ep.host_header,
                            &ep.region,
                            creds,
                            payload,
                            extra,
                            now,
                        );
                        assert_eq!(
                            ours.amz_date_str(),
                            ref_date,
                            "amz_date mismatch for {full_uri}"
                        );
                        assert_eq!(sha, ref_sha, "content_sha256 mismatch for {full_uri}");
                        assert_eq!(
                            ours.authorization, ref_auth,
                            "Authorization mismatch for {method} {full_uri}"
                        );
                        total_checked += 1;
                    }
                }
            }
        }
        assert!(total_checked >= 200);
    }
}
