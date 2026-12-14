//! Direct, zero-SDK S3 protocol transport.
//!
//! Replaces `aws-sdk-s3` on every hot path with:
//! - [`credentials`]: lock-free `ArcSwap` cache over `aws-config`'s full
//!   production credential chain.
//! - [`endpoint`]: precomputed bucket URI / addressing-style resolver.
//! - [`sigv4`]: cached daily SigV4 signer (2 HMAC/SHA-256 ops per request,
//!   differential-tested byte-for-byte against `aws-sigv4`).
//! - [`pool`]: shared `rustls` TLS config with session resumption,
//!   stale-while-revalidate DNS cache, env proxy + CONNECT support,
//!   4 MiB-window HTTP/2 P2C pool with Body-EOF in-flight accounting, and
//!   unified LIFO HTTP/1.1 keep-alive pool.
//! - [`xml`]: true single-pass streaming XML scanner writing directly into
//!   columnar [`crate::core::ObjectPage`] buffers.
//! - [`client`]: typed [`S3Client`] and [`S3Error`].

pub mod client;
pub mod credentials;
pub mod endpoint;
pub mod pool;
pub mod sigv4;
pub mod xml;

pub use client::{
    CompletedPart, HeadBucketResponse, HeadChecksumsResponse, ListObjectsV2Request,
    ListObjectsV2Response, ListVersionsRequest, ListVersionsResponse, S3Client, S3Error, S3Shared,
    resolve_local_region, resolve_local_region_blocking,
};
pub use endpoint::{BucketEndpoint, resolve_request_url};
pub use pool::S3Transport;
pub use xml::{ListV2Page, ListVersionsPage, url_decode_key};
