//! Shared, tuned SDK HTTP client (`SharedHttpClient`) used across every S3
//! client in a run (region discovery, startup probes, listing, diff, checksum
//! HEADs and S3 output).
//!
//! Two performance bottlenecks in the default per-client SDK setup are solved
//! here without bypassing `aws-sdk-s3`:
//!
//! 1. **One shared client per run** instead of 4–9 isolated connection pools
//!    (region probe, startup discovery, left/right listing, checksum HEAD,
//!    S3Output), keeping TCP/TLS connections warm across phases.
//! 2. **Cached round-robin multi-IP DNS** (`CachedDnsResolver`): eliminates
//!    repeated blocking `getaddrinfo` bursts and rotates returned IPs across
//!    new TCP connections so S3/R2/MinIO frontend VIPs share the load.
//! 3. **Adaptive multi-shard pooling** (`ShardedConnector`): low concurrency
//!    (`< 32` in-flight) stays on shard 0 for 100% single-pool connection
//!    reuse; higher concurrency lazily expands up to 16 independent Hyper
//!    pools. On HTTP/2 HTTPS endpoints (where one Hyper pool opens only a
//!    single TCP connection capped at ~100 streams), this unlocks up to 16
//!    parallel TCP/H2 connections (~1,600 concurrent streams); on HTTP/1.1 it
//!    reduces Hyper's per-host pool lock contention.

use aws_smithy_http_client::proxy::ProxyConfig;
use aws_smithy_http_client::{Connector, ConnectorBuilder, tls};
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::connector_metadata::ConnectorMetadata;
use aws_smithy_runtime_api::client::dns::{DnsFuture, ResolveDns, ResolveDnsError};
use aws_smithy_runtime_api::client::http::{
    HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpClient,
    SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
use aws_smithy_runtime_api::client::runtime_components::{
    RuntimeComponents, RuntimeComponentsBuilder,
};
use aws_smithy_types::config_bag::ConfigBag;
use std::borrow::Cow;
use std::collections::HashMap;
use std::net::{IpAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::{Duration, Instant};

/// How long resolved host IPs are cached before re-querying DNS.
const DNS_CACHE_TTL: Duration = Duration::from_secs(30);
/// Idle socket retention in each Hyper pool.
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(90);
/// Maximum concurrent Hyper connector shards (each can hold its own HTTP/2 TCP
/// connection and independent HTTP/1.1 pool lock).
const MAX_SHARDS: usize = 16;
/// Target in-flight requests per shard before activating the next shard.
/// Kept below typical HTTP/2 `SETTINGS_MAX_CONCURRENT_STREAMS` (100–128) so
/// H2 endpoints scale smoothly across multiple TCP connections.
const STREAMS_PER_SHARD: usize = 32;

/// Build one shared `SharedHttpClient` for a run.
pub(crate) fn build_shared_http_client() -> SharedHttpClient {
    SharedHttpClient::new(ShardedHttpClient {
        dns: CachedDnsResolver::new(DNS_CACHE_TTL),
        proxy: ProxyConfig::from_env(),
        connectors: RwLock::new(HashMap::new()),
        validated: OnceLock::new(),
    })
}

// ── Cached round-robin DNS resolver ────────────────────────

#[derive(Debug)]
struct CachedDnsEntry {
    addrs: Vec<IpAddr>,
    expires_at: Instant,
    cursor: AtomicUsize,
}

/// DNS resolver that fast-paths IP literals, caches hostname resolutions for
/// `ttl`, and rotates multi-IP answers round-robin on every lookup.
#[derive(Clone, Debug)]
struct CachedDnsResolver {
    ttl: Duration,
    cache: Arc<RwLock<HashMap<String, CachedDnsEntry>>>,
}

impl CachedDnsResolver {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    fn lookup_cached(&self, host: &str, now: Instant) -> Option<Vec<IpAddr>> {
        let guard = self.cache.read().unwrap();
        let entry = guard.get(host)?;
        if now >= entry.expires_at || entry.addrs.is_empty() {
            return None;
        }
        Some(rotated(&entry.addrs, &entry.cursor))
    }

    fn store_and_rotate(&self, host: String, addrs: Vec<IpAddr>, now: Instant) -> Vec<IpAddr> {
        let mut guard = self.cache.write().unwrap();
        let start = guard
            .get(&host)
            .map_or(0, |old| old.cursor.load(Ordering::Relaxed));
        let entry = CachedDnsEntry {
            addrs,
            expires_at: now + self.ttl,
            cursor: AtomicUsize::new(start),
        };
        let out = rotated(&entry.addrs, &entry.cursor);
        guard.insert(host, entry);
        out
    }
}

fn rotated(addrs: &[IpAddr], cursor: &AtomicUsize) -> Vec<IpAddr> {
    let mut out = addrs.to_vec();
    if out.len() > 1 {
        let shift = cursor.fetch_add(1, Ordering::Relaxed) % out.len();
        out.rotate_left(shift);
    }
    out
}

fn parse_ip_literal(name: &str) -> Option<IpAddr> {
    let trimmed = name
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(name);
    trimmed.parse::<IpAddr>().ok()
}

impl ResolveDns for CachedDnsResolver {
    fn resolve_dns<'a>(&'a self, name: &'a str) -> DnsFuture<'a> {
        if let Some(ip) = parse_ip_literal(name) {
            return DnsFuture::ready(Ok(vec![ip]));
        }
        let now = Instant::now();
        if let Some(addrs) = self.lookup_cached(name, now) {
            return DnsFuture::ready(Ok(addrs));
        }
        let host = name.to_string();
        let this = self.clone();
        DnsFuture::new(async move {
            let resolve_host = host.clone();
            let resolved = tokio::task::spawn_blocking(move || {
                let iter = (resolve_host.as_str(), 0u16)
                    .to_socket_addrs()
                    .map_err(ResolveDnsError::new)?;
                let mut addrs = Vec::new();
                for addr in iter {
                    let ip = addr.ip();
                    if !addrs.contains(&ip) {
                        addrs.push(ip);
                    }
                }
                if addrs.is_empty() {
                    return Err(ResolveDnsError::new(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        format!("no addresses resolved for {resolve_host}"),
                    )));
                }
                Ok(addrs)
            })
            .await
            .map_err(ResolveDnsError::new)??;
            Ok(this.store_and_rotate(host, resolved, Instant::now()))
        })
    }
}

// ── Adaptive sharded HTTP client ───────────────────────────

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
struct CacheKey {
    connect_timeout: Option<Duration>,
    read_timeout: Option<Duration>,
}

impl From<&HttpConnectorSettings> for CacheKey {
    fn from(settings: &HttpConnectorSettings) -> Self {
        Self {
            connect_timeout: settings.connect_timeout(),
            read_timeout: settings.read_timeout(),
        }
    }
}

#[derive(Debug)]
struct ShardedHttpClient {
    dns: CachedDnsResolver,
    proxy: ProxyConfig,
    connectors: RwLock<HashMap<CacheKey, SharedHttpConnector>>,
    validated: OnceLock<()>,
}

impl ShardedHttpClient {
    fn make_shard_factory(
        &self,
        settings: Option<HttpConnectorSettings>,
        components: Option<&RuntimeComponents>,
    ) -> Arc<dyn Fn() -> Connector + Send + Sync> {
        let dns = self.dns.clone();
        let proxy = self.proxy.clone();
        let sleep = components.and_then(|c| c.sleep_impl());
        Arc::new(move || {
            let mut builder = ConnectorBuilder::default()
                .enable_tcp_nodelay(true)
                .pool_idle_timeout(POOL_IDLE_TIMEOUT)
                .proxy_config(proxy.clone())
                .tls_provider(tls::Provider::Rustls(
                    tls::rustls_provider::CryptoMode::AwsLc,
                ));
            builder.set_connector_settings(settings.clone());
            if let Some(sleep) = sleep.clone() {
                builder.set_sleep_impl(Some(sleep));
            }
            builder.build_with_resolver(dns.clone())
        })
    }
}

impl HttpClient for ShardedHttpClient {
    fn http_connector(
        &self,
        settings: &HttpConnectorSettings,
        components: &RuntimeComponents,
    ) -> SharedHttpConnector {
        let key = CacheKey::from(settings);
        if let Some(existing) = self.connectors.read().unwrap().get(&key).cloned() {
            return existing;
        }
        let mut cache = self.connectors.write().unwrap();
        if let Some(existing) = cache.get(&key).cloned() {
            return existing;
        }
        let factory = self.make_shard_factory(Some(settings.clone()), Some(components));
        let connector = SharedHttpConnector::new(ShardedConnector::new(factory));
        cache.insert(key, connector.clone());
        connector
    }

    fn validate_base_client_config(
        &self,
        _: &RuntimeComponentsBuilder,
        _: &ConfigBag,
    ) -> Result<(), BoxError> {
        // Trigger native root certificate initialization once per run
        // instead of rebuilding a throwaway connector for every S3 client.
        self.validated.get_or_init(|| {
            let factory = self.make_shard_factory(None, None);
            let _ = factory();
        });
        Ok(())
    }

    fn connector_metadata(&self) -> Option<ConnectorMetadata> {
        Some(ConnectorMetadata::new("hyper", Some(Cow::Borrowed("1.x"))))
    }
}

const SHARD_COLD: u8 = 0;
const SHARD_WARMING: u8 = 1;
const SHARD_WARM: u8 = 2;

struct ShardSlot {
    connector: OnceLock<Connector>,
    /// Single-flight warmup state: `COLD -> WARMING -> WARM`. Only one pioneer
    /// request opens the initial TCP+TLS+H2 connection on a cold shard while
    /// concurrent requests use already-warmed shards, avoiding a TLS handshake
    /// storm when 200+ requests burst simultaneously.
    warm_state: Arc<AtomicU8>,
}

impl ShardSlot {
    fn new() -> Self {
        Self {
            connector: OnceLock::new(),
            warm_state: Arc::new(AtomicU8::new(SHARD_COLD)),
        }
    }
}

struct ShardedConnector {
    shards: [ShardSlot; MAX_SHARDS],
    factory: Arc<dyn Fn() -> Connector + Send + Sync>,
    in_flight: Arc<AtomicUsize>,
    next: AtomicUsize,
}

impl std::fmt::Debug for ShardedConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardedConnector")
            .field("max_shards", &MAX_SHARDS)
            .field("in_flight", &self.in_flight.load(Ordering::Relaxed))
            .finish()
    }
}

impl ShardedConnector {
    fn new(factory: Arc<dyn Fn() -> Connector + Send + Sync>) -> Self {
        let shards = std::array::from_fn(|_| ShardSlot::new());
        // Pre-initialize shard 0 so the first request pays no TLS config setup.
        let _ = shards[0].connector.set(factory());
        shards[0].warm_state.store(SHARD_WARM, Ordering::Release);
        Self {
            shards,
            factory,
            in_flight: Arc::new(AtomicUsize::new(0)),
            next: AtomicUsize::new(0),
        }
    }

    /// Pick a shard index and whether this request is the single pioneer
    /// warming a cold shard.
    fn select_shard(&self, current_in_flight: usize) -> (usize, bool) {
        let desired =
            ((current_in_flight.saturating_sub(1)) / STREAMS_PER_SHARD + 1).clamp(1, MAX_SHARDS);
        if desired == 1 {
            return (0, false);
        }
        let candidate = self.next.fetch_add(1, Ordering::Relaxed) % desired;
        if candidate == 0 || self.shards[candidate].warm_state.load(Ordering::Acquire) == SHARD_WARM
        {
            return (candidate, false);
        }
        if self.shards[candidate]
            .warm_state
            .compare_exchange(
                SHARD_COLD,
                SHARD_WARMING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            return (candidate, true);
        }
        // Another pioneer is already establishing this shard's connection:
        // spread onto an already-warm shard (falling back to shard 0) so we
        // never launch dozens of parallel cold TLS handshakes on one shard.
        for step in 1..desired {
            let alt = (candidate + step) % desired;
            if self.shards[alt].warm_state.load(Ordering::Acquire) == SHARD_WARM {
                return (alt, false);
            }
        }
        (0, false)
    }
}

struct InFlightGuard {
    in_flight: Arc<AtomicUsize>,
    /// Set for the single pioneer request warming a cold shard; cleared to
    /// `SHARD_COLD` on drop if it did not complete cleanly.
    pioneer_state: Option<Arc<AtomicU8>>,
}

impl InFlightGuard {
    fn mark_warm(&mut self) {
        if let Some(state) = self.pioneer_state.take() {
            state.store(SHARD_WARM, Ordering::Release);
        }
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Some(state) = self.pioneer_state.take() {
            let _ = state.compare_exchange(
                SHARD_WARMING,
                SHARD_COLD,
                Ordering::AcqRel,
                Ordering::Relaxed,
            );
        }
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

impl HttpConnector for ShardedConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let current = self.in_flight.fetch_add(1, Ordering::Relaxed) + 1;
        let (idx, is_pioneer) = self.select_shard(current);
        let mut guard = InFlightGuard {
            in_flight: Arc::clone(&self.in_flight),
            pioneer_state: is_pioneer.then(|| Arc::clone(&self.shards[idx].warm_state)),
        };
        let connector = self.shards[idx].connector.get_or_init(|| (self.factory)());
        let fut = connector.call(request);
        HttpConnectorFuture::new(async move {
            let res = fut.await;
            if res.is_ok() {
                guard.mark_warm();
            }
            drop(guard);
            res
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    #[tokio::test]
    async fn cached_dns_fast_paths_ip_literals() {
        let dns = CachedDnsResolver::new(Duration::from_secs(30));
        let v4 = dns.resolve_dns("127.0.0.1").await.unwrap();
        assert_eq!(v4, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]);
        let v6 = dns.resolve_dns("[::1]").await.unwrap();
        assert_eq!(v6, vec![IpAddr::V6(Ipv6Addr::LOCALHOST)]);
        assert!(dns.cache.read().unwrap().is_empty());
    }

    #[test]
    fn cached_dns_rotates_multi_ip_answers_round_robin() {
        let dns = CachedDnsResolver::new(Duration::from_secs(30));
        let now = Instant::now();
        let ips = vec![
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 3)),
        ];
        let r0 = dns.store_and_rotate("s3.example.test".into(), ips.clone(), now);
        let r1 = dns.lookup_cached("s3.example.test", now).unwrap();
        let r2 = dns.lookup_cached("s3.example.test", now).unwrap();
        let r3 = dns.lookup_cached("s3.example.test", now).unwrap();
        assert_eq!(r0[0], ips[0]);
        assert_eq!(r1[0], ips[1]);
        assert_eq!(r2[0], ips[2]);
        assert_eq!(r3[0], ips[0]);
        // Expired entries miss cache.
        assert!(
            dns.lookup_cached("s3.example.test", now + Duration::from_secs(31))
                .is_none()
        );
    }

    #[test]
    fn sharded_connector_stays_single_shard_at_low_concurrency_and_expands() {
        let active_for = |in_flight: usize| {
            ((in_flight.saturating_sub(1)) / STREAMS_PER_SHARD + 1).clamp(1, MAX_SHARDS)
        };
        assert_eq!(active_for(1), 1);
        assert_eq!(active_for(32), 1);
        assert_eq!(active_for(33), 2);
        assert_eq!(active_for(128), 4);
        assert_eq!(active_for(512), 16);
        assert_eq!(active_for(2048), MAX_SHARDS);
    }

    #[test]
    fn sharded_connector_single_flight_warms_cold_shards() {
        let factory: Arc<dyn Fn() -> Connector + Send + Sync> = Arc::new(|| {
            ConnectorBuilder::default()
                .enable_tcp_nodelay(true)
                .tls_provider(tls::Provider::Rustls(
                    tls::rustls_provider::CryptoMode::AwsLc,
                ))
                .build_with_resolver(CachedDnsResolver::new(Duration::from_secs(30)))
        });
        let conn = ShardedConnector::new(factory);
        // Under a 128-request burst (`desired = 4`), each cold shard 1..3 gets
        // exactly ONE pioneer; concurrent requests fall back to warm shard 0
        // until pioneers mark their shards warm.
        let mut pioneers = [0usize; MAX_SHARDS];
        for _ in 0..40 {
            let (idx, is_pioneer) = conn.select_shard(128);
            if is_pioneer {
                pioneers[idx] += 1;
            } else {
                assert_eq!(idx, 0, "non-pioneer must stay on warm shard 0");
            }
        }
        assert_eq!(pioneers[0], 0);
        assert_eq!(pioneers[1], 1);
        assert_eq!(pioneers[2], 1);
        assert_eq!(pioneers[3], 1);
        // Once shard 1 warms up, non-pioneer traffic spreads onto it too.
        conn.shards[1]
            .warm_state
            .store(SHARD_WARM, Ordering::Release);
        let seen_shard_1 = (0..16).any(|_| conn.select_shard(128) == (1, false));
        assert!(seen_shard_1);
    }
}
