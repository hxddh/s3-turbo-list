//! Multi-VIP stale-while-revalidate DNS reservoir with IPv4/IPv6 interleaving,
//! least-loaded VIP selection, and single-IP refresh backoff.
//!
//! Cloud object stores (e.g. AWS S3) typically return a rotating subset of 1–8
//! VIPs per DNS reply with ~5 s TTL from a much larger front-end fleet. Merging
//! replies into a bounded per-host reservoir (up to `DNS_MAX_RESERVOIR_VIPS`,
//! expiring unseen VIPs after `DNS_VIP_EXPIRE`) lets high-concurrency listings
//! spread smoothly across dozens of VIPs instead of pinning all sockets onto the
//! initial cold-start reply, while single-IP endpoints (MinIO, local gateways,
//! IP literals) automatically stay quiescent with zero connection churn.

use super::{
    DNS_BAD_IP_QUARANTINE, DNS_MAX_DIAL_CANDIDATES, DNS_MAX_RESERVOIR_VIPS, DNS_REFRESH_BACKOFF,
    DNS_SINGLE_IP_MAX_REFRESH, DNS_VIP_EXPIRE, OriginPool,
};
use arc_swap::ArcSwap;
use foldhash::HashMap;
use std::net::{IpAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

// ── Multi-VIP DNS reservoir ────────────────────────────────

#[derive(Debug, Clone, Copy)]
pub(super) struct VipRecord {
    pub(super) ip: IpAddr,
    pub(super) last_seen: Instant,
    pub(super) quarantined_until: Option<Instant>,
    pub(super) in_latest_reply: bool,
}

impl VipRecord {
    #[inline]
    fn is_quarantined(&self, now: Instant) -> bool {
        self.quarantined_until.is_some_and(|until| until > now)
    }
}

#[derive(Debug)]
pub(super) struct DnsEntry {
    pub(super) vips: Vec<VipRecord>,
    pub(super) next_refresh_at: Instant,
    pub(super) unchanged_single_ip_streak: u8,
    pub(super) cursor: AtomicUsize,
    pub(super) refreshing: Arc<AtomicBool>,
    pub(super) next_retry_at: Arc<Mutex<Option<Instant>>>,
}

impl DnsEntry {
    #[inline]
    pub(super) fn healthy_count(&self, now: Instant) -> usize {
        self.vips.iter().filter(|v| !v.is_quarantined(now)).count()
    }
}

#[cfg(test)]
pub(super) type CustomDnsLookup =
    Arc<dyn Fn(&str) -> Result<Vec<IpAddr>, std::io::Error> + Send + Sync>;

#[derive(Clone)]
enum DnsBackend {
    System,
    #[cfg(test)]
    Custom(CustomDnsLookup),
}

#[derive(Clone)]
pub(super) struct DnsCache {
    refresh_interval: Duration,
    vip_expire: Duration,
    backend: DnsBackend,
    pub(super) entries: Arc<ArcSwap<HashMap<String, Arc<DnsEntry>>>>,
    write_lock: Arc<Mutex<()>>,
    pub(super) cold_flights: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
}

impl DnsCache {
    pub(super) fn new(refresh_interval: Duration) -> Self {
        Self {
            refresh_interval,
            vip_expire: DNS_VIP_EXPIRE,
            backend: DnsBackend::System,
            entries: Arc::new(ArcSwap::from_pointee(HashMap::default())),
            write_lock: Arc::new(Mutex::new(())),
            cold_flights: Arc::new(Mutex::new(HashMap::default())),
        }
    }

    #[cfg(test)]
    pub(super) fn with_custom_lookup(
        refresh_interval: Duration,
        vip_expire: Duration,
        lookup: CustomDnsLookup,
    ) -> Self {
        Self {
            refresh_interval,
            vip_expire,
            backend: DnsBackend::Custom(lookup),
            entries: Arc::new(ArcSwap::from_pointee(HashMap::default())),
            write_lock: Arc::new(Mutex::new(())),
            cold_flights: Arc::new(Mutex::new(HashMap::default())),
        }
    }

    async fn lookup(&self, host: String) -> Result<Vec<IpAddr>, std::io::Error> {
        match &self.backend {
            DnsBackend::System => blocking_lookup(host).await,
            #[cfg(test)]
            DnsBackend::Custom(f) => f(&host),
        }
    }

    /// Resolve `host`, returning `(dial_candidates, healthy_vip_count)`.
    /// When `vip_loads` is non-empty (H2 scale/rotation dials), healthy VIPs
    /// are ordered by least active connections first while preserving RR order
    /// across ties.
    pub(super) async fn resolve_balanced(
        &self,
        host: &str,
        vip_loads: &[(IpAddr, usize)],
    ) -> Result<(Vec<IpAddr>, usize), std::io::Error> {
        let trimmed = host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host);
        if let Ok(ip) = trimmed.parse::<IpAddr>() {
            return Ok((vec![ip], 1));
        }

        let now = Instant::now();
        if let Some(entry) = self.entries.load().get(host) {
            let addrs = select_ips_balanced(entry, now, vip_loads);
            let healthy = entry.healthy_count(now);
            self.maybe_spawn_refresh(host, entry, now, None);
            return Ok((addrs, healthy));
        }

        // Per-hostname single-flight cold lookup with RAII cleanup so entries
        // never leak on cancellation or contended cache hits.
        struct ColdFlightGuard<'a> {
            map: &'a Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
            host: &'a str,
            lock: Arc<tokio::sync::Mutex<()>>,
        }
        impl Drop for ColdFlightGuard<'_> {
            fn drop(&mut self) {
                let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(cur) = map.get(self.host)
                    && Arc::ptr_eq(cur, &self.lock)
                    && Arc::strong_count(&self.lock) == 2
                {
                    map.remove(self.host);
                }
            }
        }
        let host_lock = {
            let mut map = self.cold_flights.lock().unwrap_or_else(|e| e.into_inner());
            Arc::clone(
                map.entry(host.to_string())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        let guard = ColdFlightGuard {
            map: &self.cold_flights,
            host,
            lock: host_lock,
        };
        let _flight = guard.lock.lock().await;
        if let Some(entry) = self.entries.load().get(host) {
            let now = Instant::now();
            return Ok((
                select_ips_balanced(entry, now, vip_loads),
                entry.healthy_count(now),
            ));
        }
        let lookup_res = self.lookup(host.to_string()).await;
        lookup_res.map(|fresh| self.store_balanced(host.to_string(), fresh, vip_loads))
    }

    #[cfg(test)]
    pub(super) async fn resolve(&self, host: &str) -> Result<Vec<IpAddr>, std::io::Error> {
        self.resolve_balanced(host, &[])
            .await
            .map(|(addrs, _)| addrs)
    }

    /// Demand-driven background refresh triggered coarsely from active request
    /// traffic so long-lived keep-alive/H2 pools keep discovering rotating
    /// cloud VIPs even when no new TCP dials occur.
    pub(super) fn maybe_refresh_and_sync(&self, host: &str, pool: &Arc<OriginPool>) {
        if pool.is_ip_literal() {
            return;
        }
        let now = Instant::now();
        let entries = self.entries.load();
        let Some(entry) = entries.get(host) else {
            return;
        };
        pool.set_healthy_vips(entry.healthy_count(now));
        self.maybe_spawn_refresh(host, entry, now, Some(Arc::clone(pool)));
    }

    fn maybe_spawn_refresh(
        &self,
        host: &str,
        entry: &Arc<DnsEntry>,
        now: Instant,
        sync_pool: Option<Arc<OriginPool>>,
    ) {
        if now < entry.next_refresh_at {
            return;
        }
        let retry_ok = entry
            .next_retry_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none_or(|t| now >= t);
        if !retry_ok || entry.refreshing.swap(true, Ordering::AcqRel) {
            return;
        }
        let this = self.clone();
        let host_owned = host.to_string();
        let refreshing = Arc::clone(&entry.refreshing);
        let next_retry_at = Arc::clone(&entry.next_retry_at);
        tokio::spawn(async move {
            match this.lookup(host_owned.clone()).await {
                Ok(fresh) => {
                    let (_, healthy) = this.store_balanced(host_owned, fresh, &[]);
                    if let Some(pool) = sync_pool {
                        pool.set_healthy_vips(healthy);
                    }
                }
                Err(_) => {
                    *next_retry_at.lock().unwrap_or_else(|e| e.into_inner()) =
                        Some(Instant::now() + DNS_REFRESH_BACKOFF);
                }
            }
            refreshing.store(false, Ordering::Release);
        });
    }

    /// Merge `addrs` into the host's VIP reservoir (never wiping still-fresh
    /// VIPs discovered on recent rounds), enforce `DNS_MAX_RESERVOIR_VIPS`,
    /// interleave IPv4/IPv6, and apply single-IP refresh backoff.
    pub(super) fn store_at(
        &self,
        host: String,
        addrs: Vec<IpAddr>,
        now: Instant,
        vip_loads: &[(IpAddr, usize)],
    ) -> (Vec<IpAddr>, usize) {
        let mut dedup_fresh: Vec<IpAddr> = Vec::with_capacity(addrs.len());
        for ip in addrs {
            if !dedup_fresh.contains(&ip) {
                dedup_fresh.push(ip);
            }
        }
        let _guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let old = self.entries.load();
        let prev = old.get(&host);

        let mut merged: Vec<VipRecord> = Vec::new();
        let prev_single_ip = prev.and_then(|e| (e.vips.len() == 1).then_some(e.vips[0].ip));
        let prev_streak = prev.map_or(0, |e| e.unchanged_single_ip_streak);

        // 1. Insert or refresh all VIPs from the latest reply.
        for &ip in &dedup_fresh {
            let existing_q = prev.and_then(|e| {
                e.vips
                    .iter()
                    .find(|v| v.ip == ip)
                    .and_then(|v| v.quarantined_until.filter(|&u| u > now))
            });
            merged.push(VipRecord {
                ip,
                last_seen: now,
                quarantined_until: existing_q,
                in_latest_reply: true,
            });
        }

        // 2. Retain recently seen prior VIPs (reservoir accumulation) while
        //    they are still within `vip_expire` and not quarantined.
        if let Some(prev_entry) = prev {
            for rec in &prev_entry.vips {
                if !dedup_fresh.contains(&rec.ip)
                    && now.duration_since(rec.last_seen) <= self.vip_expire
                    && !rec.is_quarantined(now)
                {
                    merged.push(VipRecord {
                        ip: rec.ip,
                        last_seen: rec.last_seen,
                        quarantined_until: None,
                        in_latest_reply: false,
                    });
                }
            }
        }

        // 3. Enforce bounded reservoir capacity (evict oldest unseen VIPs first).
        if merged.len() > DNS_MAX_RESERVOIR_VIPS {
            merged.sort_by(|a, b| {
                b.in_latest_reply
                    .cmp(&a.in_latest_reply)
                    .then_with(|| b.last_seen.cmp(&a.last_seen))
            });
            merged.truncate(DNS_MAX_RESERVOIR_VIPS);
        }

        let interleaved = interleave_vip_families(merged);
        let unchanged_single = interleaved.len() == 1 && prev_single_ip == Some(interleaved[0].ip);
        let streak = if unchanged_single {
            prev_streak.saturating_add(1)
        } else {
            0
        };
        let next_interval = if unchanged_single {
            let mult = match streak {
                1 => 3u32,
                _ => 6u32,
            };
            self.refresh_interval
                .saturating_mul(mult)
                .min(DNS_SINGLE_IP_MAX_REFRESH)
        } else {
            self.refresh_interval
        };
        let start = prev.map_or(0, |e| e.cursor.load(Ordering::Relaxed));
        let entry = Arc::new(DnsEntry {
            vips: interleaved,
            next_refresh_at: now + next_interval,
            unchanged_single_ip_streak: streak,
            cursor: AtomicUsize::new(start),
            refreshing: Arc::new(AtomicBool::new(false)),
            next_retry_at: Arc::new(Mutex::new(None)),
        });
        let healthy = entry.healthy_count(now);
        let out = select_ips_balanced(&entry, now, vip_loads);
        let mut next = (**old).clone();
        next.insert(host, entry);
        self.entries.store(Arc::new(next));
        (out, healthy)
    }

    pub(super) fn store_balanced(
        &self,
        host: String,
        addrs: Vec<IpAddr>,
        vip_loads: &[(IpAddr, usize)],
    ) -> (Vec<IpAddr>, usize) {
        self.store_at(host, addrs, Instant::now(), vip_loads)
    }

    #[cfg(test)]
    pub(super) fn store(&self, host: String, addrs: Vec<IpAddr>) -> Vec<IpAddr> {
        self.store_at(host, addrs, Instant::now(), &[]).0
    }

    /// Quarantine (or evict if absent from the latest DNS reply) a failed or
    /// slow-losing VIP so subsequent connects prefer healthy VIPs.
    /// Returns the updated healthy VIP count (if host was cached).
    pub(super) fn note_failure(&self, host: &str, bad_ip: IpAddr) -> Option<usize> {
        let _guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let old = self.entries.load();
        let entry = old.get(host)?;
        let now = Instant::now();
        if entry.vips.len() <= 1 || !entry.vips.iter().any(|v| v.ip == bad_ip) {
            return Some(entry.healthy_count(now));
        }
        let until = now + DNS_BAD_IP_QUARANTINE;
        let mut vips: Vec<VipRecord> = Vec::with_capacity(entry.vips.len());
        for &rec in &entry.vips {
            if rec.ip == bad_ip {
                if rec.in_latest_reply {
                    vips.push(VipRecord {
                        quarantined_until: Some(until),
                        ..rec
                    });
                }
                // VIP absent from latest DNS reply failed: evict immediately.
            } else {
                vips.push(VipRecord {
                    quarantined_until: rec.quarantined_until.filter(|&u| u > now),
                    ..rec
                });
            }
        }
        if vips.is_empty() {
            // Never empty out the sole remaining address.
            vips.push(VipRecord {
                ip: bad_ip,
                last_seen: now,
                quarantined_until: Some(until),
                in_latest_reply: true,
            });
        }
        let updated = Arc::new(DnsEntry {
            vips,
            next_refresh_at: entry.next_refresh_at,
            unchanged_single_ip_streak: entry.unchanged_single_ip_streak,
            cursor: AtomicUsize::new(entry.cursor.load(Ordering::Relaxed)),
            refreshing: Arc::clone(&entry.refreshing),
            next_retry_at: Arc::clone(&entry.next_retry_at),
        });
        let healthy = updated.healthy_count(now);
        let mut next = (**old).clone();
        next.insert(host.to_string(), updated);
        self.entries.store(Arc::new(next));
        Some(healthy)
    }
}

/// Interleave IPv4 and IPv6 VIP records (RFC 8305 style) so a blackholed
/// address family never blocks all attempts before trying the other family.
fn interleave_vip_families(vips: Vec<VipRecord>) -> Vec<VipRecord> {
    let mut v4 = Vec::with_capacity(vips.len());
    let mut v6 = Vec::with_capacity(vips.len());
    for rec in vips {
        if rec.ip.is_ipv4() {
            v4.push(rec);
        } else {
            v6.push(rec);
        }
    }
    if v4.is_empty() {
        return v6;
    }
    if v6.is_empty() {
        return v4;
    }
    let mut out = Vec::with_capacity(v4.len() + v6.len());
    let mut i4 = v4.into_iter();
    let mut i6 = v6.into_iter();
    loop {
        let a = i4.next();
        let b = i6.next();
        if let Some(rec) = a {
            out.push(rec);
        }
        if let Some(rec) = b {
            out.push(rec);
        }
        if a.is_none() && b.is_none() {
            break;
        }
    }
    out
}

/// Rotate healthy VIPs ahead of any temporarily quarantined/blackholed VIPs,
/// optionally sorting healthy VIPs by least active connections (`vip_loads`)
/// and capping the returned Happy Eyeballs list to `DNS_MAX_DIAL_CANDIDATES`.
pub(super) fn select_ips_balanced(
    entry: &DnsEntry,
    now: Instant,
    vip_loads: &[(IpAddr, usize)],
) -> Vec<IpAddr> {
    let mut healthy = Vec::with_capacity(entry.vips.len());
    let mut bad = Vec::new();
    for rec in &entry.vips {
        if rec.is_quarantined(now) {
            bad.push(rec.ip);
        } else {
            healthy.push(rec.ip);
        }
    }
    if healthy.len() > 1 {
        let shift = entry.cursor.fetch_add(1, Ordering::Relaxed) % healthy.len();
        healthy.rotate_left(shift);
        if !vip_loads.is_empty() {
            let load_of = |ip: IpAddr| -> usize {
                vip_loads
                    .iter()
                    .find_map(|&(k, c)| (k == ip).then_some(c))
                    .unwrap_or(0)
            };
            healthy.sort_by_key(|&ip| load_of(ip));
        }
    } else if healthy.is_empty() && bad.len() > 1 {
        let shift = entry.cursor.fetch_add(1, Ordering::Relaxed) % bad.len();
        bad.rotate_left(shift);
    }
    healthy.extend(bad);
    if healthy.len() > DNS_MAX_DIAL_CANDIDATES {
        // Keep both address families represented in the capped Happy Eyeballs
        // candidate window when the reservoir contains both IPv4 and IPv6.
        let has_v4_prefix = healthy[..DNS_MAX_DIAL_CANDIDATES]
            .iter()
            .any(IpAddr::is_ipv4);
        let has_v6_prefix = healthy[..DNS_MAX_DIAL_CANDIDATES]
            .iter()
            .any(IpAddr::is_ipv6);
        let alt_idx = if !has_v6_prefix {
            healthy[DNS_MAX_DIAL_CANDIDATES..]
                .iter()
                .position(IpAddr::is_ipv6)
                .map(|i| i + DNS_MAX_DIAL_CANDIDATES)
        } else if !has_v4_prefix {
            healthy[DNS_MAX_DIAL_CANDIDATES..]
                .iter()
                .position(IpAddr::is_ipv4)
                .map(|i| i + DNS_MAX_DIAL_CANDIDATES)
        } else {
            None
        };
        if let Some(idx) = alt_idx {
            healthy.swap(DNS_MAX_DIAL_CANDIDATES - 1, idx);
        }
        healthy.truncate(DNS_MAX_DIAL_CANDIDATES);
    }
    healthy
}

#[cfg(test)]
pub(super) fn select_ips(entry: &DnsEntry, now: Instant) -> Vec<IpAddr> {
    select_ips_balanced(entry, now, &[])
}

async fn blocking_lookup(host: String) -> Result<Vec<IpAddr>, std::io::Error> {
    tokio::task::spawn_blocking(move || {
        let iter = (host.as_str(), 0u16).to_socket_addrs()?;
        let mut addrs = Vec::new();
        for addr in iter {
            let ip = addr.ip();
            if !addrs.contains(&ip) {
                addrs.push(ip);
            }
        }
        if addrs.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("no addresses resolved for {host}"),
            ));
        }
        Ok(addrs)
    })
    .await
    .map_err(|e| std::io::Error::other(format!("DNS task failed: {e}")))?
}
