//! Stale-while-revalidate DNS cache with multi-IP round-robin rotation.

use super::{DNS_BAD_IP_QUARANTINE, DNS_REFRESH_BACKOFF};
use arc_swap::ArcSwap;
use foldhash::HashMap;
use std::net::{IpAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

// ── Stale-while-revalidate DNS cache ───────────────────────

#[derive(Debug)]
pub(super) struct DnsEntry {
    pub(super) addrs: Vec<IpAddr>,
    /// Recently failed/blackholed VIPs quarantined until `Instant`.
    pub(super) quarantined: Vec<(IpAddr, Instant)>,
    pub(super) expires_at: Instant,
    pub(super) cursor: AtomicUsize,
    pub(super) refreshing: Arc<AtomicBool>,
    pub(super) next_retry_at: Arc<Mutex<Option<Instant>>>,
}

#[derive(Clone)]
pub(super) struct DnsCache {
    ttl: Duration,
    pub(super) entries: Arc<ArcSwap<HashMap<String, Arc<DnsEntry>>>>,
    write_lock: Arc<Mutex<()>>,
    pub(super) cold_flights: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
}

impl DnsCache {
    pub(super) fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: Arc::new(ArcSwap::from_pointee(HashMap::default())),
            write_lock: Arc::new(Mutex::new(())),
            cold_flights: Arc::new(Mutex::new(HashMap::default())),
        }
    }

    pub(super) async fn resolve(&self, host: &str) -> Result<Vec<IpAddr>, std::io::Error> {
        let trimmed = host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host);
        if let Ok(ip) = trimmed.parse::<IpAddr>() {
            return Ok(vec![ip]);
        }

        let now = Instant::now();
        if let Some(entry) = self.entries.load().get(host) {
            let addrs = select_ips(entry, now);
            if now >= entry.expires_at {
                let retry_ok = entry
                    .next_retry_at
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_none_or(|t| now >= t);
                if retry_ok && !entry.refreshing.swap(true, Ordering::AcqRel) {
                    let this = self.clone();
                    let host_owned = host.to_string();
                    let refreshing = Arc::clone(&entry.refreshing);
                    let next_retry_at = Arc::clone(&entry.next_retry_at);
                    tokio::spawn(async move {
                        match blocking_lookup(host_owned.clone()).await {
                            Ok(fresh) => {
                                this.store(host_owned, fresh);
                            }
                            Err(_) => {
                                *next_retry_at.lock().unwrap_or_else(|e| e.into_inner()) =
                                    Some(Instant::now() + DNS_REFRESH_BACKOFF);
                            }
                        }
                        refreshing.store(false, Ordering::Release);
                    });
                }
            }
            return Ok(addrs);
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
            return Ok(select_ips(entry, Instant::now()));
        }
        let lookup_res = blocking_lookup(host.to_string()).await;
        lookup_res.map(|fresh| self.store(host.to_string(), fresh))
    }

    pub(super) fn store(&self, host: String, addrs: Vec<IpAddr>) -> Vec<IpAddr> {
        let interleaved = interleave_ip_families(addrs);
        let _guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let old = self.entries.load();
        let now = Instant::now();
        let (start, quarantined) = old.get(&host).map_or((0, Vec::new()), |e| {
            let q = e
                .quarantined
                .iter()
                .copied()
                .filter(|(ip, until)| *until > now && interleaved.contains(ip))
                .collect();
            (e.cursor.load(Ordering::Relaxed), q)
        });
        let entry = Arc::new(DnsEntry {
            addrs: interleaved,
            quarantined,
            expires_at: now + self.ttl,
            cursor: AtomicUsize::new(start),
            refreshing: Arc::new(AtomicBool::new(false)),
            next_retry_at: Arc::new(Mutex::new(None)),
        });
        let out = select_ips(&entry, now);
        let mut next = (**old).clone();
        next.insert(host, entry);
        self.entries.store(Arc::new(next));
        out
    }

    /// Quarantine a failed or slow-losing VIP for `DNS_BAD_IP_QUARANTINE` so
    /// subsequent connects prefer healthy VIPs without burning 250ms per dial.
    pub(super) fn note_failure(&self, host: &str, bad_ip: IpAddr) {
        let _guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let old = self.entries.load();
        let Some(entry) = old.get(host) else { return };
        if entry.addrs.len() <= 1 || !entry.addrs.contains(&bad_ip) {
            return;
        }
        let now = Instant::now();
        let until = now + DNS_BAD_IP_QUARANTINE;
        let mut quarantined: Vec<(IpAddr, Instant)> = entry
            .quarantined
            .iter()
            .copied()
            .filter(|(ip, exp)| *ip != bad_ip && *exp > now)
            .collect();
        quarantined.push((bad_ip, until));
        let mut next = (**old).clone();
        next.insert(
            host.to_string(),
            Arc::new(DnsEntry {
                addrs: entry.addrs.clone(),
                quarantined,
                expires_at: entry.expires_at,
                cursor: AtomicUsize::new(entry.cursor.load(Ordering::Relaxed)),
                refreshing: Arc::clone(&entry.refreshing),
                next_retry_at: Arc::clone(&entry.next_retry_at),
            }),
        );
        self.entries.store(Arc::new(next));
    }
}

/// Interleave IPv4 and IPv6 addresses (RFC 8305 style) so a blackholed address
/// family never blocks all attempts before trying the other family.
fn interleave_ip_families(addrs: Vec<IpAddr>) -> Vec<IpAddr> {
    let mut v4 = Vec::with_capacity(addrs.len());
    let mut v6 = Vec::with_capacity(addrs.len());
    for ip in addrs {
        if ip.is_ipv4() {
            v4.push(ip);
        } else {
            v6.push(ip);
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
        if let Some(ip) = a {
            out.push(ip);
        }
        if let Some(ip) = b {
            out.push(ip);
        }
        if a.is_none() && b.is_none() {
            break;
        }
    }
    out
}

/// Rotate healthy VIPs ahead of any temporarily quarantined/blackholed VIPs.
pub(super) fn select_ips(entry: &DnsEntry, now: Instant) -> Vec<IpAddr> {
    let mut healthy = Vec::with_capacity(entry.addrs.len());
    let mut bad = Vec::new();
    for &ip in &entry.addrs {
        if entry
            .quarantined
            .iter()
            .any(|&(q_ip, until)| q_ip == ip && until > now)
        {
            bad.push(ip);
        } else {
            healthy.push(ip);
        }
    }
    if healthy.len() > 1 {
        let shift = entry.cursor.fetch_add(1, Ordering::Relaxed) % healthy.len();
        healthy.rotate_left(shift);
    } else if healthy.is_empty() && bad.len() > 1 {
        let shift = entry.cursor.fetch_add(1, Ordering::Relaxed) % bad.len();
        bad.rotate_left(shift);
    }
    healthy.extend(bad);
    healthy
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
