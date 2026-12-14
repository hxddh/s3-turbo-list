//! Bounded Space-Saving heavy-hitter prefix tracker (`PrefixStats`).
//!
//! Tracks at most `PREFIX_SKETCH_CAPACITY` (256) prefixes per worker in a
//! cache-resident fixed-size open-addressed table (`[u16; 1024]`, 2 KiB, <=25%
//! load factor) paired with a 256-slot indexed binary min-heap, a 1-slot MRU
//! shortcut, and in-place `String` buffer reuse on eviction (zero heap
//! allocations in steady state even on million-unique-prefix buckets).

use std::collections::HashMap;
use std::hash::BuildHasher;

use crate::core;

/// Hard cap on tracked prefixes per worker (Space-Saving heavy-hitter sketch).
/// Exact for buckets with <= 256 unique prefixes; caps RAM at ~24 KiB/worker on
/// buckets with millions of unique directories (e.g. UUID/date-per-object).
pub(super) const PREFIX_SKETCH_CAPACITY: usize = 256;

/// Power-of-two open-addressed index table (<= 25% load factor -> ~1.15 avg
/// probe length, 2 KiB fits cleanly in L1 cache).
const PREFIX_TABLE_SIZE: usize = 1024;
const PREFIX_TABLE_MASK: usize = PREFIX_TABLE_SIZE - 1;
const EMPTY_SLOT: u16 = u16::MAX;

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct PrefixAggregate {
    /// Space-Saving upper bound used for eviction & parallel merge ordering
    /// (true count <= `est_objects`, guaranteeing heavy hitters > N/k survive).
    pub(super) est_objects: usize,
    /// Exact observed object count while tracked in the sketch.
    pub(super) objects: usize,
    /// Exact observed byte total while tracked in the sketch.
    pub(super) bytes: u64,
}

impl PrefixAggregate {
    #[inline]
    fn evict_key(self) -> (usize, usize, u64) {
        (self.est_objects, self.objects, self.bytes)
    }
}

/// Hot per-slot metadata stored separately from `prefixes` (SoA layout).
#[derive(Debug, Clone, Copy)]
struct PrefixSlotMeta {
    agg: PrefixAggregate,
    hash: u64,
    heap_pos: u16,
}

/// Bounded heavy-hitter prefix tracker backed by a 256-slot indexed binary
/// min-heap (O(1) victim lookup, O(log 256) <= 8 comparisons on hit/evict),
/// a 1-slot MRU cache, and a 2 KiB open-addressed index table with
/// backward-shift deletion.
#[derive(Debug)]
pub(super) struct PrefixStats {
    slots: Vec<PrefixSlotMeta>,
    prefixes: Vec<String>,
    /// Binary min-heap of slot indices ordered by `PrefixAggregate::evict_key()`.
    heap: Vec<u16>,
    /// Open-addressed hash table mapping hash bucket -> slot index (`EMPTY_SLOT` if empty).
    /// Lazily allocated to `PREFIX_TABLE_SIZE` on first insert so default empty
    /// instances allocate 0 bytes.
    table: Vec<u16>,
    hasher: foldhash::fast::RandomState,
    /// Most recently touched slot index (`EMPTY_SLOT` when unset).
    last_slot: u16,
    pub(super) total_objects: usize,
    pub(super) total_bytes: u64,
}

impl Default for PrefixStats {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            prefixes: Vec::new(),
            heap: Vec::new(),
            table: Vec::new(),
            hasher: foldhash::fast::RandomState::default(),
            last_slot: EMPTY_SLOT,
            total_objects: 0,
            total_bytes: 0,
        }
    }
}

impl PrefixStats {
    #[inline]
    pub(super) fn len(&self) -> usize {
        self.slots.len()
    }

    #[inline]
    fn min_est(&self) -> usize {
        if self.slots.len() < PREFIX_SKETCH_CAPACITY {
            return 0;
        }
        self.heap
            .first()
            .map_or(0, |&slot_idx| self.slots[slot_idx as usize].agg.est_objects)
    }

    #[inline]
    fn ensure_table(&mut self) {
        if self.table.is_empty() {
            self.table = vec![EMPTY_SLOT; PREFIX_TABLE_SIZE];
        }
    }

    #[inline]
    fn table_insert(&mut self, hash: u64, slot_idx: u16) {
        let mut pos = (hash as usize) & PREFIX_TABLE_MASK;
        while self.table[pos] != EMPTY_SLOT {
            pos = (pos + 1) & PREFIX_TABLE_MASK;
        }
        self.table[pos] = slot_idx;
    }

    /// Delete `target_slot` from the open-addressed table using Knuth /
    /// Robin-Hood backward shift (zero tombstones; preserves linear probe chains).
    #[inline]
    fn table_remove(&mut self, hash: u64, target_slot: u16) {
        let mut pos = (hash as usize) & PREFIX_TABLE_MASK;
        loop {
            let entry = self.table[pos];
            if entry == target_slot {
                break;
            }
            debug_assert_ne!(entry, EMPTY_SLOT, "target_slot must exist in table");
            pos = (pos + 1) & PREFIX_TABLE_MASK;
        }
        let mut hole = pos;
        let mut cur = (hole + 1) & PREFIX_TABLE_MASK;
        loop {
            let entry = self.table[cur];
            if entry == EMPTY_SLOT {
                self.table[hole] = EMPTY_SLOT;
                return;
            }
            let ideal = (self.slots[entry as usize].hash as usize) & PREFIX_TABLE_MASK;
            let dist_cur = cur.wrapping_sub(ideal) & PREFIX_TABLE_MASK;
            let dist_hole = hole.wrapping_sub(ideal) & PREFIX_TABLE_MASK;
            if dist_hole < dist_cur {
                self.table[hole] = entry;
                hole = cur;
            }
            cur = (cur + 1) & PREFIX_TABLE_MASK;
        }
    }

    #[inline]
    fn sift_up(&mut self, mut pos: usize) {
        let slot_idx = self.heap[pos];
        let key = self.slots[slot_idx as usize].agg.evict_key();
        while pos > 0 {
            let parent = (pos - 1) >> 1;
            let parent_slot = self.heap[parent];
            if self.slots[parent_slot as usize].agg.evict_key() <= key {
                break;
            }
            self.heap[pos] = parent_slot;
            self.slots[parent_slot as usize].heap_pos = pos as u16;
            pos = parent;
        }
        self.heap[pos] = slot_idx;
        self.slots[slot_idx as usize].heap_pos = pos as u16;
    }

    #[inline]
    fn sift_down(&mut self, mut pos: usize) {
        let len = self.heap.len();
        let slot_idx = self.heap[pos];
        let key = self.slots[slot_idx as usize].agg.evict_key();
        loop {
            let left = (pos << 1) + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let mut best = left;
            let mut best_slot = self.heap[left];
            let mut best_key = self.slots[best_slot as usize].agg.evict_key();
            if right < len {
                let right_slot = self.heap[right];
                let right_key = self.slots[right_slot as usize].agg.evict_key();
                if right_key < best_key {
                    best = right;
                    best_slot = right_slot;
                    best_key = right_key;
                }
            }
            if key <= best_key {
                break;
            }
            self.heap[pos] = best_slot;
            self.slots[best_slot as usize].heap_pos = pos as u16;
            pos = best;
        }
        self.heap[pos] = slot_idx;
        self.slots[slot_idx as usize].heap_pos = pos as u16;
    }

    #[inline]
    pub(super) fn add_run(&mut self, prefix: &str, objects: usize, bytes: u64) {
        self.total_objects += objects;
        self.total_bytes = self.total_bytes.saturating_add(bytes);

        // 1-slot MRU shortcut: zero hashing on consecutive or repeated hits.
        if self.last_slot != EMPTY_SLOT {
            let idx = self.last_slot as usize;
            if self.prefixes[idx].as_str() == prefix {
                let slot = &mut self.slots[idx];
                slot.agg.est_objects = slot.agg.est_objects.saturating_add(objects);
                slot.agg.objects += objects;
                slot.agg.bytes = slot.agg.bytes.saturating_add(bytes);
                let hp = slot.heap_pos as usize;
                self.sift_down(hp);
                return;
            }
        }

        self.ensure_table();
        let hash = self.hasher.hash_one(prefix);
        let mut pos = (hash as usize) & PREFIX_TABLE_MASK;
        let empty_pos = loop {
            let entry = self.table[pos];
            if entry == EMPTY_SLOT {
                break pos;
            }
            let idx = entry as usize;
            if self.slots[idx].hash == hash && self.prefixes[idx].as_str() == prefix {
                let slot = &mut self.slots[idx];
                slot.agg.est_objects = slot.agg.est_objects.saturating_add(objects);
                slot.agg.objects += objects;
                slot.agg.bytes = slot.agg.bytes.saturating_add(bytes);
                let hp = slot.heap_pos as usize;
                self.sift_down(hp);
                self.last_slot = entry;
                return;
            }
            pos = (pos + 1) & PREFIX_TABLE_MASK;
        };

        if self.slots.len() < PREFIX_SKETCH_CAPACITY {
            let slot_idx = self.slots.len() as u16;
            let hp = self.heap.len();
            self.slots.push(PrefixSlotMeta {
                agg: PrefixAggregate {
                    est_objects: objects,
                    objects,
                    bytes,
                },
                hash,
                heap_pos: hp as u16,
            });
            self.prefixes.push(prefix.to_owned());
            self.heap.push(slot_idx);
            self.table[empty_pos] = slot_idx;
            self.sift_up(hp);
            self.last_slot = slot_idx;
            return;
        }

        // Classic Space-Saving (Metwally et al.): O(1) victim lookup at heap[0],
        // single-copy in-place String reuse, backward-shift delete, O(log 256) sift_down.
        let victim_idx = self.heap[0];
        let v = victim_idx as usize;
        let old_hash = self.slots[v].hash;
        let min_est = self.slots[v].agg.est_objects;
        self.table_remove(old_hash, victim_idx);
        let buf = &mut self.prefixes[v];
        buf.clear();
        buf.push_str(prefix);
        if buf.capacity() > 512 && buf.capacity() > buf.len().saturating_mul(4) {
            buf.shrink_to(buf.len().max(64));
        }
        self.slots[v].hash = hash;
        self.slots[v].agg = PrefixAggregate {
            est_objects: min_est.saturating_add(objects),
            objects,
            bytes,
        };
        self.table_insert(hash, victim_idx);
        self.sift_down(0);
        self.last_slot = victim_idx;
    }

    fn rebuild_from_entries(
        &mut self,
        entries: impl IntoIterator<Item = (String, PrefixAggregate)>,
    ) {
        self.slots.clear();
        self.prefixes.clear();
        self.heap.clear();
        self.last_slot = EMPTY_SLOT;
        self.ensure_table();
        self.table.fill(EMPTY_SLOT);
        for (prefix, agg) in entries {
            let slot_idx = self.slots.len() as u16;
            let hash = self.hasher.hash_one(prefix.as_str());
            self.slots.push(PrefixSlotMeta {
                agg,
                hash,
                heap_pos: slot_idx,
            });
            self.prefixes.push(prefix);
            self.heap.push(slot_idx);
            self.table_insert(hash, slot_idx);
        }
        // Floyd bottom-up heapify in O(K).
        for pos in (0..self.heap.len() / 2).rev() {
            self.sift_down(pos);
        }
    }

    /// Parallel Space-Saving merge (Cafaro et al.): preserves the upper-bound
    /// heavy-hitter guarantee across independent worker sketches.
    pub(super) fn merge(&mut self, other: PrefixStats) {
        self.total_objects += other.total_objects;
        self.total_bytes = self.total_bytes.saturating_add(other.total_bytes);
        if self.slots.is_empty() {
            self.slots = other.slots;
            self.prefixes = other.prefixes;
            self.heap = other.heap;
            self.table = other.table;
            self.hasher = other.hasher;
            self.last_slot = other.last_slot;
            return;
        }
        if other.slots.is_empty() {
            return;
        }
        let min_self = self.min_est();
        let min_other = other.min_est();

        // Keys only in `self` receive `min_other` as their conservative upper
        // bound from `other`; keys present in both sum both estimates and exact counts.
        let mut merged: HashMap<String, PrefixAggregate, foldhash::fast::RandomState> =
            HashMap::with_capacity_and_hasher(
                self.slots.len() + other.slots.len(),
                foldhash::fast::RandomState::default(),
            );
        for (slot, prefix) in self.slots.drain(..).zip(self.prefixes.drain(..)) {
            let mut agg = slot.agg;
            agg.est_objects = agg.est_objects.saturating_add(min_other);
            merged.insert(prefix, agg);
        }
        for (slot, prefix) in other.slots.into_iter().zip(other.prefixes) {
            if let Some(entry) = merged.get_mut(&prefix) {
                // Subtract the placeholder `min_other` before adding the exact `agg.est_objects`.
                entry.est_objects = entry
                    .est_objects
                    .saturating_sub(min_other)
                    .saturating_add(slot.agg.est_objects);
                entry.objects += slot.agg.objects;
                entry.bytes = entry.bytes.saturating_add(slot.agg.bytes);
            } else {
                merged.insert(
                    prefix,
                    PrefixAggregate {
                        est_objects: slot.agg.est_objects.saturating_add(min_self),
                        objects: slot.agg.objects,
                        bytes: slot.agg.bytes,
                    },
                );
            }
        }
        if merged.len() > PREFIX_SKETCH_CAPACITY {
            let mut ranked: Vec<(String, PrefixAggregate)> = merged.into_iter().collect();
            let cmp = |a: &(String, PrefixAggregate), b: &(String, PrefixAggregate)| {
                b.1.est_objects
                    .cmp(&a.1.est_objects)
                    .then_with(|| b.1.objects.cmp(&a.1.objects))
                    .then_with(|| b.1.bytes.cmp(&a.1.bytes))
                    .then_with(|| a.0.cmp(&b.0))
            };
            ranked.select_nth_unstable_by(PREFIX_SKETCH_CAPACITY, cmp);
            ranked.truncate(PREFIX_SKETCH_CAPACITY);
            self.rebuild_from_entries(ranked);
        } else {
            self.rebuild_from_entries(merged);
        }
    }

    pub(super) fn top_prefixes(&self, limit: usize) -> Vec<core::PrefixMetric> {
        let mut entries: Vec<(&str, usize, u64)> = self
            .prefixes
            .iter()
            .zip(&self.slots)
            .map(|(prefix, slot)| (prefix.as_str(), slot.agg.objects, slot.agg.bytes))
            .collect();
        let rank = |a: &(&str, usize, u64), b: &(&str, usize, u64)| {
            b.1.cmp(&a.1)
                .then_with(|| b.2.cmp(&a.2))
                .then_with(|| a.0.cmp(b.0))
        };
        let limit = limit.min(entries.len());
        if limit < entries.len() {
            entries.select_nth_unstable_by(limit, rank);
            entries.truncate(limit);
        }
        entries.sort_unstable_by(rank);
        entries
            .into_iter()
            .map(|(prefix, objects, bytes)| core::PrefixMetric {
                prefix: prefix.to_string(),
                objects,
                bytes,
            })
            .collect()
    }
}

/// Prefix accounting that coalesces runs of equal prefixes. Listing batches
/// arrive in S3 key order, so consecutive objects overwhelmingly share a
/// prefix; folding a whole run into one sketch update replaces the per-object
/// hash lookup with a per-object string compare against a reused buffer.
/// Callers must `flush` after their batch loop.
#[derive(Default)]
pub(super) struct PrefixRunFolder {
    prefix: String,
    objects: usize,
    pub(super) bytes: u64,
}

impl PrefixRunFolder {
    #[inline]
    pub(super) fn add(&mut self, prefix_stats: &mut PrefixStats, prefix: &str, size: u64) {
        if self.objects > 0
            && self.prefix.len() == prefix.len()
            && (prefix.is_empty() || self.prefix == prefix)
        {
            self.objects += 1;
            self.bytes = self.bytes.saturating_add(size);
            return;
        }
        self.flush(prefix_stats);
        self.prefix.clear();
        self.prefix.push_str(prefix);
        self.objects = 1;
        self.bytes = size;
    }

    #[inline]
    pub(super) fn flush(&mut self, prefix_stats: &mut PrefixStats) {
        if self.objects == 0 {
            return;
        }
        prefix_stats.add_run(self.prefix.as_str(), self.objects, self.bytes);
        self.objects = 0;
        self.bytes = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_invariants(ps: &PrefixStats) {
        assert_eq!(ps.slots.len(), ps.prefixes.len());
        assert_eq!(ps.slots.len(), ps.heap.len());
        // Heap ordering & reverse-index consistency.
        for (hp, &slot_idx) in ps.heap.iter().enumerate() {
            let s = slot_idx as usize;
            assert_eq!(ps.slots[s].heap_pos as usize, hp);
            let left = (hp << 1) + 1;
            if left < ps.heap.len() {
                let l_slot = ps.heap[left] as usize;
                assert!(ps.slots[s].agg.evict_key() <= ps.slots[l_slot].agg.evict_key());
            }
            let right = left + 1;
            if right < ps.heap.len() {
                let r_slot = ps.heap[right] as usize;
                assert!(ps.slots[s].agg.evict_key() <= ps.slots[r_slot].agg.evict_key());
            }
        }
        // Open-addressed table bijection with `slots`.
        if !ps.slots.is_empty() {
            let occupied = ps.table.iter().filter(|&&e| e != EMPTY_SLOT).count();
            assert_eq!(occupied, ps.slots.len());
            for (slot_idx, prefix) in ps.prefixes.iter().enumerate() {
                let hash = ps.hasher.hash_one(prefix.as_str());
                assert_eq!(ps.slots[slot_idx].hash, hash);
                let mut pos = (hash as usize) & PREFIX_TABLE_MASK;
                let mut found = false;
                while ps.table[pos] != EMPTY_SLOT {
                    if ps.table[pos] as usize == slot_idx {
                        found = true;
                        break;
                    }
                    pos = (pos + 1) & PREFIX_TABLE_MASK;
                }
                assert!(
                    found,
                    "slot {slot_idx} ('{prefix}') unreachable in probe chain"
                );
            }
        }
    }

    #[test]
    fn high_cardinality_eviction_preserves_heavy_hitters_and_table_invariants() {
        let mut ps = PrefixStats::default();
        // Inject 5 heavy hitters interspersed across 20,000 unique singleton prefixes.
        for i in 0..20_000usize {
            if i % 20 == 0 {
                let hh = format!("hot-{}/", (i / 20) % 5);
                ps.add_run(&hh, 1, 100);
            }
            let uniq = format!("u/{i:06}/");
            ps.add_run(&uniq, 1, 10);
            if i % 2500 == 0 {
                assert_invariants(&ps);
            }
        }
        assert_invariants(&ps);
        assert_eq!(ps.len(), PREFIX_SKETCH_CAPACITY);
        assert_eq!(ps.total_objects, 20_000 + 1_000);
        let top = ps.top_prefixes(5);
        assert_eq!(top.len(), 5);
        for item in &top {
            assert!(
                item.prefix.starts_with("hot-"),
                "expected heavy hitter, got {item:?}"
            );
            assert_eq!(item.objects, 200);
        }
    }

    #[test]
    fn parallel_merge_preserves_heavy_hitters_and_table_invariants() {
        let mut a = PrefixStats::default();
        let mut b = PrefixStats::default();
        for i in 0..500usize {
            a.add_run(&format!("a-{i:04}/"), 1, 1);
            b.add_run(&format!("b-{i:04}/"), 1, 1);
        }
        a.add_run("shared-big/", 400, 4000);
        b.add_run("shared-big/", 350, 3500);
        a.merge(b);
        assert_invariants(&a);
        assert_eq!(a.len(), PREFIX_SKETCH_CAPACITY);
        let top = a.top_prefixes(1);
        assert_eq!(top[0].prefix, "shared-big/");
        assert_eq!(top[0].objects, 750);
        assert_eq!(top[0].bytes, 7500);
    }
}
