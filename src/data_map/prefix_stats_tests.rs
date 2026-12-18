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
