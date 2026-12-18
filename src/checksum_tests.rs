use super::*;

fn sums(values: &[(&'static str, &str)], kind: Option<&str>) -> Checksums {
    let mut slots: [Option<String>; 5] = Default::default();
    for &(alg, val) in values {
        let idx = match alg {
            "CRC64NVME" => 0,
            "SHA256" => 1,
            "SHA1" => 2,
            "CRC32C" => 3,
            "CRC32" => 4,
            other => panic!("unknown test checksum algorithm: {other}"),
        };
        slots[idx] = Some(val.to_string());
    }
    Checksums {
        values: slots,
        kind: kind.map(str::to_string),
    }
}

#[test]
fn equal_checksums_prove_equal() {
    let a = sums(&[("CRC64NVME", "AAA=")], Some("FULL_OBJECT"));
    assert_eq!(settle(&a, &a.clone()), Some(true));
}

#[test]
fn different_full_object_checksums_prove_different() {
    let a = sums(&[("CRC32", "AAA=")], Some("FULL_OBJECT"));
    let b = sums(&[("CRC32", "BBB=")], None);
    assert_eq!(settle(&a, &b), Some(false));
}

#[test]
fn composite_or_disjoint_checksums_cannot_tell() {
    let a = sums(&[("CRC32C", "AAA=-3")], Some("COMPOSITE"));
    let b = sums(&[("CRC32C", "BBB=-4")], Some("COMPOSITE"));
    assert_eq!(settle(&a, &b), None);
    let c = sums(&[("SHA256", "x")], None);
    let d = sums(&[("CRC32", "y")], None);
    assert_eq!(settle(&c, &d), None);
    assert_eq!(settle(&Checksums::default(), &Checksums::default()), None);
}

#[test]
fn the_first_common_algorithm_decides() {
    let a = sums(&[("SHA256", "s"), ("CRC32", "c")], None);
    let b = sums(&[("CRC32", "c")], None);
    assert_eq!(settle(&a, &b), Some(true));
}

#[test]
fn composite_mismatch_falls_through_to_next_shared_algorithm() {
    let a = sums(&[("SHA256", "AAA=-3"), ("CRC64NVME", "SAME==")], None);
    let b = sums(&[("SHA256", "BBB=-4"), ("CRC64NVME", "SAME==")], None);
    assert_eq!(settle(&a, &b), Some(true));

    let c = sums(&[("SHA256", "CCC=-4"), ("CRC64NVME", "DIFF==")], None);
    assert_eq!(settle(&c, &a), Some(false));
}

#[test]
fn bucket_refused_bit_is_monotonic_under_concurrent_increments() {
    let counter = Arc::new(AtomicUsize::new(0));
    record_object_refused(&counter);
    record_object_refused(&counter);
    assert_eq!(refused_head_count(counter.load(Ordering::Acquire)), 2);

    let handles: Vec<_> = (0..8)
        .map(|i| {
            let c = Arc::clone(&counter);
            std::thread::spawn(move || {
                for step in 0..1000 {
                    if i == 3 && step == 50 {
                        record_bucket_refused(&c);
                    } else {
                        record_object_refused(&c);
                    }
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert_ne!(counter.load(Ordering::Acquire) & BUCKET_REFUSED_BIT, 0);
    assert_eq!(refused_head_count(counter.load(Ordering::Acquire)), 0);
    // Further per-object increments remain no-ops once the bit is latched.
    record_object_refused(&counter);
    assert_eq!(refused_head_count(counter.load(Ordering::Acquire)), 0);
}
