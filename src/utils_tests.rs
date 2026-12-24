use super::*;

#[test]
fn simd_common_prefix_and_cmp_match_scalar_across_lengths() {
    for len in [
        0usize, 1, 7, 8, 15, 16, 31, 32, 33, 47, 48, 63, 64, 65, 97, 128,
    ] {
        let a: Vec<u8> = (0..len).map(|i| b'a' + (i % 26) as u8).collect();
        assert_eq!(common_prefix_len(&a, &a), len);
        assert_eq!(bytes_cmp_fast(&a, &a), std::cmp::Ordering::Equal);
        for diff_at in [0, len / 2, len.saturating_sub(1)] {
            if diff_at >= len {
                continue;
            }
            let mut b = a.clone();
            b[diff_at] = b[diff_at].wrapping_add(1);
            assert_eq!(common_prefix_len(&a, &b), diff_at);
            assert_eq!(bytes_cmp_fast(&a, &b), a.cmp(&b));
            assert_eq!(bytes_cmp_fast(&b, &a), b.cmp(&a));
        }
        if len > 0 {
            let shorter = &a[..len - 1];
            assert_eq!(common_prefix_len(shorter, &a), len - 1);
            assert_eq!(bytes_cmp_fast(shorter, &a), std::cmp::Ordering::Less);
            assert_eq!(bytes_cmp_fast(&a, shorter), std::cmp::Ordering::Greater);
        }
    }
}

#[test]
fn simd_json_needs_escape_matches_scalar_with_utf8_and_boundaries() {
    let clean_utf8 = "prefix/2026-12-24/数据集-日本語-🚀/part-0000000000000000000000000.parquet";
    assert!(!json_needs_escape(clean_utf8.as_bytes()));
    for len in [0usize, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 95, 96] {
        let base = vec![b'x'; len];
        assert!(!json_needs_escape(&base));
        for &special in &[0x00u8, 0x09, 0x0a, 0x1f, b'"', b'\\'] {
            for pos in [0, len / 2, len.saturating_sub(1)] {
                if pos >= len {
                    continue;
                }
                let mut s = base.clone();
                s[pos] = special;
                assert!(
                    json_needs_escape(&s),
                    "missed special 0x{special:02x} at pos {pos}/{len}"
                );
            }
        }
        // High UTF-8 bytes >= 0x80 and 0x20 space must NOT trigger escape.
        let high: Vec<u8> = (0..len)
            .map(|i| if i % 2 == 0 { 0xE4 } else { 0x20 })
            .collect();
        assert!(!json_needs_escape(&high));
    }
}

#[test]
fn simd_encode_md5_hex_32_matches_scalar() {
    let cases: [[u8; 16]; 3] = [
        [0; 16],
        [0xff; 16],
        [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54,
            0x32, 0x10,
        ],
    ];
    for md5 in cases {
        let got = encode_md5_hex_32(&md5);
        let expected = encode_lower_hex(&md5);
        assert_eq!(std::str::from_utf8(&got).unwrap(), expected);
    }
}
