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
        for &special in &[0x00u8, 0x09, 0x0a, 0x1f, b'"', b'\\', 0xe2] {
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

#[test]
fn simd_bytes_and_typed_slice_eq_match_scalar_across_lengths_and_offsets() {
    for len in [
        0usize, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 127, 128, 129, 255, 256, 260,
    ] {
        let a: Vec<u8> = (0..len)
            .map(|i| (i.wrapping_mul(37) & 0xff) as u8)
            .collect();
        assert!(bytes_eq_fast(&a, &a));
        if len > 0 {
            assert!(!bytes_eq_fast(&a, &a[..len - 1]));
            for pos in [0, 1, len / 3, len / 2, len.saturating_sub(33), len - 1] {
                if pos >= len {
                    continue;
                }
                let mut b = a.clone();
                b[pos] ^= 0x01;
                assert!(
                    !bytes_eq_fast(&a, &b),
                    "missed byte mismatch at pos {pos}/{len}"
                );
            }
        }
    }

    for len in [0usize, 1, 3, 4, 8, 15, 16, 17, 33, 65] {
        let u64_a: Vec<u64> = (0..len).map(|i| i as u64 * 0x0102_0304_0506_0708).collect();
        assert!(u64_slice_eq_fast(&u64_a, &u64_a));
        let i32_a: Vec<i32> = (0..len).map(|i| (i as i32) * -17).collect();
        assert!(i32_slice_eq_fast(&i32_a, &i32_a));
        let u16_a: Vec<u16> = (0..len).map(|i| (i as u16).wrapping_mul(13)).collect();
        assert!(u16_slice_eq_fast(&u16_a, &u16_a));
        if len > 0 {
            let mut u64_b = u64_a.clone();
            u64_b[len - 1] ^= 1;
            assert!(!u64_slice_eq_fast(&u64_a, &u64_b));
            let mut i32_b = i32_a.clone();
            i32_b[len / 2] ^= 1;
            assert!(!i32_slice_eq_fast(&i32_a, &i32_b));
            let mut u16_b = u16_a.clone();
            u16_b[0] ^= 1;
            assert!(!u16_slice_eq_fast(&u16_a, &u16_b));
        }
    }
}

#[test]
fn simd_scan_xml_leaf_ascii_matches_scalar_for_all_specials() {
    let scalar_scan = |bytes: &[u8], check_url: bool| -> Option<(bool, bool, bool)> {
        let (mut has_rbr, mut has_amp, mut has_url) = (false, false, false);
        for &b in bytes {
            if !(0x20..0x80).contains(&b) {
                return None;
            }
            has_rbr |= b == b']';
            has_amp |= b == b'&';
            if check_url {
                has_url |= b == b'%' || b == b'+';
            }
        }
        Some((has_rbr, has_amp, has_url))
    };

    for check_url in [false, true] {
        for len in [0usize, 1, 7, 15, 16, 31, 32, 33, 63, 64, 65, 129] {
            let clean = vec![b'a'; len];
            assert_eq!(
                scan_xml_leaf_ascii(&clean, check_url),
                Some((false, false, false))
            );

            for special in [
                0x00u8, 0x09, 0x0a, 0x0d, 0x1f, 0x80, 0xe4, b']', b'&', b'%', b'+', b' ',
            ] {
                for pos in [0, 1, len / 2, len.saturating_sub(1)] {
                    if pos >= len {
                        continue;
                    }
                    let mut buf = clean.clone();
                    buf[pos] = special;
                    assert_eq!(
                        scan_xml_leaf_ascii(&buf, check_url),
                        scalar_scan(&buf, check_url),
                        "mismatch for byte 0x{special:02x} at pos {pos}/{len} (check_url={check_url})"
                    );
                }
            }
        }
    }
}

#[test]
fn md5_digest_matches_rfc1321_golden_vectors() {
    let vectors: [(&[u8], &str); 7] = [
        (b"", "d41d8cd98f00b204e9800998ecf8427e"),
        (b"a", "0cc175b9c0f1b6a831c399e269772661"),
        (b"abc", "900150983cd24fb0d6963f7d28e17f72"),
        (b"message digest", "f96b697d7cb7938d525a2f31aaf161d0"),
        (
            b"abcdefghijklmnopqrstuvwxyz",
            "c3fcd3d76192e4007dfb496cca67e13b",
        ),
        (
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
            "d174ab98d277d9f5a5611c2c9f419d9f",
        ),
        (
            b"12345678901234567890123456789012345678901234567890123456789012345678901234567890",
            "57edf4a22be3c955ac49da2e2107b67a",
        ),
    ];
    for (input, expected_hex) in vectors {
        let digest = md5_digest(input);
        let hex = encode_md5_hex_32(&digest);
        assert_eq!(
            std::str::from_utf8(&hex).unwrap(),
            expected_hex,
            "RFC 1321 MD5 mismatch for {:?}",
            String::from_utf8_lossy(input)
        );
    }
}

#[test]
fn s3_multipart_etag_computes_standard_md5_of_part_md5s_and_rejects_invalid() {
    let p1 = md5_digest(b"part-one-payload");
    let p2 = md5_digest(b"part-two-payload");
    let p3 = md5_digest(b"part-three-payload");
    let h1 = std::str::from_utf8(&encode_md5_hex_32(&p1))
        .unwrap()
        .to_string();
    let h2 = std::str::from_utf8(&encode_md5_hex_32(&p2))
        .unwrap()
        .to_string();
    let h3 = std::str::from_utf8(&encode_md5_hex_32(&p3))
        .unwrap()
        .to_string();

    // 1-part multipart ETag
    let single_raw = md5_digest(&p1);
    let single_exp = format!(
        "\"{}-1\"",
        std::str::from_utf8(&encode_md5_hex_32(&single_raw)).unwrap()
    );
    assert_eq!(
        s3_multipart_etag(&[&format!(" \"{}\" ", h1.to_ascii_uppercase())]),
        Some(single_exp)
    );

    // 3-part multipart ETag
    let mut concat = Vec::with_capacity(48);
    concat.extend_from_slice(&p1);
    concat.extend_from_slice(&p2);
    concat.extend_from_slice(&p3);
    let multi_raw = md5_digest(&concat);
    let multi_exp = format!(
        "\"{}-3\"",
        std::str::from_utf8(&encode_md5_hex_32(&multi_raw)).unwrap()
    );
    let q1 = format!("\"{h1}\"");
    let q3 = format!("\"{h3}\"");
    assert_eq!(
        s3_multipart_etag(&[q1.as_str(), h2.as_str(), q3.as_str()]),
        Some(multi_exp)
    );

    // Invalid inputs return None.
    assert_eq!(s3_multipart_etag(&[]), None);
    assert_eq!(s3_multipart_etag(&["\"\""]), None);
    assert_eq!(s3_multipart_etag(&["short"]), None);
    assert_eq!(
        s3_multipart_etag(&["zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"]),
        None
    );
    assert_eq!(s3_multipart_etag(&[h1.as_str(), "opaque-kms-etag"]), None);
}
