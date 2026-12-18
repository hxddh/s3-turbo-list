use super::*;

#[test]
fn compact_writer_and_reader_roundtrip_boundary_integers_deltas_lists_and_nested_structs() {
    let mut buf = Vec::new();
    {
        let mut w = CompactWriter::new(&mut buf);
        let mut last = 0i16;
        // Field 1: bool true
        w.field_bool(1, &mut last, true);
        // Field 2: bool false
        w.field_bool(2, &mut last, false);
        // Field 3: i8
        w.field_i8(3, &mut last, -42);
        // Field 4: i16
        w.field_i16(4, &mut last, i16::MIN);
        // Field 5: i32 extreme
        w.field_i32(5, &mut last, i32::MIN);
        // Field 25 (delta > 15 forces full zigzag field id encoding): list of 20 strings (>= 15)
        w.field_list_begin(25, &mut last, CT_BINARY, 20);
        for i in 0..20 {
            let s = format!("item-{i}");
            w.put_varint(s.len() as u64);
            w.out.extend_from_slice(s.as_bytes());
        }
        // Field 26: nested struct
        w.field_struct_begin(26, &mut last);
        {
            let mut nlast = 0i16;
            w.field_i64(1, &mut nlast, i64::MIN);
            w.field_i64(2, &mut nlast, i64::MAX);
            w.field_str(3, &mut nlast, "nested-utf8-测试");
            w.struct_end();
        }
        // Field 42: target i64 value to verify reader skips every prior type accurately
        w.field_i64(42, &mut last, 987_654_321_012);
        w.struct_end();
    }

    let mut r = CompactReader::new(&buf);
    let mut last = 0i16;
    let mut seen_fields = Vec::new();
    let mut found_42 = None;
    loop {
        let (ft, fid) = r.read_field_header(last).expect("valid field header");
        if ft == CT_STOP {
            break;
        }
        seen_fields.push(fid);
        if fid == 42 {
            assert_eq!(ft, CT_I64);
            found_42 = Some(r.read_zigzag_i64().unwrap());
        } else {
            r.skip(ft, 0).expect("skip prior field");
        }
        last = fid;
    }
    assert_eq!(seen_fields, vec![1, 2, 3, 4, 5, 25, 26, 42]);
    assert_eq!(found_42, Some(987_654_321_012));
}

#[test]
fn read_parquet_num_rows_rejects_corrupt_or_truncated_files_without_panicking() {
    let dir = tempfile::tempdir().unwrap();
    let cases: &[(&str, &[u8])] = &[
        ("empty.parquet", b""),
        ("short.parquet", b"PAR1"),
        ("bad_magic.parquet", b"NOPE12345678PAR1"),
        ("bad_tail_magic.parquet", b"PAR112345678NOPE"),
        // Footer length claims 100 bytes on a 16-byte file.
        (
            "oversized_footer.parquet",
            b"PAR1\x64\x00\x00\x00\x64\x00\x00\x00PAR1",
        ),
        // Zero footer length.
        ("zero_footer.parquet", b"PAR1\x00\x00\x00\x00PAR1"),
        // Truncated Thrift payload inside valid magic framing.
        (
            "corrupt_thrift.parquet",
            b"PAR1\x19\xFF\xFF\xFF\x04\x00\x00\x00PAR1",
        ),
    ];
    for (name, bytes) in cases {
        let p = dir.path().join(name);
        std::fs::write(&p, bytes).unwrap();
        assert_eq!(
            read_parquet_num_rows(&p),
            0,
            "corrupt fixture {name} must safely return 0"
        );
    }
    assert_eq!(
        read_parquet_num_rows(&dir.path().join("missing.parquet")),
        0
    );
}
