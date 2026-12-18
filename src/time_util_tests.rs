use super::*;

#[test]
fn civil_calendar_roundtrip_and_golden_dates() {
    let goldens = [
        ((1970, 1, 1), 0),
        ((1969, 12, 31), -1),
        ((2000, 2, 29), 11_016),
        ((2024, 2, 29), 19_782),
        ((2026, 1, 1), 20_454),
        ((2026, 5, 17), 20_590),
        ((2100, 1, 1), 47_482),
        ((0, 1, 1), -719_528),
        ((9999, 12, 31), 2_932_896),
    ];
    for ((y, m, d), expected_days) in goldens {
        assert_eq!(days_from_civil(y, m, d), expected_days, "{y}-{m}-{d}");
        assert_eq!(
            civil_from_days(expected_days),
            (y, m as u32, d as u32),
            "days={expected_days}"
        );
    }
    // Walk every day from 1900-01-01 to 2200-12-31 verifying round-trip & monotonicity.
    let start = days_from_civil(1900, 1, 1);
    let end = days_from_civil(2200, 12, 31);
    for days in start..=end {
        let (y, m, d) = civil_from_days(days);
        assert_eq!(days_from_civil(y, i64::from(m), i64::from(d)), days);
    }
}

#[test]
fn amz_and_rfc3339_formatting_matches_golden_vectors() {
    let t = UNIX_EPOCH + Duration::from_secs(1_767_225_600); // 2026-01-01T00:00:00Z
    let (d, full) = format_amz_timestamps(t);
    assert_eq!(&d, b"20260101");
    assert_eq!(&full, b"20260101T000000Z");
    assert_eq!(format_rfc3339_utc(t), "2026-01-01T00:00:00Z");

    let t_frac = UNIX_EPOCH + Duration::from_secs(1_767_225_600) + Duration::from_millis(450);
    assert_eq!(format_rfc3339_utc(t_frac), "2026-01-01T00:00:00.45Z");
}

#[test]
fn parse_rfc3339_handles_offsets_pre_1970_leap_seconds_and_rejects_bad_inputs() {
    assert_eq!(parse_rfc3339_millis("1970-01-01T00:00:00Z").unwrap(), 0);
    assert_eq!(
        parse_rfc3339_millis("1969-12-31T23:59:59.500Z").unwrap(),
        -500
    );
    assert_eq!(
        parse_rfc3339_millis("2026-05-17T02:00:00+02:00").unwrap(),
        parse_rfc3339_millis("2026-05-17T00:00:00Z").unwrap()
    );
    assert_eq!(
        parse_rfc3339_millis("2026-05-17T00:00:00.123-07:30").unwrap(),
        parse_rfc3339_millis("2026-05-17T07:30:00.123Z").unwrap()
    );
    assert_eq!(
        parse_rfc3339_millis("2026-05-17t00:00:00z").unwrap(),
        parse_rfc3339_millis("2026-05-17T00:00:00Z").unwrap()
    );
    assert_eq!(
        parse_rfc3339_millis("2016-12-31T23:59:60Z").unwrap(),
        parse_rfc3339_millis("2016-12-31T23:59:59.999Z").unwrap()
    );
    assert_eq!(
        parse_rfc3339_millis("2026-05-17T00:00:00.1234567891Z").unwrap(),
        parse_rfc3339_millis("2026-05-17T00:00:00.123Z").unwrap()
    );

    // Invalid dates & offsets must fail.
    for bad in [
        "",
        "2025-02-29T00:00:00Z",
        "2026-13-01T00:00:00Z",
        "2026-01-01T24:00:00Z",
        "2026-01-01T00:00:00.",
        "2026-01-01T00:00:00+25:00",
        "2026-01-01T00:00:00",
    ] {
        assert!(parse_rfc3339_millis(bad).is_err(), "expected err for {bad}");
    }

    // SystemTime roundtrip.
    let st = parse_rfc3339_system_time("2026-05-17T01:02:03.456Z").unwrap();
    assert_eq!(format_rfc3339_utc(st), "2026-05-17T01:02:03.456Z");
}
