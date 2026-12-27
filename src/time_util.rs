//! Zero-dependency UTC calendar and RFC 3339 / SigV4 timestamp utilities.
//!
//! Uses Howard Hinnant's exact civil-from-days / days-from-civil Gregorian
//! calendar algorithms (valid across all proleptic Gregorian years `0000..=9999`).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Convert civil `(year, month 1..=12, day 1..=31)` to days since `1970-01-01`.
#[inline]
pub fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400; // [0, 399]
    let mp = (month + 9) % 12; // [0, 11]
    let doy = (153 * mp + 2) / 5 + day - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    era * 146_097 + doe - 719_468
}

/// Convert days since `1970-01-01` to civil `(year, month 1..=12, day 1..=31)`.
#[inline]
pub fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let year = y + i64::from(m <= 2);
    (year, m as u32, d as u32)
}

#[inline]
fn split_system_time(t: SystemTime) -> (i64, u32) {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => (d.as_secs() as i64, d.subsec_nanos()),
        Err(e) => {
            let d = e.duration();
            if d.subsec_nanos() == 0 {
                (-(d.as_secs() as i64), 0)
            } else {
                (-(d.as_secs() as i64) - 1, 1_000_000_000 - d.subsec_nanos())
            }
        }
    }
}

#[inline]
fn utc_components(t: SystemTime) -> (i64, u32, u32, u32, u32, u32, u32) {
    let (secs, nanos) = split_system_time(t);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400) as u32;
    let (year, month, day) = civil_from_days(days);
    (
        year,
        month,
        day,
        sod / 3_600,
        (sod % 3_600) / 60,
        sod % 60,
        nanos,
    )
}

/// Format `t` as SigV4 `(YYYYMMDD, YYYYMMDDTHHMMSSZ)` ASCII byte arrays.
#[inline]
pub fn format_amz_timestamps(t: SystemTime) -> ([u8; 8], [u8; 16]) {
    let (year, month, day, hour, minute, second, _) = utc_components(t);
    let year = year.clamp(0, 9999) as u32;

    let date = [
        b'0' + ((year / 1000) % 10) as u8,
        b'0' + ((year / 100) % 10) as u8,
        b'0' + ((year / 10) % 10) as u8,
        b'0' + (year % 10) as u8,
        b'0' + ((month / 10) % 10) as u8,
        b'0' + (month % 10) as u8,
        b'0' + ((day / 10) % 10) as u8,
        b'0' + (day % 10) as u8,
    ];
    let full = [
        date[0],
        date[1],
        date[2],
        date[3],
        date[4],
        date[5],
        date[6],
        date[7],
        b'T',
        b'0' + ((hour / 10) % 10) as u8,
        b'0' + (hour % 10) as u8,
        b'0' + ((minute / 10) % 10) as u8,
        b'0' + (minute % 10) as u8,
        b'0' + ((second / 10) % 10) as u8,
        b'0' + (second % 10) as u8,
        b'Z',
    ];
    (date, full)
}

/// Format `t` as an RFC 3339 UTC timestamp string (e.g. `2026-05-17T01:02:03.456789Z`).
pub fn format_rfc3339_utc(t: SystemTime) -> String {
    let (year, month, day, hour, minute, second, nanos) = utc_components(t);
    if nanos == 0 {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
    } else {
        let mut frac = format!("{nanos:09}");
        while frac.ends_with('0') {
            frac.pop();
        }
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{frac}Z")
    }
}

/// Format the current wall-clock UTC time as RFC 3339.
pub fn format_rfc3339_now() -> String {
    format_rfc3339_utc(SystemTime::now())
}

/// Format the current wall-clock UTC time with fixed 3-digit milliseconds
/// (`YYYY-MM-DDTHH:MM:SS.mmmZ`) for `env_logger` stderr lines.
pub fn format_rfc3339_millis_now() -> String {
    let (year, month, day, hour, minute, second, nanos) = utc_components(SystemTime::now());
    let millis = nanos / 1_000_000;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

#[inline]
pub(crate) fn parse_2digits(hi: u8, lo: u8) -> Option<i64> {
    let d0 = hi.wrapping_sub(b'0');
    let d1 = lo.wrapping_sub(b'0');
    if d0 > 9 || d1 > 9 {
        return None;
    }
    Some(i64::from(d0) * 10 + i64::from(d1))
}

/// Parse an RFC 3339 timestamp string into signed Unix epoch milliseconds.
///
/// Supports pre-1970 dates, `Z`/`z` and `+HH:MM`/`-HH:MM` offsets, `T`/`t`/` `
/// separators, arbitrary fractional digits (truncated to milliseconds), and
/// leap second `:60` (mapped to `.999` of second `59`, matching S3 / `chrono`).
pub fn parse_rfc3339_millis(s: &str) -> Result<i64, String> {
    let b = s.as_bytes();
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't' | b' ')
        || b[13] != b':'
        || b[16] != b':'
    {
        return Err(format!("invalid RFC 3339 timestamp '{s}'"));
    }
    let y_hi = parse_2digits(b[0], b[1]).ok_or_else(|| format!("invalid year in '{s}'"))?;
    let y_lo = parse_2digits(b[2], b[3]).ok_or_else(|| format!("invalid year in '{s}'"))?;
    let year = y_hi * 100 + y_lo;
    let month = parse_2digits(b[5], b[6]).ok_or_else(|| format!("invalid month in '{s}'"))?;
    let day = parse_2digits(b[8], b[9]).ok_or_else(|| format!("invalid day in '{s}'"))?;
    let hour = parse_2digits(b[11], b[12]).ok_or_else(|| format!("invalid hour in '{s}'"))?;
    let minute = parse_2digits(b[14], b[15]).ok_or_else(|| format!("invalid minute in '{s}'"))?;
    let second = parse_2digits(b[17], b[18]).ok_or_else(|| format!("invalid second in '{s}'"))?;

    let days = checked_civil_days(year, month, day)
        .ok_or_else(|| format!("out-of-range RFC 3339 timestamp '{s}'"))?;
    if hour > 23 || minute > 59 || second > 60 {
        return Err(format!("out-of-range RFC 3339 timestamp '{s}'"));
    }

    let mut pos = 19;
    let mut millis = 0i64;
    if b.get(pos) == Some(&b'.') {
        pos += 1;
        let frac_start = pos;
        while pos < b.len() && b[pos].is_ascii_digit() {
            pos += 1;
        }
        let frac = &b[frac_start..pos];
        if frac.is_empty() {
            return Err(format!("empty fractional seconds in '{s}'"));
        }
        for i in 0..3 {
            millis = millis * 10 + frac.get(i).map_or(0, |d| i64::from(d - b'0'));
        }
    }

    let offset_secs: i64 = match b.get(pos) {
        Some(b'Z' | b'z') if pos + 1 == b.len() => 0,
        Some(sign @ (b'+' | b'-')) if pos + 6 == b.len() && b[pos + 3] == b':' => {
            let oh = parse_2digits(b[pos + 1], b[pos + 2])
                .ok_or_else(|| format!("invalid timezone offset hour in '{s}'"))?;
            let om = parse_2digits(b[pos + 4], b[pos + 5])
                .ok_or_else(|| format!("invalid timezone offset minute in '{s}'"))?;
            if oh > 23 || om > 59 {
                return Err(format!("out-of-range timezone offset in '{s}'"));
            }
            let mag = oh * 3_600 + om * 60;
            if *sign == b'+' { mag } else { -mag }
        }
        _ => return Err(format!("invalid timezone offset in '{s}'")),
    };

    let (eff_sec, eff_millis) = if second == 60 {
        (59, 999)
    } else {
        (second, millis)
    };
    let local_secs = days
        .checked_mul(86_400)
        .and_then(|d| d.checked_add(hour * 3_600 + minute * 60 + eff_sec))
        .ok_or_else(|| format!("timestamp overflow in '{s}'"))?;
    let utc_secs = local_secs
        .checked_sub(offset_secs)
        .ok_or_else(|| format!("timestamp overflow in '{s}'"))?;
    utc_secs
        .checked_mul(1_000)
        .and_then(|ms| ms.checked_add(eff_millis))
        .ok_or_else(|| format!("timestamp millisecond overflow in '{s}'"))
}

/// Validate Gregorian `(year, month, day)` and return signed days since `1970-01-01`.
#[inline]
pub(crate) fn checked_civil_days(year: i64, month: i64, day: i64) -> Option<i64> {
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let days_in_month = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    (1..=days_in_month)
        .contains(&day)
        .then(|| days_from_civil(year, month, day))
}

/// Parse an RFC 3339 timestamp string into a [`SystemTime`].
pub fn parse_rfc3339_system_time(s: &str) -> Result<SystemTime, String> {
    let ms = parse_rfc3339_millis(s)?;
    if ms >= 0 {
        UNIX_EPOCH
            .checked_add(Duration::from_millis(ms as u64))
            .ok_or_else(|| format!("timestamp out of SystemTime range '{s}'"))
    } else {
        UNIX_EPOCH
            .checked_sub(Duration::from_millis(ms.unsigned_abs()))
            .ok_or_else(|| format!("timestamp out of SystemTime range '{s}'"))
    }
}

#[cfg(test)]
#[path = "time_util_tests.rs"]
mod tests;
