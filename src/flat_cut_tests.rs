use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn hex_shaped(key: &str, d: usize) -> Option<bool> {
    match hex_shape(key, d)? {
        HexShape::Lower | HexShape::UuidAllDigits => Some(false),
        HexShape::Upper => Some(true),
    }
}

async fn discover_high_key<F, Fut>(
    listing_prefix: &str,
    lo: &str,
    end: Option<&str>,
    probe: &F,
) -> Result<Option<String>, String>
where
    F: Fn(String) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<Option<String>, String>> + Send,
{
    let erased = |k: String| -> KeyProbeFut<'_> { Box::pin(probe(k)) };
    discover_high_key_erased(listing_prefix, lo, end, &erased).await
}

async fn find_flat_cut<F, Fut>(
    listing_prefix: &str,
    lo: &str,
    end: Option<&str>,
    known_high: Option<&str>,
    probe: &F,
) -> Result<FlatCut, String>
where
    F: Fn(String) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<Option<String>, String>> + Send,
{
    let erased = |k: String| -> KeyProbeFut<'_> { Box::pin(probe(k)) };
    find_flat_cut_erased(listing_prefix, lo, end, known_high, &erased).await
}

async fn estimate_run_keys<F, Fut>(
    first: &str,
    last: &str,
    page_keys: usize,
    floor: &str,
    probe: &F,
) -> Result<Option<u64>, String>
where
    F: Fn(String) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<Option<String>, String>> + Send,
{
    Ok(size_run_pages(first, last, floor, probe)
        .await?
        .map(|sized| {
            let pages = ((sized.reached * sized.next) as f64).sqrt();
            (page_keys.max(1) as f64 * pages) as u64
        }))
}

fn cand(lo: &str, hi: &str) -> Option<String> {
    flat_cut_candidate(lo, "", hi)
}

fn assert_inside(lo: &str, hi: &str) -> String {
    let c = cand(lo, hi).unwrap_or_else(|| panic!("no candidate for ({lo}, {hi})"));
    assert!(
        c.as_str() > lo && c.as_str() < hi,
        "{c} not in ({lo}, {hi})"
    );
    c
}

#[test]
fn test_digit_run_midpoint_ignores_constant_suffix() {
    let c = assert_inside(
        "obj-000000001.snappy.parquet",
        "obj-000199000.snappy.parquet",
    );
    // Truncated right after the numeric run: the suffix plays no part.
    assert_eq!(c, "obj-000099500");
    let c = assert_inside(
        "data/part-000000000-c000.snappy.parquet",
        "data/part-000200000-c000.snappy.parquet",
    );
    assert_eq!(c, "data/part-000100000");
}

#[test]
fn test_digit_run_reaches_back_over_shared_digits() {
    // The keys first differ at the 4th digit; the whole run is one number.
    let c = assert_inside("k-0001234", "k-0009876");
    assert_eq!(c, "k-0005555");
}

#[test]
fn test_digit_runs_of_unequal_width_keep_lexicographic_order() {
    // "10" < "9" lexicographically; padded they are 10 and 90.
    assert_eq!(assert_inside("v-10", "v-9"), "v-50");
    // Run ends in `lo` before `hi`'s: "12" vs "3456" → 1200 and 3456.
    assert_eq!(assert_inside("v-12.x", "v-3456.x"), "v-2328");
}

#[test]
fn test_hex_keys_split_in_the_middle_of_the_alphabet() {
    // Digits then lower-case letters, skipping the punctuation and
    // upper-case letters between them.
    assert_eq!(assert_inside("0a3f", "f91c"), "7");
    assert_eq!(assert_inside("0000", "FFFF"), "7");
    assert_eq!(assert_inside("a000", "f000"), "c");
}

#[test]
fn test_adjacent_hex_characters_take_one_more_position() {
    // '9' and 'a' are neighbours in hex: the cut goes one position deeper
    // instead of into punctuation no key uses.
    assert_eq!(assert_inside("9c3f.bin", "a07b.bin"), "9e");
    assert_eq!(assert_inside("3a7f", "4c21"), "43");
    // Upper-case and mixed alphanumerics stay inside their alphabet.
    let c = assert_inside("Kx9", "Lb2");
    assert!(c.bytes().all(|b| b.is_ascii_alphanumeric()), "{c}");
}

#[test]
fn test_non_alphanumeric_uses_code_point_midpoint() {
    assert_eq!(assert_inside("a!", "a/"), "a(");
}

#[test]
fn test_unicode_keys_stay_valid_utf8() {
    for (a, b) in [
        ("中文键", "中文钥"),
        ("日本/ア", "日本/ン"),
        ("a中", "a文"),
        ("é1", "ê1"),
        ("中文一", "中文丁"),
    ] {
        let (lo, hi) = if a < b { (a, b) } else { (b, a) };
        let c = assert_inside(lo, hi);
        assert!(std::str::from_utf8(c.as_bytes()).is_ok());
    }
    // Midpoint that would land on a surrogate code point skips them.
    let c = assert_inside("\u{D000}", "\u{E800}");
    assert!(
        c.chars()
            .all(|ch| !(0xD800..=0xDFFF).contains(&(ch as u32)))
    );
}

#[test]
fn test_adjacent_characters_descend_into_the_low_subtree() {
    // No character between '4' and '5': cut inside lo's subtree.
    let c = assert_inside("obj-4.snappy", "obj-5.snappy");
    assert!(c.starts_with("obj-4"), "{c}");
    let c = assert_inside("ab", "ac");
    assert!(c.starts_with("ab"), "{c}");
}

#[test]
fn test_no_candidate_between_adjacent_keys() {
    // `lo` is a prefix of `hi` and nothing sorts between their tails.
    assert_eq!(cand("a", "a "), None);
    assert_eq!(cand("a", "a"), None);
    assert_eq!(cand("b", "a"), None);
    // Adjacent characters with `lo` at the ASCII ceiling still descend.
    assert_inside("a~", "b");
}

#[test]
fn test_candidate_respects_listing_prefix() {
    let c = flat_cut_candidate("logs/0001", "logs/", "logs/9999").unwrap();
    assert_eq!(c, "logs/5000");
    let c = flat_cut_candidate("logs0", "logs0", "logs1").unwrap();
    assert!(c.starts_with("logs0"), "{c}");
}

/// Max-keys=1 probe over a sorted key set, counting requests.
fn probe_over(
    keys: Arc<Vec<String>>,
    count: Arc<AtomicUsize>,
) -> impl Fn(String) -> std::future::Ready<Result<Option<String>, String>> {
    move |sa: String| {
        count.fetch_add(1, Ordering::Relaxed);
        let i = keys.partition_point(|k| k.as_str() <= sa.as_str());
        std::future::ready(Ok(keys.get(i).cloned()))
    }
}

fn position(keys: &[String], key: &str) -> usize {
    keys.partition_point(|k| k.as_str() < key)
}

#[tokio::test]
async fn test_open_range_cut_lands_near_the_middle() {
    for shape in [
        "obj-{:09}.snappy.parquet",
        "data/part-{:09}-c000.snappy.parquet",
    ] {
        let keys: Vec<String> = (0..200_000)
            .map(|i| shape.replace("{:09}", &format!("{:09}", i)))
            .collect();
        let keys = Arc::new(keys);
        let count = Arc::new(AtomicUsize::new(0));
        let probe = probe_over(Arc::clone(&keys), Arc::clone(&count));
        let found = find_flat_cut("", &keys[0], None, None, &probe)
            .await
            .unwrap();
        let cut = found.cut.unwrap();
        let at = position(&keys, &cut);
        assert!((90_000..=110_000).contains(&at), "cut {cut} at {at}");
        let high = found.high.unwrap();
        assert!(position(&keys, &high) >= 198_000, "high {high}");
        let probes = count.load(Ordering::Relaxed);
        assert!(probes <= 120, "{probes} probes");

        // With the high key known, a later cut is a single probe.
        count.store(0, Ordering::Relaxed);
        let found = find_flat_cut("", &cut, None, Some(&high), &probe)
            .await
            .unwrap();
        let at2 = position(&keys, &found.cut.unwrap());
        assert!((140_000..=160_000).contains(&at2), "second cut at {at2}");
        assert_eq!(count.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn test_bounded_range_cut_is_one_probe() {
    let keys: Arc<Vec<String>> = Arc::new(
        (0..10_000)
            .map(|i| format!("obj-{:09}.snappy.parquet", i))
            .collect(),
    );
    let count = Arc::new(AtomicUsize::new(0));
    let probe = probe_over(Arc::clone(&keys), Arc::clone(&count));
    let found = find_flat_cut("", &keys[1000], Some(&keys[3000]), None, &probe)
        .await
        .unwrap();
    assert_eq!(found.cut.as_deref(), Some(keys[2000].as_str()));
    assert_eq!(count.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn test_skewed_range_falls_back_to_estimating_the_high_key() {
    // Keys cluster far below the exclusive end bound.
    let mut keys: Vec<String> = (0..1000).map(|i| format!("a-{:04}", i)).collect();
    keys.push("z".to_string());
    let keys = Arc::new(keys);
    let count = Arc::new(AtomicUsize::new(0));
    let probe = probe_over(Arc::clone(&keys), Arc::clone(&count));
    let found = find_flat_cut("", "a-0000", Some("z"), None, &probe)
        .await
        .unwrap();
    let at = position(&keys, &found.cut.unwrap());
    assert!((400..=600).contains(&at), "cut at {at}");
}

#[tokio::test]
async fn test_hex_and_unicode_ranges_cut_inside() {
    let hex: Vec<String> = {
        let mut v: Vec<String> = (0u64..5000)
            .map(|i| format!("{:016x}", i.wrapping_mul(0x9E37_79B9_7F4A_7C15)))
            .collect();
        v.sort();
        v
    };
    let uni: Vec<String> = {
        let mut v: Vec<String> = (0u32..3000)
            .map(|i| format!("文件/{}-{:04}", char::from_u32(0x4E00 + i % 50).unwrap(), i))
            .collect();
        v.sort();
        v
    };
    for (keys, lo_frac, hi_frac) in [(hex, 25, 75), (uni, 10, 90)] {
        let n = keys.len();
        let keys = Arc::new(keys);
        let probe = probe_over(Arc::clone(&keys), Arc::new(AtomicUsize::new(0)));
        let found = find_flat_cut("", &keys[0], None, None, &probe)
            .await
            .unwrap();
        let at = position(&keys, &found.cut.unwrap());
        assert!(
            at > n * lo_frac / 100 && at < n * hi_frac / 100,
            "cut at {at} of {n}"
        );
    }
}

#[tokio::test]
async fn test_adjacent_real_keys_have_no_cut() {
    let keys = Arc::new(vec!["k1".to_string(), "k2".to_string()]);
    let probe = probe_over(Arc::clone(&keys), Arc::new(AtomicUsize::new(0)));
    let found = find_flat_cut("", "k1", Some("k2"), None, &probe)
        .await
        .unwrap();
    assert_eq!(found.cut, None);
    // Open range with a single key after lo: that key is the only cut.
    let found = find_flat_cut("", "k1", None, None, &probe).await.unwrap();
    assert_eq!(found.cut.as_deref(), Some("k2"));
    let found = find_flat_cut("", "k2", None, None, &probe).await.unwrap();
    assert_eq!(found, FlatCut::default());
}

#[tokio::test]
async fn test_probe_error_aborts_the_search() {
    let probe = |_sa: String| std::future::ready(Err::<Option<String>, _>("boom".to_string()));
    assert!(find_flat_cut("", "a", None, None, &probe).await.is_err());
}

#[test]
fn test_run_scale_extrapolates_along_the_number() {
    let s = RunScale::new(
        "data/part-000000000-c000.snappy.parquet",
        "data/part-000000999-c000.snappy.parquet",
        "data/",
    )
    .unwrap();
    assert_eq!(s.scope, "data/part-");
    assert_eq!(s.at(1).as_deref(), Some("data/part-000000999"));
    // And the other way: how far along a key lies, in page spans.
    let spans = s.spans_to("data/part-000009990").unwrap();
    assert!((spans - 10.0).abs() < 0.01, "{spans}");
    assert_eq!(s.spans_to("logs/part-000000001"), None);
    assert_eq!(s.at(64).as_deref(), Some("data/part-000063936"));
    // Past the digit run's width: no candidate.
    assert_eq!(s.at(10_000_000), None);
    // Hex keys read over their own alphabet, from the start of the run.
    let s = RunScale::new("00a3f1b2c4d5e6f7.bin", "0148cd02e1f3a4b5.bin", "").unwrap();
    assert_eq!(s.scope, "");
    let c = s.at(2).unwrap();
    assert!(
        c.as_str() > "0148cd" && c.bytes().all(|b| b.is_ascii_hexdigit()),
        "{c}"
    );
    // The floor is never reached back into, and a run needs a number.
    let s = RunScale::new("logs/2024-01", "logs/2024-09", "logs/2024-").unwrap();
    assert_eq!(s.scope, "logs/2024-");
    assert_eq!(RunScale::new("a/x.txt", "a/x.txt", "a/"), None);
    assert_eq!(RunScale::new("a/x-!", "a/x-~", "a/"), None);
}

#[test]
fn test_hex_keys_are_read_in_the_whole_hex_alphabet() {
    // Two page ends whose tails show letters only up to `c`: still hex.
    assert_eq!(infer_alphabet("0000a3b1", "0002c907"), b"0123456789abcdef");
    assert_eq!(infer_alphabet("0000A3B1", "0002C907"), b"0123456789ABCDEF");
    // Letters past `f`, or both cases: as before.
    assert_eq!(infer_alphabet("a0", "g9").len(), 17);
    assert_eq!(infer_alphabet("aB", "cD"), b"ABCDabc");
    // UUID page ends whose leading groups show no letter at all: hex
    // by their later groups, not decimal (which reaches no key that
    // starts with a letter).
    let scale = RunScale::new(
        "00000027-4410-4a3d-9c1e-0123456789ab",
        "00032917-c0de-4f00-8b2a-ba9876543210",
        "",
    )
    .unwrap();
    assert_eq!(scale.alphabet, b"0123456789abcdef");
    // 16,384 page spans past the first key: about 0xca000000.
    assert!(scale.at(16_384).is_some_and(|k| k.as_str() > "c"));
    // Decimal keys stay decimal; other tails stay as before.
    let scale = RunScale::new("obj-000000123.parquet", "obj-000001122.parquet", "").unwrap();
    assert_eq!(scale.alphabet, b"0123456789");
    let scale = RunScale::new("logs/2024-01-01-0001", "logs/2024-01-01-0999", "logs/");
    assert_eq!(scale.unwrap().alphabet, b"0123456789");
    // Only the varying text counts: hex letters in the shared prefix do
    // not make decimal keys hex, other letters there do not hide a UUID.
    for prefix in ["ca-", "db-", "feed-", "deadbeef/"] {
        let first = format!("{prefix}0000000000");
        let last = format!("{prefix}0000004999");
        let scale = RunScale::new(&first, &last, "").unwrap();
        assert_eq!(scale.alphabet, b"0123456789", "{prefix}");
    }
    for prefix in ["event-", "user-", "order/"] {
        let first = format!("{prefix}00000027-4410-4a3d-9c1e-0123456789ab.json");
        let last = format!("{prefix}00032917-c0de-4f00-8b2a-ba9876543210.json");
        let scale = RunScale::new(&first, &last, "").unwrap();
        assert_eq!(scale.alphabet, b"0123456789abcdef", "{prefix}");
    }
    // Spark-style part names: the `-c000` after the number is not hex.
    let scale = RunScale::new(
        "part-000000000-c000.parquet",
        "part-000004999-c000.parquet",
        "",
    );
    assert_eq!(scale.unwrap().alphabet, b"0123456789");
    // A hash: letters in the group that varies.
    let scale = RunScale::new("x/00a3f1b2c4d5e6f7", "x/0148cd02e1f3a4b5", "x/").unwrap();
    assert_eq!(scale.alphabet, b"0123456789abcdef");
    // UUIDs that first differ in a later group.
    let scale = RunScale::new(
        "0000a000-0000-4000-8000-000000000000",
        "0000a000-0099-4fff-bfff-ffffffffffff",
        "",
    )
    .unwrap();
    assert_eq!(scale.alphabet, b"0123456789abcdef");
    // A token that runs on into letters past `f` is not hex.
    let scale = RunScale::new("k-00a1zz", "k-09b7zz", "").unwrap();
    assert_ne!(scale.alphabet, b"0123456789abcdef");
}

#[tokio::test]
async fn test_a_run_past_the_near_points_is_sized_by_the_far_ones() {
    // `obj-000000000` .. 30M keys: 30,000 pages of 1,000. The near
    // points end at 4,096 pages; the second round tells it reaches
    // 16,384 but not 65,536 (one more round, only for such a run).
    let keys: u64 = 30_000_000;
    let rounds = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&rounds);
    let probe = move |after: String| {
        counted.fetch_add(1, Ordering::Relaxed);
        let digits: String = after["obj-".len()..]
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        let next = digits.parse::<u64>().map_or(0, |n| n + 1);
        async move { Ok((next < keys).then(|| format!("obj-{:09}", next))) }
    };
    let sized = size_run_pages("obj-000000000", "obj-000000999", "", &probe)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((sized.reached, sized.next), (8192, 32768));
    assert_eq!(sized.post_scope_key, None);
    // The last far point (about 1.05 billion keys) needs a tenth digit:
    // not probed (and `past_ceiling_key()` fires once on far ceiling).
    assert!(
        rounds.load(Ordering::Relaxed) <= SIZE_POINTS.len() + SIZE_FAR_POINTS.len(),
        "rounds={}",
        rounds.load(Ordering::Relaxed)
    );
    // A run the near points bound sends no far probe (only 5 near probes).
    rounds.store(0, Ordering::Relaxed);
    let small = move |after: String| {
        let probe = probe.clone();
        async move {
            let key = probe(after).await?;
            Ok(key.filter(|k| k.as_str() < "obj-000500000"))
        }
    };
    let sized = size_run_pages("obj-000000000", "obj-000000999", "", &small)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((sized.reached, sized.next), (128, 512));
    assert_eq!(sized.post_scope_key, None);
    assert_eq!(rounds.load(Ordering::Relaxed), SIZE_POINTS.len());
}

#[tokio::test]
async fn test_run_size_estimate_is_within_the_step() {
    for n in [1_050usize, 20_000, 180_000] {
        let keys: Vec<String> = (0..n)
            .map(|i| format!("data/leaf=07/part-{:09}-c000.snappy.parquet", i * 3))
            .chain(std::iter::once("data/leaf=08/part-0".to_string()))
            .collect();
        let keys = Arc::new(keys);
        let count = Arc::new(AtomicUsize::new(0));
        let probe = probe_over(Arc::clone(&keys), Arc::clone(&count));
        let est = estimate_run_keys(&keys[0], &keys[999], 1000, "data/leaf=07/", &probe)
            .await
            .unwrap()
            .unwrap() as usize;
        assert!(est >= n / 4 && est <= n * 4, "{n} keys estimated at {est}");
        assert!(count.load(Ordering::Relaxed) <= SIZE_POINTS.len() + SIZE_FAR_POINTS.len());
    }
    let hex: Vec<String> = {
        let mut v: Vec<String> = (0u64..100_000)
            .map(|i| format!("{:016x}.bin", i.wrapping_mul(0x9E37_79B9_7F4A_7C15)))
            .collect();
        v.sort();
        v
    };
    let keys = Arc::new(hex);
    let probe = probe_over(Arc::clone(&keys), Arc::new(AtomicUsize::new(0)));
    let est = estimate_run_keys(&keys[0], &keys[999], 1000, "", &probe)
        .await
        .unwrap()
        .unwrap();
    assert!((25_000..=400_000).contains(&est), "hex estimated at {est}");
    // No number to read: no estimate, and no probe spent.
    let count = Arc::new(AtomicUsize::new(0));
    let probe = probe_over(Arc::clone(&keys), Arc::clone(&count));
    let est = estimate_run_keys("a/x-!", "a/x-~", 1000, "a/", &probe).await;
    assert_eq!(est, Ok(None));
    assert_eq!(count.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn test_listing_prefix_scopes_the_search() {
    let keys: Vec<String> = (0..500)
        .map(|i| format!("logs/{:05}", i))
        .chain((0..500).map(|i| format!("other/{:05}", i)))
        .collect();
    let keys = Arc::new(keys);
    let base = probe_over(Arc::clone(&keys), Arc::new(AtomicUsize::new(0)));
    // A probe under a listing prefix only sees that prefix's keys.
    let probe = |sa: String| {
        let r = base(sa);
        async move { Ok(r.await?.filter(|k| k.starts_with("logs/"))) }
    };
    let found = find_flat_cut("logs/", "logs/00000", None, None, &probe)
        .await
        .unwrap();
    let cut = found.cut.unwrap();
    assert!(cut.starts_with("logs/"), "{cut}");
    let at = position(&keys, &cut);
    assert!((200..=300).contains(&at), "cut at {at}");
}

#[test]
fn test_mul_div_u128_exact_without_intermediate_overflow() {
    // Basic path (no overflow).
    assert_eq!(mul_div_u128(100, 3, 4), Some(75));
    assert_eq!(mul_div_u128(0, u128::MAX, 1), Some(0));

    // Large numerator that overflows `a * b` in u128, but exact quotient fits.
    let big = 10u128.pow(34); // 10^34 * 16384 * 512 ~ 8.39e40 > u128::MAX, / 513 ~ 1.64e38 < u128::MAX
    assert!(big.checked_mul(16_384 * 512).is_none());
    let expected = (big / 513) * (16_384 * 512) + ((big % 513) * (16_384 * 512)) / 513;
    assert_eq!(mul_div_u128(big, 16_384 * 512, 513), Some(expected));
    // When the quotient itself exceeds u128::MAX, returns None.
    assert_eq!(mul_div_u128(10u128.pow(35), 16_384 * 512, 513), None);

    // Both `a` and `b` close to `u128::MAX`, `den > 2^64` exercises bit-by-bit fallback.
    let den = (1u128 << 100) + 12345;
    let a = den - 7;
    let b = den - 11;
    // (den - 7)(den - 11) = den^2 - 18*den + 77 => floor(/ den) = den - 18.
    assert_eq!(mul_div_u128(a, b, den), Some(den - 18));

    // Exact division by self returns the other operand.
    assert_eq!(
        mul_div_u128(u128::MAX, u128::MAX - 5, u128::MAX),
        Some(u128::MAX - 5)
    );

    // Quotient exceeding u128::MAX returns None.
    assert_eq!(mul_div_u128(u128::MAX, 2, 1), None);
}

#[test]
fn test_run_scale_at_fraction_handles_wide_38_digit_and_base62_keys() {
    // 38-digit decimal keys spanning ~10^34 per page: previously
    // `(hi - lo).checked_mul(upto * j)` overflowed u128 for large `upto * j`
    // even though the divided offset fits easily in 38 digits.
    let first = format!("obj-{:038}", 1u128);
    let last = format!("obj-{:038}", 1u128 + 10u128.pow(32));
    let scale = RunScale::new(&first, &last, "").unwrap();
    let upto = 16_384u128;
    let n = 512u128;
    let cand = scale.at_fraction(upto * n, n + 1).unwrap();
    assert!(cand.starts_with("obj-"), "{cand}");
    assert!(cand.as_str() > last.as_str(), "{cand} <= {last}");

    // 20-char base62 keys (62^20 ~ 7e35, near u128::MAX).
    let first_b62 = "k/00000000000000000000";
    let last_b62 = "k/001Az000000000000000";
    let scale_b62 = RunScale::new(first_b62, last_b62, "k/").unwrap();
    let cand_b62 = scale_b62.at_fraction(500 * 512, 513).unwrap();
    assert!(cand_b62.starts_with("k/"), "{cand_b62}");
    assert!(cand_b62.as_str() > last_b62, "{cand_b62} <= {last_b62}");
}

#[test]
fn test_hex_shaped_ignores_date_and_hex_hyphen_prefixes_before_uuid() {
    // Pure-digit first UUID group (`00032917`) with preceding date or hex
    // hyphen prefixes must still recognize the 8-4-4-4-12 UUID and use the
    // full hex alphabet (`0..=f`) without absorbing the prefix into case checks.
    let lower_cases = [
        "2026-12-06-00032917-c0de-4f1a-8b2c-1234567890ab",
        "db-00032917-c0de-4f1a-8b2c-1234567890ab",
        "ca-00032917-c0de-4f1a-8b2c-1234567890ab",
        "DB-00032917-c0de-4f1a-8b2c-1234567890ab",
        "2026-12-06-00032917-c0de-4f1a-8b2c-1234567890ab.json",
    ];
    for key in lower_cases {
        let d = key.find("00032917").unwrap() + 3;
        assert_eq!(
            hex_shaped(key, d),
            Some(false),
            "expected lowercase hex for {key}"
        );
        // Also verify RunScale uses full hex alphabet (`a..f` covered).
        let last = key.replacen("00032917", "00999999", 1);
        let scale = RunScale::new(key, &last, "").unwrap();
        assert_eq!(
            scale.alphabet.len(),
            16,
            "expected 16-char hex alphabet for {key}"
        );
        assert_eq!(scale.alphabet.last(), Some(&b'f'));
    }

    // Uppercase UUID with lowercase hex prefix `db-` still detects uppercase.
    let upper_key = "db-00032917-C0DE-4F1A-8B2C-1234567890AB";
    let d = upper_key.find("00032917").unwrap() + 2;
    assert_eq!(hex_shaped(upper_key, d), Some(true));

    // Decimal runs adjacent to hex labels remain decimal (None).
    assert_eq!(hex_shaped("ca-0000000123", 5), None);
    assert_eq!(hex_shaped("part-000000000-c000", 8), None);
}

#[test]
fn test_flat_cut_candidates_numeric_tail() {
    // Numeric tail: the cut lands at the numeric midpoint of the range,
    // strictly above the cursor.
    let candidate = flat_cut_candidate("obj-0014", "", "obj-0214").unwrap();
    assert!(candidate.as_str() > "obj-0014", "{}", candidate);
    assert_eq!(candidate, "obj-0114");
}

#[test]
fn test_flat_cut_candidates_respect_end_bound() {
    let c = flat_cut_candidate("prefix-3/object-000123", "", "prefix-3/p").unwrap();
    assert!(c.as_str() > "prefix-3/object-000123", "{}", c);
    assert!(c.as_str() < "prefix-3/p", "{}", c);
}

#[test]
fn test_flat_cut_candidates_listing_prefix_scopes_tail() {
    // The cut lies between two keys under the listing prefix, so the
    // candidate stays under the listing prefix scope.
    let c = flat_cut_candidate("logs/2026/abcdef", "logs/", "logs/2027/zz").unwrap();
    assert!(c.starts_with("logs/"), "{}", c);
}

#[test]
fn test_flat_cut_candidates_empty_or_non_ascii_tail() {
    assert!(flat_cut_candidate("", "", "").is_none());
    // Multibyte keys yield valid UTF-8 candidates, never split characters.
    let c = flat_cut_candidate("中文键", "", "中文键键").unwrap();
    assert!(std::str::from_utf8(c.as_bytes()).is_ok());
    assert!(c.as_str() > "中文键" && c.as_str() < "中文键键", "{}", c);
}

#[tokio::test]
async fn test_discover_high_key_hex_resolves_in_single_round_per_position() {
    let keys: Vec<String> = (0..4096u32).map(|i| format!("{i:04x}/obj")).collect();
    let probes = std::sync::atomic::AtomicUsize::new(0);
    let high = discover_high_key("", &keys[0], None, &|sa: String| {
        probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let next = keys.iter().find(|k| k.as_str() > sa.as_str()).cloned();
        std::future::ready(Ok::<Option<String>, String>(next))
    })
    .await
    .unwrap()
    .unwrap();
    assert!(
        high.starts_with("0fff/"),
        "expected high near 0fff/, got {high}"
    );
    // Uppercase hex test as well (`0000/`..`FFFF/`).
    let ukeys: Vec<String> = (0..65536u32)
        .step_by(17)
        .map(|i| format!("{i:04X}/obj"))
        .collect();
    let high_upper = discover_high_key("", &ukeys[0], None, &|sa: String| {
        let next = ukeys.iter().find(|k| k.as_str() > sa.as_str()).cloned();
        std::future::ready(Ok::<Option<String>, String>(next))
    })
    .await
    .unwrap()
    .unwrap();
    assert!(
        high_upper.starts_with("FFF"),
        "expected uppercase hex high near FFF*, got {high_upper}"
    );
}

#[tokio::test]
async fn test_refine_contiguous_tail_caps_probes_for_small_gap() {
    let probes = std::sync::atomic::AtomicUsize::new(0);
    let keys: Vec<String> = (0..12_000).map(|i| format!("obj-{i:06}")).collect();
    let res = super::refine_contiguous_tail(&keys[0], &keys[999], "", 10, 14, &|sa: String| {
        probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let next = keys.iter().find(|k| k.as_str() > sa.as_str()).cloned();
        std::future::ready(Ok::<Option<String>, String>(next))
    })
    .await;
    assert!(res.is_some());
    assert_eq!(
        probes.load(std::sync::atomic::Ordering::Relaxed),
        3,
        "4-page gap should issue at most 3 probes, not 52"
    );
}

#[test]
fn test_run_scale_spans_to_rejects_out_of_alphabet_and_computes_past_ceiling() {
    let scale = super::RunScale::new("0000/", "03e7/", "").unwrap();
    assert_eq!(scale.spans_to("0000/a"), Some(0.0));
    assert!(scale.spans_to("07ce/a").is_some());
    assert_eq!(
        scale.spans_to("zzz/a"),
        None,
        "out-of-alphabet key must return None instead of mapping digits to 0"
    );
    assert_eq!(scale.spans_to("/a"), None);
    assert_eq!(scale.past_ceiling_key().as_deref(), Some("fffg"));

    let dec = super::RunScale::new("p/0000/", "p/0999/", "p/").unwrap();
    assert_eq!(dec.spans_to("p/abcd/"), None);
    assert_eq!(dec.past_ceiling_key().as_deref(), Some("p/999:"));
}

#[tokio::test]
async fn test_discover_high_key_short_circuits_when_lo_ge_end() {
    let probes = std::sync::atomic::AtomicUsize::new(0);
    let probe = |_sa: String| {
        probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        std::future::ready(Ok::<Option<String>, String>(Some("z".to_string())))
    };
    assert_eq!(
        discover_high_key("", "m", Some("m"), &probe).await.unwrap(),
        None
    );
    assert_eq!(
        discover_high_key("", "z", Some("m"), &probe).await.unwrap(),
        None
    );
    assert_eq!(
        probes.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "discover_high_key must fire 0 probes when lo >= end"
    );
}

#[test]
fn test_run_scale_from_samples_rejects_coarse_multi_segment_prefixes() {
    // Hive daily partitions spanning 2020..2022 (1,000 prefixes): leading
    // year token only spans 3 values and 99.8% of adjacent entries collide.
    let mut daily = Vec::with_capacity(1000);
    let days_in_month = [31u32, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    'outer: for year in 2020u32..=2026 {
        for (m_idx, &days) in days_in_month.iter().enumerate() {
            for day in 1..=days {
                daily.push(format!("dt={year:04}-{:02}-{day:02}/", m_idx + 1));
                if daily.len() == 1000 {
                    break 'outer;
                }
            }
        }
    }
    assert!(
        super::RunScale::from_samples(&daily, "").is_none(),
        "Hive daily dt=YYYY-MM-DD/ prefixes must not mis-fit year as single token"
    );

    // Hive hourly partitions spanning ~41 days (1,000 prefixes): leading
    // month token spans 2 values with ~99.9% adjacent collisions.
    let mut hourly = Vec::with_capacity(1000);
    'hourly_outer: for month in 1u32..=12 {
        for day in 1u32..=28 {
            for hour in 0u32..24 {
                hourly.push(format!("dt=2025-{month:02}-{day:02}-{hour:02}/"));
                if hourly.len() == 1000 {
                    break 'hourly_outer;
                }
            }
        }
    }
    assert!(
        super::RunScale::from_samples(&hourly, "").is_none(),
        "Hive hourly dt=YYYY-MM-DD-HH/ prefixes must not mis-fit month as single token"
    );

    // Genuine 4-digit hex wide prefixes (0000/..03e7/) MUST still fit.
    let hex_prefixes: Vec<String> = (0..1000u32).map(|i| format!("{i:04x}/")).collect();
    let hex_scale = super::RunScale::from_samples(&hex_prefixes, "")
        .expect("genuine hex prefix series must fit RunScale");
    assert_eq!(hex_scale.alphabet.len(), 16);

    // Genuine decimal wide prefixes (part-00000/..part-00999/) MUST still fit.
    let dec_prefixes: Vec<String> = (0..1000u32).map(|i| format!("part-{i:05}/")).collect();
    let dec_scale = super::RunScale::from_samples(&dec_prefixes, "")
        .expect("genuine decimal prefix series must fit RunScale");
    assert_eq!(dec_scale.alphabet.len(), 10);
}

#[tokio::test]
async fn test_size_run_pages_detects_post_scope_key_on_uuidv7_ceiling() {
    // Page 1 spans 0193c5a0-0000..0193c5a0-7ce0; next 65.5s window starts at 0193c5a1-.
    let keys: Vec<String> = (0..5_000usize)
        .map(|i| {
            let ts_ms: u64 = 0x0193_c5a0_0000 + (i as u64) * 32;
            let hi = (ts_ms >> 16) as u32;
            let lo = (ts_ms & 0xffff) as u16;
            format!("{hi:08x}-{lo:04x}-7000-8000-{i:012x}")
        })
        .collect();
    let sized = super::size_run_pages(&keys[0], &keys[999], "", &|sa: String| {
        let next = keys.iter().find(|k| k.as_str() > sa.as_str()).cloned();
        std::future::ready(Ok::<Option<String>, String>(next))
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(sized.reached, 2);
    assert!(
        sized
            .post_scope_key
            .as_deref()
            .is_some_and(|k| k.starts_with("0193c5a1-")),
        "expected post_scope_key in next UUIDv7 window, got {:?}",
        sized.post_scope_key
    );
}

#[test]
fn test_all_digit_endpoint_uuidv7_uses_hex_radix() {
    // Both Page-1 endpoints happen to have only 0-9 across all 36 bytes
    // while middle keys contain hex letters a-f.
    let first = "01931234-0000-7000-8000-000000000000";
    let last = "01931234-0399-7000-8000-000000000999";
    let scale = super::RunScale::new(first, last, "").expect("all-digit UUIDv7 must model");
    assert_eq!(
        scale.alphabet.len(),
        16,
        "must use base-16 hex, not base-10"
    );
    assert!(
        scale
            .spans_to("01931234-a000-7000-8000-000000000000")
            .is_some(),
        "hex letters a-f must lie within scale"
    );
    let past = scale.past_ceiling_key().unwrap();
    assert!(
        past.as_str() > "01931234-ffff-7fff-ffff-ffffffffffff",
        "past_ceiling_key '{past}' must jump past ffff, not 9999"
    );

    // Full-page samples with uppercase middle keys infer uppercase hex.
    let samples = vec![
        first.to_string(),
        "01931234-01AF-7000-8000-000000000100".to_string(),
        last.to_string(),
    ];
    let upper_scale = super::RunScale::from_samples(&samples, "").unwrap();
    assert_eq!(upper_scale.alphabet.len(), 16);
    assert!(upper_scale.alphabet.contains(&b'F'));
}

#[tokio::test]
async fn test_bounded_calendar_gap_find_flat_cuts_avoids_high_key_storm() {
    // Adjacent directory-delimited prefixes must stay inside lo's directory
    // rather than overshooting to 'W' (> '/').
    let mid = super::midpoint("dt=2025-12-01-00/part-000", "dt=2025-12-01-01/part-000")
        .expect("adjacent hour dirs must produce a midpoint");
    assert!(
        mid.starts_with("dt=2025-12-01-00/"),
        "midpoint '{mid}' overshot directory boundary"
    );

    // Bounded calendar-gap range (hours 12..23 with 24..99 empty): must find
    // a cut in <= 10 probes instead of launching a ~55-probe discover_high_key storm.
    let mut keys = Vec::new();
    for h in 12..24u32 {
        for i in 0..10u32 {
            keys.push(format!("dt=2025-12-01-{h:02}/obj-{i:04}"));
        }
    }
    keys.push("dt=2025-12-02-00/obj-0000".to_string());
    let probes = std::sync::atomic::AtomicUsize::new(0);
    let (cuts, _) = super::find_flat_cuts(
        "",
        &keys[0],
        Some("dt=2025-12-02-00/obj-0000"),
        None,
        7,
        true,
        &|sa: String| {
            probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let next = keys.iter().find(|k| k.as_str() > sa.as_str()).cloned();
            std::future::ready(Ok::<Option<String>, String>(next))
        },
    )
    .await
    .unwrap();
    let total = probes.load(std::sync::atomic::Ordering::Relaxed);
    assert!(!cuts.is_empty(), "expected cut inside hours 12..23");
    assert!(
        total <= 10,
        "bounded calendar-gap range burned {total} probes (expected <= 10)"
    );
}

#[test]
fn run_scale_coarse_varying_suffix_handles_multibyte_utf8_without_panic() {
    // Regression: `19-0000` vs `2日-0000` produces `scope=""`, `width=2`, `lo=19`, `hi=20`.
    // Byte offset 2 lands inside `'日'` (bytes 1..4 of `"2日-0000"`). Comparing raw bytes
    // must succeed without panicking on a non-UTF-8 char boundary.
    let scale = super::RunScale::new("19-0000", "2日-0000", "").expect("numeric RunScale");
    assert!(scale.has_coarse_varying_suffix("19-0000", "2日-0000"));

    // Also verify 4-byte emoji UTF-8 after a shorter high numeric run.
    let scale2 = super::RunScale::new("199-a", "2🚀-b", "").expect("numeric RunScale");
    assert!(scale2.has_coarse_varying_suffix("199-a", "2🚀-b"));
}

#[tokio::test]
async fn cjk_flat_keys_unicode_run_scale_and_fraction_cut_with_low_probes() {
    // 1. Surrogate-safe Unicode dense mapping across 0xD7FF..=0xE000.
    let lo_sur = "\u{D7FF}a";
    let hi_sur = "\u{E002}z";
    for j in 1..=5u64 {
        if let Some(c) = super::fraction(lo_sur, hi_sur, j, 6) {
            assert!(c.as_str() > lo_sur && c.as_str() < hi_sur, "bad cut {c:?}");
        }
    }
    assert_eq!(
        super::dense_to_char(super::char_to_dense('\u{D7FF}')),
        Some('\u{D7FF}')
    );
    assert_eq!(
        super::dense_to_char(super::char_to_dense('\u{E000}')),
        Some('\u{E000}')
    );
    assert_eq!(
        super::char_to_dense('\u{D7FF}') + 1,
        super::char_to_dense('\u{E000}')
    );

    // 2. 50,000 pure-CJK initial keys spanning U+4E00..=U+9FA5 (50 pages of 1,000).
    let span = 0x9FA5u32 - 0x4E00u32 + 1;
    let mut keys = Vec::with_capacity(50_000);
    for i in 0..50_000u32 {
        let cp = 0x4E00u32 + ((u64::from(i) * u64::from(span)) / 50_000) as u32;
        let ch = char::from_u32(cp).unwrap();
        keys.push(format!("{ch}-{i:05}"));
    }
    keys.sort();
    keys.dedup();
    assert_eq!(keys.len(), 50_000);

    // RunScale::new models page 1 (`keys[0]..keys[999]`) cleanly.
    let scale = super::RunScale::new(&keys[0], &keys[999], "").expect("Unicode RunScale");
    assert!(scale.alphabet.is_empty());
    let probes = std::sync::atomic::AtomicUsize::new(0);
    let sizing = super::size_run_pages_dense(&keys[0], &keys[999], "", &|sa: String| {
        probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let idx = keys.partition_point(|k| k.as_str() <= sa.as_str());
        std::future::ready(Ok::<Option<String>, String>(keys.get(idx).cloned()))
    })
    .await
    .unwrap()
    .expect("CJK dense sizing");
    let sizing_probes = probes.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        sizing_probes <= 16,
        "CJK RunScale sizing burned {sizing_probes} probes (expected <= 16)"
    );
    assert!(
        (32..=80).contains(&sizing.reached),
        "CJK RunScale sizing reached {} pages (expected ~50)",
        sizing.reached
    );

    // Quantile cuts across the full CJK keyspace use direct Unicode fraction().
    let cands = super::quantile_candidates(&keys[999], "", keys.last().unwrap(), 31);
    assert_eq!(cands.len(), 31);
    for w in cands.windows(2) {
        assert!(w[0] < w[1], "candidates must be strictly ascending");
    }
    // Total probes (sizing + 31 quantile cuts) stays well under 50 (< data_requests).
    assert!(
        sizing_probes + cands.len() < 50,
        "total CJK probes {} must stay < 50 data requests",
        sizing_probes + cands.len()
    );
}
