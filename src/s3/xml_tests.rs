use super::*;

fn parse_v2_chunks(xml: &[u8], chunk_size: usize) -> ListV2Page {
    let mut p = ListV2StreamParser::new(false, Some(100));
    for ch in xml.chunks(chunk_size) {
        p.feed(ch).unwrap();
    }
    p.finish().unwrap()
}

fn parse_versions_chunks(xml: &[u8], chunk_size: usize) -> ListVersionsPage {
    let mut p = ListVersionsStreamParser::new(Some(100));
    for ch in xml.chunks(chunk_size) {
        p.feed(ch).unwrap();
    }
    p.finish().unwrap()
}

#[test]
fn chunk_boundary_invariance_with_namespaces_comments_cdata_and_unicode() {
    let xml = concat!(
        "\u{FEFF}<?xml version=\"1.0\" encoding=\"UTF-8\"?>",
        "<!-- leading comment -->",
        "<s3:ListBucketResult xmlns:s3=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        "<s3:Name>bucket</s3:Name>",
        "<s3:EncodingType>url</s3:EncodingType>",
        "<s3:KeyCount>3</s3:KeyCount>",
        "<s3:IsTruncated>true</s3:IsTruncated>",
        "<s3:NextContinuationToken>tok+1%2F&amp;x</s3:NextContinuationToken>",
        "<s3:Contents attr=\"x>y\">",
        "<s3:Key xml:space=\"preserve\">a+b%20%E6%97%A5&amp;c</s3:Key>",
        "<s3:LastModified>2026-05-17T01:02:03.456Z</s3:LastModified>",
        "<s3:ETag>&quot;0123456789abcdef0123456789abcdef-4&quot;</s3:ETag>",
        "<s3:Size>42</s3:Size>",
        "<s3:StorageClass>GLACIER</s3:StorageClass>",
        "<s3:ChecksumAlgorithm>CRC64NVME</s3:ChecksumAlgorithm>",
        "<s3:Owner><s3:ID>1</s3:ID><s3:DisplayName>u</s3:DisplayName></s3:Owner>",
        "</s3:Contents>",
        "<!-- middle comment -->",
        "<s3:Contents>",
        "<s3:Key><![CDATA[dir/cdata&raw]]>+%21</s3:Key>",
        "<s3:LastModified>1969-12-31T23:59:59Z</s3:LastModified>",
        "<s3:ETag>\"vendor-non-md5\"</s3:ETag>",
        "<s3:Size>0</s3:Size>",
        "<s3:StorageClass/>",
        "</s3:Contents>",
        "<s3:CommonPrefixes><s3:Prefix>sub+dir/</s3:Prefix></s3:CommonPrefixes>",
        "</s3:ListBucketResult>"
    );

    let full = parse_v2_chunks(xml.as_bytes(), xml.len());
    assert!(full.is_truncated);
    assert_eq!(full.next_continuation_token.as_deref(), Some("tok+1%2F&x"));
    assert_eq!(full.key_count, Some(3));
    assert_eq!(full.common_prefixes, vec!["sub dir/"]);
    assert_eq!(full.objects.len(), 2);
    assert_eq!(full.objects.key(0), "a b 日&c");
    assert_eq!(full.objects.size(0), 42);
    assert_eq!(full.objects.etag_parts_at(0), 4);
    assert_eq!(
        full.objects.storage_class_name_at(0).as_deref(),
        Some("GLACIER")
    );
    assert_eq!(full.objects.key(1), "dir/cdata&raw !");
    assert_eq!(full.objects.etag_other_at(1), Some("vendor-non-md5"));
    assert_eq!(full.objects.last_modified_millis(1), 0); // pre-1970 clamped

    // Verify byte-for-byte identical result at every pathological chunk size.
    for chunk_size in [1, 2, 3, 5, 7, 13, 19, 64] {
        let streamed = parse_v2_chunks(xml.as_bytes(), chunk_size);
        assert_eq!(
            streamed.is_truncated, full.is_truncated,
            "chunk={chunk_size}"
        );
        assert_eq!(
            streamed.next_continuation_token, full.next_continuation_token,
            "chunk={chunk_size}"
        );
        assert_eq!(
            streamed.common_prefixes, full.common_prefixes,
            "chunk={chunk_size}"
        );
        assert_eq!(
            streamed.objects.len(),
            full.objects.len(),
            "chunk={chunk_size}"
        );
        for i in 0..full.objects.len() {
            assert_eq!(
                streamed.objects.key(i),
                full.objects.key(i),
                "chunk={chunk_size} row={i}"
            );
            assert_eq!(
                streamed.objects.size(i),
                full.objects.size(i),
                "chunk={chunk_size} row={i}"
            );
            assert_eq!(
                streamed.objects.etag_md5_at(i),
                full.objects.etag_md5_at(i),
                "chunk={chunk_size} row={i}"
            );
            assert_eq!(
                streamed.objects.etag_other_at(i),
                full.objects.etag_other_at(i),
                "chunk={chunk_size} row={i}"
            );
        }
    }
}

#[test]
fn versions_chunk_boundary_invariance_and_error_xml() {
    let xml = concat!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>",
        "<ListVersionsResult>",
        "<EncodingType>url</EncodingType>",
        "<IsTruncated>true</IsTruncated>",
        "<NextKeyMarker>k+1</NextKeyMarker>",
        "<NextVersionIdMarker>v1</NextVersionIdMarker>",
        "<Version><Key>k+1</Key><VersionId>v2</VersionId><IsLatest>true</IsLatest>",
        "<LastModified>2026-01-01T00:00:00Z</LastModified>",
        "<ETag>&quot;0123456789abcdef0123456789abcdef&quot;</ETag><Size>9</Size>",
        "<StorageClass>STANDARD</StorageClass></Version>",
        "<DeleteMarker><Key>k+2</Key><VersionId>dm1</VersionId><IsLatest>false</IsLatest>",
        "<LastModified>1965-01-01T00:00:00Z</LastModified></DeleteMarker>",
        "</ListVersionsResult>"
    );
    let full = parse_versions_chunks(xml.as_bytes(), xml.len());
    assert!(full.is_truncated);
    assert_eq!(full.next_key_marker.as_deref(), Some("k 1"));
    assert_eq!(full.next_version_id_marker.as_deref(), Some("v1"));
    assert_eq!(full.versions.len(), 1);
    assert_eq!(full.versions.key(0), "k 1");
    assert_eq!(full.versions.version_id_at(0), Some("v2"));
    assert!(full.versions.is_latest_at(0));
    assert_eq!(full.markers.len(), 1);
    assert_eq!(full.markers.key(0), "k 2");
    assert!(full.markers.is_delete_marker_at(0));
    assert!(full.markers_raw_ms[0] < 0);

    for chunk_size in [1, 3, 7, 17] {
        let s = parse_versions_chunks(xml.as_bytes(), chunk_size);
        assert_eq!(s.next_key_marker, full.next_key_marker);
        assert_eq!(s.versions.key(0), full.versions.key(0));
        assert_eq!(s.markers.key(0), full.markers.key(0));
        assert_eq!(s.markers_raw_ms, full.markers_raw_ms);
    }

    let err = parse_error_xml(
        b"<Error><Code>SlowDown</Code><Message>Please reduce &amp; retry</Message><RequestId>R1</RequestId><HostId>H1</HostId></Error>",
    );
    assert_eq!(err.code.as_deref(), Some("SlowDown"));
    assert_eq!(err.message.as_deref(), Some("Please reduce & retry"));
    assert_eq!(err.request_id.as_deref(), Some("R1"));
    assert_eq!(err.host_id.as_deref(), Some("H1"));

    let uid = parse_upload_id_xml(
        b"<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>up-123</UploadId></InitiateMultipartUploadResult>",
    )
    .unwrap();
    assert_eq!(uid, "up-123");
}

// ── Differential tests against dev-dependency aws-sdk-s3 ──

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

type PropsView = (u8, u8, u16, u32, u64, u64, [u8; 16]);

fn props_view(p: &crate::core::ObjectProps) -> PropsView {
    (
        p.flags,
        p.status,
        (u16::from(p.storage_class) << 8) | u16::from(p.vflags),
        p.etag_parts,
        p.last_modified,
        p.size,
        p.etag_md5,
    )
}

fn page_rows_view(page: &ObjectPage) -> Vec<(String, PropsView)> {
    page.iter()
        .map(|(k, p)| (k.to_string(), props_view(&p)))
        .collect()
}

fn other_etags(page: &ObjectPage) -> Vec<Option<String>> {
    page.iter()
        .map(|(_, p)| p.etag_other().map(str::to_string))
        .collect()
}

#[test]
fn timestamps_match_sdk_parser_differential() {
    use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
    let mut samples: Vec<String> = vec![
        "2026-05-17T00:00:00.000Z".into(),
        "2026-05-17T00:00:00Z".into(),
        "2026-05-17T23:59:59.999999999Z".into(),
        "2024-02-29T12:34:56.5Z".into(),
        "2000-02-29T00:00:00Z".into(),
        "1970-01-01T00:00:00Z".into(),
        "1969-12-31T23:59:59.500Z".into(),
        "1900-01-01T00:00:00Z".into(),
        "0001-01-01T00:00:00Z".into(),
        "9999-12-31T23:59:59.999Z".into(),
        "2026-05-17T00:00:00+02:00".into(),
        "2026-05-17T00:00:00.123-07:30".into(),
        "2026-05-17t00:00:00z".into(),
        "2016-12-31T23:59:60Z".into(),
        "2026-05-17T00:00:00.1234567891Z".into(),
    ];
    let mut rng = Rng(0x5eed);
    for _ in 0..2000 {
        let frac = match rng.below(4) {
            0 => String::new(),
            1 => ".000".into(),
            2 => format!(".{}", rng.below(1_000_000)),
            _ => format!(".{:09}", rng.below(1_000_000_000)),
        };
        samples.push(format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}{frac}Z",
            1900 + rng.below(250),
            1 + rng.below(12),
            1 + rng.below(28),
            rng.below(24),
            rng.below(60),
            rng.below(60)
        ));
    }
    let mut cache = DateCache::default();
    for s in &samples {
        let sdk = DateTime::from_str(s, DateTimeFormat::DateTimeWithOffset)
            .ok()
            .map(|d| d.to_millis().unwrap_or(0));
        let ours = parse_timestamp_millis(s, &mut cache).ok();
        assert_eq!(ours, sdk, "{s}");
    }
}

#[derive(Debug, Clone)]
struct PageServer {
    pages: std::sync::Arc<Vec<(u16, String)>>,
}

impl aws_smithy_runtime_api::client::http::HttpClient for PageServer {
    fn http_connector(
        &self,
        _settings: &aws_smithy_runtime_api::client::http::HttpConnectorSettings,
        _components: &aws_sdk_s3::config::RuntimeComponents,
    ) -> aws_smithy_runtime_api::client::http::SharedHttpConnector {
        aws_smithy_runtime_api::client::http::SharedHttpConnector::new(self.clone())
    }
}

impl aws_smithy_runtime_api::client::http::HttpConnector for PageServer {
    fn call(
        &self,
        request: aws_smithy_runtime_api::client::orchestrator::HttpRequest,
    ) -> aws_smithy_runtime_api::client::http::HttpConnectorFuture {
        let uri = request.uri().to_string();
        let index: usize = uri
            .split(['?', '&'])
            .find_map(|part| {
                part.strip_prefix("continuation-token=")
                    .or_else(|| part.strip_prefix("key-marker="))
            })
            .and_then(|n| n.parse().ok())
            .expect("page index in continuation token");
        let (status, body) = &self.pages[index];
        let sdk_body = aws_sdk_s3::primitives::SdkBody::from(body.as_bytes().to_vec());
        let response = aws_smithy_runtime_api::client::orchestrator::HttpResponse::new(
            aws_smithy_runtime_api::http::StatusCode::try_from(*status).unwrap(),
            sdk_body,
        );
        aws_smithy_runtime_api::client::http::HttpConnectorFuture::ready(Ok(response))
    }
}

fn sdk_test_client(pages: Vec<(u16, String)>) -> aws_sdk_s3::Client {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
        .region(aws_sdk_s3::config::Region::new("us-east-1"))
        .credentials_provider(aws_sdk_s3::config::Credentials::new(
            "AKIDTEST", "secret", None, None, "test",
        ))
        .endpoint_url("http://127.0.0.1:9")
        .force_path_style(true)
        .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
        .http_client(PageServer {
            pages: std::sync::Arc::new(pages),
        })
        .build();
    aws_sdk_s3::Client::from_conf(config)
}

const KEY_CHARS: &[char] = &[
    'a', 'b', 'z', 'A', 'Z', '0', '9', '/', '/', '-', '_', '.', ' ', '=', '+', '%', '&', '<', '>',
    '"', '\'', ';', '#', 'é', 'ß', '中', '日', '🍕', '\u{1}', '\u{1f}', '\u{7f}', '\t', '\n', '\r',
    '\u{a0}', '\u{fffd}',
];

fn escape_key_char(rng: &mut Rng, c: char, out: &mut String) {
    let numeric = |rng: &mut Rng, out: &mut String| {
        if rng.chance(50) {
            out.push_str(&format!("&#{};", c as u32));
        } else if rng.chance(50) {
            out.push_str(&format!("&#x{:x};", c as u32));
        } else {
            out.push_str(&format!("&#x{:X};", c as u32));
        }
    };
    match c {
        '&' => match rng.below(3) {
            0 => out.push_str("&amp;"),
            _ => numeric(rng, out),
        },
        '<' => match rng.below(3) {
            0 => out.push_str("&lt;"),
            _ => numeric(rng, out),
        },
        '>' if rng.chance(50) => out.push_str("&gt;"),
        '"' if rng.chance(50) => out.push_str("&quot;"),
        '\'' if rng.chance(50) => out.push_str("&apos;"),
        c if (c as u32) < 0x20 && !matches!(c, '\t' | '\n' | '\r') => numeric(rng, out),
        _ if rng.chance(8) => numeric(rng, out),
        c => out.push(c),
    }
}

fn gen_key(rng: &mut Rng) -> String {
    let len = if rng.chance(2) { 0 } else { 1 + rng.below(40) };
    let mut xml = String::new();
    for _ in 0..len {
        let c = *rng.pick(KEY_CHARS);
        escape_key_char(rng, c, &mut xml);
    }
    xml
}

fn gen_hex(rng: &mut Rng, len: usize) -> String {
    let digits = if rng.chance(20) {
        "0123456789ABCDEF"
    } else {
        "0123456789abcdef"
    };
    (0..len)
        .map(|_| digits.as_bytes()[rng.below(16) as usize] as char)
        .collect()
}

fn gen_etag(rng: &mut Rng) -> Option<String> {
    let hex = gen_hex(rng, 32);
    Some(match rng.below(12) {
        0 => return None,
        1 => format!("\"{hex}\""),
        2 => format!("&quot;{hex}-{}&quot;", 1 + rng.below(10_000)),
        3 => format!("&#34;{hex}&#x22;"),
        4 => format!("&quot;{}g&quot;", &hex[..31]),
        5 => format!("&quot;{hex}-x&quot;"),
        6 => format!("&quot;{hex}-&quot;"),
        7 => String::new(),
        8 => format!("\"é{}\"", &hex[..30]),
        _ => format!("&quot;{hex}&quot;"),
    })
}

fn gen_timestamp(rng: &mut Rng) -> Option<String> {
    let frac = match rng.below(5) {
        0 => String::new(),
        1 => ".000".into(),
        2 => format!(".{}", rng.below(10)),
        3 => format!(".{:06}", rng.below(1_000_000)),
        _ => format!(".{:09}", rng.below(1_000_000_000)),
    };
    let base = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}{frac}",
        1960 + rng.below(80),
        1 + rng.below(12),
        1 + rng.below(28),
        rng.below(24),
        rng.below(60),
        rng.below(60)
    );
    Some(match rng.below(20) {
        0 => return None,
        1 => format!("{base}+05:30"),
        2 => format!("{base}-08:00"),
        3 => base.replace('T', "t") + "z",
        4 => "2016-12-31T23:59:60Z".into(),
        _ => format!("{base}Z"),
    })
}

fn gen_size(rng: &mut Rng) -> Option<String> {
    Some(match rng.below(20) {
        0 => return None,
        1 => format!("+{}", rng.below(1000)),
        2 => format!("-{}", rng.below(1000)),
        3 => format!("{:05}", rng.below(1000)),
        4 => (i64::MAX).to_string(),
        _ => (rng.next() >> (1 + rng.below(63))).to_string(),
    })
}

fn gen_contents(rng: &mut Rng, pretty: bool) -> String {
    let mut children: Vec<String> = Vec::new();
    children.push(format!("<Key>{}</Key>", gen_key(rng)));
    if let Some(ts) = gen_timestamp(rng) {
        children.push(format!("<LastModified>{ts}</LastModified>"));
    }
    if let Some(etag) = gen_etag(rng) {
        children.push(if etag.is_empty() && rng.chance(50) {
            "<ETag/>".into()
        } else {
            format!("<ETag>{etag}</ETag>")
        });
    }
    if let Some(size) = gen_size(rng) {
        children.push(format!("<Size>{size}</Size>"));
    }
    if rng.chance(60) {
        children.push(format!(
            "<StorageClass>{}</StorageClass>",
            rng.pick(&["STANDARD", "GLACIER", "INTELLIGENT_TIERING", "X&amp;Y"])
        ));
    }
    if rng.chance(20) {
        children.push("<StorageClass/>".into());
    }
    for _ in 0..rng.below(3) {
        children.push(format!(
            "<ChecksumAlgorithm>{}</ChecksumAlgorithm>",
            rng.pick(&["CRC32", "CRC32C", "SHA1", "SHA256", "CRC64NVME"])
        ));
    }
    if rng.chance(30) {
        children.push("<ChecksumType>FULL_OBJECT</ChecksumType>".into());
    }
    if rng.chance(20) {
        children.push(format!(
            "<Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner>",
            gen_hex(rng, 16),
            gen_key(rng)
        ));
    }
    if rng.chance(15) {
        children.push(format!("<FutureField>{}</FutureField>", gen_key(rng)));
    }
    if rng.chance(10) {
        children.push("<!-- note -->".into());
    }
    for i in (1..children.len()).rev() {
        let j = rng.below(i as u64 + 1) as usize;
        children.swap(i, j);
    }
    let sep = if pretty { "\n    " } else { "" };
    let mut xml = String::from("<Contents>");
    for child in children {
        xml.push_str(sep);
        xml.push_str(&child);
    }
    xml.push_str(if pretty {
        "\n  </Contents>"
    } else {
        "</Contents>"
    });
    xml
}

fn gen_v2_page(rng: &mut Rng) -> String {
    let pretty = rng.chance(30);
    let nl = if pretty { "\n  " } else { "" };
    let mut parts: Vec<String> = Vec::new();
    for _ in 0..rng.below(25) {
        parts.push(gen_contents(rng, pretty));
    }
    for _ in 0..rng.below(4) {
        let at = rng.below(parts.len() as u64 + 1) as usize;
        parts.insert(
            at,
            format!(
                "<CommonPrefixes><Prefix>{}/</Prefix></CommonPrefixes>",
                gen_key(rng)
            ),
        );
    }
    let mut body = String::new();
    if rng.chance(80) {
        body.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    }
    body.push_str(if rng.chance(80) {
        "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
    } else {
        "<ListBucketResult>"
    });
    body.push_str(&format!("{nl}<Name>bucket</Name>{nl}<Prefix></Prefix>"));
    body.push_str(&format!("{nl}<KeyCount>{}</KeyCount>", parts.len()));
    body.push_str(&format!("{nl}<MaxKeys>1000</MaxKeys>"));
    match rng.below(3) {
        0 => body.push_str(&format!("{nl}<IsTruncated>true</IsTruncated>")),
        1 => body.push_str(&format!("{nl}<IsTruncated>false</IsTruncated>")),
        _ => {}
    }
    if rng.chance(50) {
        body.push_str(&format!(
            "{nl}<NextContinuationToken>{}</NextContinuationToken>",
            gen_key(rng)
        ));
    }
    for part in parts {
        body.push_str(nl);
        body.push_str(&part);
    }
    body.push_str(if pretty {
        "\n</ListBucketResult>\n"
    } else {
        "</ListBucketResult>"
    });
    body
}

#[tokio::test]
async fn list_v2_differential_against_sdk_deserializer() {
    let mut rng = Rng(0x0123_4567_89ab_cdef);
    let generated: Vec<String> = (0..600).map(|_| gen_v2_page(&mut rng)).collect();
    let client = sdk_test_client(generated.iter().map(|b| (200u16, b.clone())).collect());

    let mut rows_compared = 0usize;
    for (index, body) in generated.iter().enumerate() {
        let sdk = client
            .list_objects_v2()
            .bucket("bucket")
            .continuation_token(index.to_string())
            .send()
            .await
            .unwrap_or_else(|e| panic!("SDK rejected page {index}: {e}\n{body}"));

        // Feed through streaming parser in variable pseudo-random chunk sizes.
        let mut parser = ListV2StreamParser::new(false, Some(100));
        let bytes = body.as_bytes();
        let mut at = 0;
        let mut step = (index % 7) * 97 + 13;
        while at < bytes.len() {
            let end = (at + step).min(bytes.len());
            parser
                .feed(&bytes[at..end])
                .unwrap_or_else(|e| panic!("page {index} feed failed: {e}\n{body}"));
            at = end;
            step = step * 3 % 4093 + 1;
        }
        let page = parser
            .finish()
            .unwrap_or_else(|e| panic!("page {index} finish failed: {e}\n{body}"));

        let expected_rows: Vec<(String, PropsView)> = sdk
            .contents()
            .iter()
            .filter_map(|o| {
                Some((
                    o.key()?.to_string(),
                    props_view(&crate::core::ObjectProps::from(o)),
                ))
            })
            .collect();
        let sdk_page: ObjectPage = sdk
            .contents()
            .iter()
            .filter_map(|o| {
                Some((
                    crate::core::ObjectKey::from(o.key()?),
                    crate::core::ObjectProps::from(o),
                ))
            })
            .collect();

        rows_compared += expected_rows.len();
        assert_eq!(
            page_rows_view(&page.objects),
            expected_rows,
            "page {index}: {body}"
        );
        assert_eq!(
            other_etags(&page.objects),
            other_etags(&sdk_page),
            "page {index}: {body}"
        );
        assert_eq!(
            page.is_truncated,
            sdk.is_truncated().unwrap_or(false),
            "page {index}"
        );
        assert_eq!(
            page.next_continuation_token.as_deref(),
            sdk.next_continuation_token(),
            "page {index}"
        );
        assert_eq!(page.key_count, sdk.key_count(), "page {index}");
        let expected_cps: Vec<String> = sdk
            .common_prefixes()
            .iter()
            .filter_map(|cp| cp.prefix().map(str::to_string))
            .collect();
        assert_eq!(page.common_prefixes, expected_cps, "page {index}");
    }
    assert!(rows_compared > 5_000, "rows_compared={rows_compared}");
}

fn gen_version(rng: &mut Rng, marker: bool, pretty: bool) -> String {
    let mut children: Vec<String> = Vec::new();
    children.push(format!("<Key>{}</Key>", gen_key(rng)));
    if rng.chance(95) {
        children.push(if rng.chance(3) {
            "<VersionId/>".into()
        } else {
            format!("<VersionId>{}</VersionId>", gen_key(rng))
        });
    }
    if rng.chance(95) {
        let latest = if rng.chance(50) { "true" } else { "false" };
        children.push(format!("<IsLatest>{latest}</IsLatest>"));
    }
    if let Some(ts) = gen_timestamp(rng) {
        children.push(format!("<LastModified>{ts}</LastModified>"));
    }
    if rng.chance(20) {
        children.push(format!(
            "<Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner>",
            gen_hex(rng, 16),
            gen_key(rng)
        ));
    }
    if !marker {
        if let Some(etag) = gen_etag(rng) {
            children.push(if etag.is_empty() && rng.chance(50) {
                "<ETag/>".into()
            } else {
                format!("<ETag>{etag}</ETag>")
            });
        }
        if let Some(size) = gen_size(rng) {
            children.push(format!("<Size>{size}</Size>"));
        }
        if rng.chance(60) {
            children.push(format!(
                "<StorageClass>{}</StorageClass>",
                rng.pick(&["STANDARD", "GLACIER", "DEEP_ARCHIVE", "X&amp;Y"])
            ));
        }
    }
    if rng.chance(15) {
        children.push(format!("<FutureField>{}</FutureField>", gen_key(rng)));
    }
    for i in (1..children.len()).rev() {
        let j = rng.below(i as u64 + 1) as usize;
        children.swap(i, j);
    }
    let name = if marker { "DeleteMarker" } else { "Version" };
    let sep = if pretty { "\n    " } else { "" };
    let mut xml = format!("<{name}>");
    for child in children {
        xml.push_str(sep);
        xml.push_str(&child);
    }
    xml.push_str(&format!("{}</{name}>", if pretty { "\n  " } else { "" }));
    xml
}

fn gen_versions_page(rng: &mut Rng) -> String {
    let pretty = rng.chance(30);
    let nl = if pretty { "\n  " } else { "" };
    let mut body = String::new();
    if rng.chance(80) {
        body.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    }
    body.push_str("<ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");
    body.push_str(&format!(
        "{nl}<Name>bucket</Name>{nl}<Prefix></Prefix>{nl}<KeyMarker></KeyMarker>{nl}<VersionIdMarker></VersionIdMarker>{nl}<MaxKeys>1000</MaxKeys>"
    ));
    match rng.below(3) {
        0 => body.push_str(&format!("{nl}<IsTruncated>true</IsTruncated>")),
        1 => body.push_str(&format!("{nl}<IsTruncated>false</IsTruncated>")),
        _ => {}
    }
    for _ in 0..rng.below(25) {
        let marker = rng.chance(25);
        body.push_str(nl);
        body.push_str(&gen_version(rng, marker, pretty));
    }
    if rng.chance(20) {
        body.push_str(&format!(
            "{nl}<CommonPrefixes><Prefix>{}/</Prefix></CommonPrefixes>",
            gen_key(rng)
        ));
    }
    if rng.chance(50) {
        body.push_str(&format!(
            "{nl}<NextKeyMarker>{}</NextKeyMarker>{nl}<NextVersionIdMarker>{}</NextVersionIdMarker>",
            gen_key(rng),
            gen_key(rng)
        ));
    }
    body.push_str(if pretty {
        "\n</ListVersionsResult>\n"
    } else {
        "</ListVersionsResult>"
    });
    body
}

#[tokio::test]
async fn list_versions_differential_against_sdk_deserializer() {
    let mut rng = Rng(0x0fed_cba9_8765_4321);
    let generated: Vec<String> = (0..600).map(|_| gen_versions_page(&mut rng)).collect();
    let client = sdk_test_client(generated.iter().map(|b| (200u16, b.clone())).collect());

    let mut rows_compared = 0usize;
    for (index, body) in generated.iter().enumerate() {
        let sdk = client
            .list_object_versions()
            .bucket("bucket")
            .key_marker(index.to_string())
            .send()
            .await
            .unwrap_or_else(|e| panic!("SDK rejected versions page {index}: {e}\n{body}"));

        let mut parser = ListVersionsStreamParser::new(Some(100));
        let bytes = body.as_bytes();
        let mut at = 0;
        let mut step = (index % 5) * 89 + 11;
        while at < bytes.len() {
            let end = (at + step).min(bytes.len());
            parser
                .feed(&bytes[at..end])
                .unwrap_or_else(|e| panic!("versions page {index} feed failed: {e}\n{body}"));
            at = end;
            step = step * 3 % 4093 + 1;
        }
        let page = parser
            .finish()
            .unwrap_or_else(|e| panic!("versions page {index} finish failed: {e}\n{body}"));

        let mut expected = Vec::new();
        for v in sdk.versions() {
            let Some(key) = v.key() else { continue };
            let mut props = crate::core::ObjectProps::new_open(
                0,
                v.size().map_or(0, |s| s.max(0) as u64),
                [0; 16],
            );
            if let Some(etag) = v.e_tag() {
                props.set_etag(etag);
            }
            let ms = v
                .last_modified()
                .and_then(|t| t.to_millis().ok())
                .unwrap_or(0);
            props.set_last_modified_millis(crate::core::epoch_millis_u64(ms));
            if let Some(class) = v.storage_class() {
                props.set_storage_class(class.as_str());
            }
            props.set_version(
                v.version_id().map(str::to_string),
                v.is_latest() == Some(true),
                false,
            );
            expected.push((
                key.to_string(),
                props_view(&props),
                props.version_id().map(str::to_string),
                props.etag_other().map(str::to_string),
                ms,
            ));
        }
        for m in sdk.delete_markers() {
            let Some(key) = m.key() else { continue };
            let mut props = crate::core::ObjectProps::new_open(0, 0, [0; 16]);
            let ms = m
                .last_modified()
                .and_then(|t| t.to_millis().ok())
                .unwrap_or(0);
            props.set_last_modified_millis(crate::core::epoch_millis_u64(ms));
            props.set_version(
                m.version_id().map(str::to_string),
                m.is_latest() == Some(true),
                true,
            );
            expected.push((
                key.to_string(),
                props_view(&props),
                props.version_id().map(str::to_string),
                props.etag_other().map(str::to_string),
                ms,
            ));
        }

        let actual: Vec<_> = page
            .versions
            .iter()
            .zip(page.versions_raw_ms.iter())
            .chain(page.markers.iter().zip(page.markers_raw_ms.iter()))
            .map(|((k, p), ms)| {
                (
                    k.to_string(),
                    props_view(&p),
                    p.version_id().map(str::to_string),
                    p.etag_other().map(str::to_string),
                    *ms,
                )
            })
            .collect();

        rows_compared += expected.len();
        assert_eq!(actual, expected, "versions page {index}: {body}");
        assert_eq!(
            page.is_truncated,
            sdk.is_truncated().unwrap_or(false),
            "page {index}"
        );
        assert_eq!(
            page.next_key_marker.as_deref(),
            sdk.next_key_marker(),
            "page {index}"
        );
        assert_eq!(
            page.next_version_id_marker.as_deref(),
            sdk.next_version_id_marker(),
            "page {index}"
        );
        assert_eq!(
            page.common_prefixes.len(),
            sdk.common_prefixes().len(),
            "page {index}"
        );
    }
    assert!(rows_compared > 5_000, "rows_compared={rows_compared}");
}

#[test]
fn complete_multipart_xml_catches_namespaced_errors_and_truncated_bodies() {
    // Standard AWS S3 / compatible HTTP-200 error with xmlns attribute.
    let namespaced_err = br#"<?xml version="1.0" encoding="UTF-8"?>
<Error xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message><RequestId>req-1</RequestId></Error>"#;
    match parse_complete_multipart_xml(namespaced_err).unwrap() {
        CompleteMultipartOutcome::Error(err) => {
            assert_eq!(err.code.as_deref(), Some("InternalError"));
            assert_eq!(err.request_id.as_deref(), Some("req-1"));
        }
        CompleteMultipartOutcome::Ok => panic!("namespaced <Error> must not succeed"),
    }

    // Prefixed error root `<s3:Error>`.
    let prefixed_err = br#"<s3:Error xmlns:s3="http://s3.amazonaws.com/doc/2006-03-01/"><s3:Code>SlowDown</s3:Code><s3:Message>slow down</s3:Message></s3:Error>"#;
    match parse_complete_multipart_xml(prefixed_err).unwrap() {
        CompleteMultipartOutcome::Error(err) => {
            assert_eq!(err.code.as_deref(), Some("SlowDown"));
        }
        CompleteMultipartOutcome::Ok => panic!("prefixed <s3:Error> must not succeed"),
    }

    // Empty / whitespace-only or truncated 200 body must return Err.
    assert!(parse_complete_multipart_xml(b"   \n\t  ").is_err());
    assert!(parse_complete_multipart_xml(b"<CompleteMultipartUploadResult><ETag>\"abc\"").is_err());
    assert!(parse_complete_multipart_xml(b"<UnexpectedRoot/>").is_err());

    // Valid CompleteMultipartUploadResult (with leading whitespace heartbeat).
    let ok_body = b"   \n<CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Location>https://example/b/k</Location><Bucket>b</Bucket><Key>k</Key><ETag>\"abc-2\"</ETag></CompleteMultipartUploadResult>";
    assert!(matches!(
        parse_complete_multipart_xml(ok_body).unwrap(),
        CompleteMultipartOutcome::Ok
    ));
}

#[test]
fn all_zero_md5_etag_is_preserved_distinct_from_missing_etag() {
    let xml = br#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>b</Name>
  <IsTruncated>false</IsTruncated>
  <Contents>
<Key>zero-md5</Key>
<LastModified>2026-01-01T00:00:00.000Z</LastModified>
<ETag>&quot;00000000000000000000000000000000&quot;</ETag>
<Size>12</Size>
<StorageClass>STANDARD</StorageClass>
  </Contents>
  <Contents>
<Key>no-etag</Key>
<LastModified>2026-01-01T00:00:00.000Z</LastModified>
<Size>12</Size>
<StorageClass>STANDARD</StorageClass>
  </Contents>
</ListBucketResult>"#;
    let mut parser = ListV2StreamParser::new(false, None);
    parser.feed(xml).unwrap();
    let page = parser.finish().unwrap();
    assert_eq!(page.objects.len(), 2);
    // Row 0 has valid all-zero single-part MD5 ETag (recorded in zero_md5_rows, NOT etag_other).
    let mut buf = [0u8; 43];
    assert!(page.objects.is_zero_md5_at(0));
    assert!(page.objects.etag_other_at(0).is_none());
    assert_eq!(
        page.objects.props_at(0).etag_text(&mut buf),
        Some("00000000000000000000000000000000")
    );
    // Row 1 has no ETag at all.
    assert!(!page.objects.is_zero_md5_at(1));
    assert!(page.objects.etag_other_at(1).is_none());
    assert_eq!(page.objects.props_at(1).etag_text(&mut buf), None);
}

#[test]
fn self_closing_unexpected_root_elements_are_rejected() {
    let mut v2 = ListV2StreamParser::new(false, Some(10));
    assert!(v2.feed(b"<UnexpectedRoot/>").is_err());

    let mut ver = ListVersionsStreamParser::new(Some(10));
    assert!(ver.feed(b"<UnexpectedRoot/>").is_err());

    assert!(parse_upload_id_xml(b"<UnexpectedRoot/>").is_err());
    assert!(parse_complete_multipart_xml(b"<UnexpectedRoot/>").is_err());

    let mut ok_v2 = ListV2StreamParser::new(false, Some(10));
    ok_v2.feed(b"<ListBucketResult/>").unwrap();
    assert!(ok_v2.finish().unwrap().objects.is_empty());
}

#[test]
fn complete_multipart_stream_tolerates_post_declaration_keepalive_ws_and_rejects_root_garbage() {
    let mut p = CompleteMultipartStreamParser::new();
    p.feed(b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n")
        .unwrap();
    let spaces = vec![b' '; 8192];
    for _ in 0..16 {
        p.feed(&spaces).unwrap();
    }
    p.feed(b"<CompleteMultipartUploadResult><ETag>\"ok\"</ETag></CompleteMultipartUploadResult>")
        .unwrap();
    assert!(matches!(p.finish().unwrap(), CompleteMultipartOutcome::Ok));

    // Non-whitespace garbage outside the root element (depth == 0) must fail.
    assert!(parse_complete_multipart_xml(b"garbage<CompleteMultipartUploadResult/>").is_err());
    assert!(parse_complete_multipart_xml(b"<CompleteMultipartUploadResult/>HTTP/1.1 500").is_err());
    let mut v2 = ListV2StreamParser::new(false, Some(10));
    assert!(v2.feed(b"garbage<ListBucketResult/>").is_err());
}

#[test]
fn rejects_multiple_root_xml_elements() {
    assert!(
        parse_complete_multipart_xml(
            b"<CompleteMultipartUploadResult/><Error><Code>InternalError</Code></Error>"
        )
        .is_err()
    );
    let mut v2 = ListV2StreamParser::new(false, Some(10));
    assert!(
        v2.feed(b"<ListBucketResult/><ListBucketResult/>")
            .and_then(|_| v2.finish().map(|_| ()))
            .is_err()
    );
}

#[test]
fn xml_char_refs_reject_plus_and_minus_signs() {
    for bad in [
        b"<ListBucketResult><Contents><Key>&#+65;</Key></Contents></ListBucketResult>".as_slice(),
        b"<ListBucketResult><Contents><Key>&#x+41;</Key></Contents></ListBucketResult>",
        b"<ListBucketResult><Contents><Key>&#-65;</Key></Contents></ListBucketResult>",
        b"<ListBucketResult><Contents><Key>&#x-41;</Key></Contents></ListBucketResult>",
    ] {
        let mut p = ListV2StreamParser::new(false, Some(10));
        assert!(
            p.feed(bad).and_then(|_| p.finish().map(|_| ())).is_err(),
            "signed char ref must fail: {:?}",
            String::from_utf8_lossy(bad)
        );
    }
    let mut ok = ListV2StreamParser::new(false, Some(10));
    ok.feed(b"<ListBucketResult><Contents><Key>&#65;&#x42;</Key></Contents></ListBucketResult>")
        .unwrap();
    let page = ok.finish().unwrap();
    assert_eq!(page.objects.key(0), "AB");
}

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn oracle_seeds(default: usize) -> usize {
    std::env::var("S3TL_ORACLE_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(default)
}

fn assert_pages_equal(a: &ObjectPage, b: &ObjectPage, ctx: &str) {
    assert_eq!(a.len(), b.len(), "{ctx}: len");
    for i in 0..a.len() {
        assert_eq!(a.key(i), b.key(i), "{ctx}: key[{i}]");
        assert_eq!(a.size(i), b.size(i), "{ctx}: size[{i}]");
        assert_eq!(
            a.last_modified_millis(i),
            b.last_modified_millis(i),
            "{ctx}: lm[{i}]"
        );
        assert_eq!(a.etag_md5_at(i), b.etag_md5_at(i), "{ctx}: md5[{i}]");
        assert_eq!(a.etag_parts_at(i), b.etag_parts_at(i), "{ctx}: parts[{i}]");
        assert_eq!(
            a.has_etag_md5_at(i),
            b.has_etag_md5_at(i),
            "{ctx}: has_md5[{i}]"
        );
        assert_eq!(a.etag_other_at(i), b.etag_other_at(i), "{ctx}: other[{i}]");
        assert_eq!(
            a.storage_class_at(i),
            b.storage_class_at(i),
            "{ctx}: sc[{i}]"
        );
        assert_eq!(a.version_id_at(i), b.version_id_at(i), "{ctx}: vid[{i}]");
        assert_eq!(a.is_latest_at(i), b.is_latest_at(i), "{ctx}: latest[{i}]");
        assert_eq!(
            a.is_delete_marker_at(i),
            b.is_delete_marker_at(i),
            "{ctx}: dm[{i}]"
        );
    }
}

fn feed_random_chunks(
    xml: &[u8],
    rng: &mut u64,
    mut feed_fn: impl FnMut(&[u8]) -> Result<(), String>,
) -> Result<(), String> {
    let mut off = 0usize;
    while off < xml.len() {
        let step = match splitmix64(rng) % 6 {
            0 => 1,
            1 => 2,
            2 => 3,
            3 => 7,
            4 => 35,
            _ => ((splitmix64(rng) % 64) + 1) as usize,
        };
        let end = (off + step).min(xml.len());
        feed_fn(&xml[off..end])?;
        off = end;
    }
    Ok(())
}

/// Oracle 1: Chunk-Split Invariance & Bounded-Work Oracle across ListV2,
/// ListVersions, and CompleteMultipartUpload parsers.
#[test]
fn oracle1_streaming_xml_chunk_split_invariance_and_bounded_work() {
    let seeds = oracle_seeds(24);
    let long_dec_a = format!("&#{}65;", "0".repeat(40));
    let long_hex_b = format!("&#x{}42;", "0".repeat(38));

    for seed in 0..seeds {
        let mut rng = 0x584D_4C31_0000_0001u64 ^ (seed as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let url_enc = seed % 2 == 0;
        let n_items = (splitmix64(&mut rng) % 6 + 2) as usize;

        // 1) Randomized ListBucketResult
        let mut v2_xml = String::from(
            "\u{FEFF}<?xml version=\"1.0\" encoding=\"UTF-8\"?><!-- lead - dash --><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        );
        if url_enc {
            v2_xml.push_str("<EncodingType>url</EncodingType>");
        }
        v2_xml.push_str("<IsTruncated>true</IsTruncated><NextContinuationToken>tok&amp;1</NextContinuationToken>");
        for i in 0..n_items {
            let kind = splitmix64(&mut rng) % 5;
            v2_xml.push_str("<!-- mid -->");
            v2_xml.push_str("<Contents attr=\"a>b\">");
            let key_xml = match kind {
                0 => format!("<![CDATA[dir/中文-🚀-{seed}-{i}]]>{long_dec_a}&amp;{long_hex_b}"),
                1 => format!("p/{seed}/&lt;{i}&gt;+{long_dec_a}<![CDATA[&raw]]>"),
                2 => format!("k/{seed}/%E6%97%A5+%21/{i}"),
                3 => format!("<![CDATA[a]]><![CDATA[b]]>{long_hex_b}"),
                _ => format!("plain/{seed}/{i}&apos;&quot;"),
            };
            v2_xml.push_str(&format!("<Key>{key_xml}</Key>"));
            v2_xml.push_str(&format!("<Size>{}</Size>", splitmix64(&mut rng) % 100_000));
            v2_xml.push_str("<LastModified>2026-05-17T01:02:03.456Z</LastModified>");
            match kind {
                0 => v2_xml.push_str("<ETag>\"d41d8cd98f00b204e9800998ecf8427e\"</ETag><ETag/>"),
                1 => v2_xml.push_str("<ETag>&quot;0123456789abcdef0123456789abcdef-3&quot;</ETag>"),
                2 => v2_xml.push_str("<ETag>\"00000000000000000000000000000000\"</ETag>"),
                3 => v2_xml.push_str("<ETag>\"opaque-etag\"</ETag>"),
                _ => v2_xml.push_str("<ETag/>"),
            }
            v2_xml.push_str("<StorageClass>STANDARD</StorageClass>");
            v2_xml.push_str("</Contents>");
        }
        v2_xml.push_str("<?pi data ?><CommonPrefixes><Prefix>sub+dir/</Prefix></CommonPrefixes></ListBucketResult>");
        let v2_bytes = v2_xml.as_bytes();
        let full_v2 = parse_v2_chunks(v2_bytes, v2_bytes.len());
        // Verify repeated <ETag> + <ETag/> left zeroed MD5 and absent ETag!
        for i in 0..full_v2.objects.len() {
            if !full_v2.objects.has_etag_md5_at(i) {
                assert_eq!(full_v2.objects.etag_md5_at(i), &[0u8; 16]);
            }
        }
        // Random chunking + 1-byte chunking (on first 4 seeds) must be 100% identical.
        let mut p_rand = ListV2StreamParser::new(false, Some(16));
        feed_random_chunks(v2_bytes, &mut rng, |ch| p_rand.feed(ch)).unwrap();
        let streamed_v2 = p_rand.finish().unwrap();
        assert_pages_equal(&full_v2.objects, &streamed_v2.objects, "v2 random");
        assert_eq!(full_v2.common_prefixes, streamed_v2.common_prefixes);
        assert_eq!(
            full_v2.next_continuation_token,
            streamed_v2.next_continuation_token
        );
        if seed < 4 {
            let b1 = parse_v2_chunks(v2_bytes, 1);
            assert_pages_equal(&full_v2.objects, &b1.objects, "v2 1-byte");
        }

        // 2) Randomized ListVersionsResult (including repeated <ETag> + <ETag/> & <IsLatest/>)
        let mut ver_xml = String::from(
            "<?xml version=\"1.0\"?><ListVersionsResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>",
        );
        for i in 0..n_items {
            ver_xml.push_str("<Version>");
            ver_xml.push_str(&format!(
                "<Key><![CDATA[v/{seed}/]]>{long_dec_a}%E4%B8%AD-{i}</Key>"
            ));
            ver_xml.push_str(&format!("<VersionId>vid-{seed}-{i}</VersionId>"));
            if i % 2 == 0 {
                ver_xml.push_str("<IsLatest>true</IsLatest><IsLatest/>");
                ver_xml.push_str("<ETag>\"d41d8cd98f00b204e9800998ecf8427e\"</ETag><ETag/>");
            } else {
                ver_xml.push_str("<IsLatest>true</IsLatest>");
                ver_xml.push_str("<ETag>\"0123456789abcdef0123456789abcdef\"</ETag>");
            }
            ver_xml.push_str("<LastModified>2026-05-17T01:02:03.000Z</LastModified>");
            ver_xml.push_str("<Size>123</Size></Version>");
        }
        ver_xml.push_str("</ListVersionsResult>");
        let ver_bytes = ver_xml.as_bytes();
        let full_ver = parse_versions_chunks(ver_bytes, ver_bytes.len());
        for i in 0..full_ver.versions.len() {
            if i % 2 == 0 {
                assert!(!full_ver.versions.has_etag_md5_at(i));
                assert_eq!(full_ver.versions.etag_md5_at(i), &[0u8; 16]);
                assert!(!full_ver.versions.is_latest_at(i));
            } else {
                assert!(full_ver.versions.has_etag_md5_at(i));
                assert!(full_ver.versions.is_latest_at(i));
            }
        }
        let mut pv_rand = ListVersionsStreamParser::new(Some(16));
        feed_random_chunks(ver_bytes, &mut rng, |ch| pv_rand.feed(ch)).unwrap();
        let streamed_ver = pv_rand.finish().unwrap();
        assert_pages_equal(&full_ver.versions, &streamed_ver.versions, "ver random");
        if seed < 4 {
            let b1 = parse_versions_chunks(ver_bytes, 1);
            assert_pages_equal(&full_ver.versions, &b1.versions, "ver 1-byte");
        }

        // 3) CompleteMultipartUploadResult with leading & post-prolog keepalive whitespace
        let is_err = seed % 3 == 0;
        let ws = " \n\t ".repeat(64);
        let cmp_xml = if is_err {
            format!(
                "{ws}<?xml version=\"1.0\"?>{ws}<Error><Code>InternalError</Code><Message><![CDATA[msg-]]>{long_dec_a}</Message></Error>{ws}"
            )
        } else {
            format!(
                "{ws}<?xml version=\"1.0\"?>{ws}<CompleteMultipartUploadResult><ETag>\"abc\"</ETag></CompleteMultipartUploadResult>{ws}"
            )
        };
        let full_cmp = parse_complete_multipart_xml(cmp_xml.as_bytes()).unwrap();
        let mut pc = CompleteMultipartStreamParser::new();
        feed_random_chunks(cmp_xml.as_bytes(), &mut rng, |ch| pc.feed(ch)).unwrap();
        assert_eq!(pc.finish().unwrap(), full_cmp);
    }

    // 4) Bounded-memory & O(N) linear work on adversarial unclosed/oversized streams:
    //    (a) 1 MiB unclosed comment/CDATA/PI fed in 4 KiB chunks stays O(1) carry & errors at EOF.
    let chunk_4k = vec![b'a'; 4096];
    for (open, label) in [
        (b"<ListBucketResult><!-- ".as_slice(), "comment"),
        (b"<ListBucketResult><?pi ".as_slice(), "pi"),
        (
            b"<ListBucketResult><Ignored><![CDATA[".as_slice(),
            "uncollected_cdata",
        ),
    ] {
        let mut p = ListV2StreamParser::new(false, Some(4));
        p.feed(open).unwrap();
        for _ in 0..256 {
            p.feed(&chunk_4k).unwrap();
            assert!(
                p.xml.carry.len() <= 8,
                "{label}: carry must stay O(1), got {}",
                p.xml.carry.len()
            );
        }
        assert!(p.finish().is_err(), "{label}: unclosed construct must fail");
    }
    //    (b) Unclosed <StartTag ... and </EndTag ... exceeding MAX_XML_CARRY_BYTES fail cleanly.
    {
        let mut p = ListV2StreamParser::new(false, Some(4));
        p.feed(b"<ListBucketResult attr=\"").unwrap();
        let mut failed = false;
        for _ in 0..100 {
            if p.feed(&chunk_4k).is_err() {
                failed = true;
                break;
            }
        }
        assert!(failed, "oversized unclosed start tag must fail bounded");
    }
    {
        let mut p = ListV2StreamParser::new(false, Some(4));
        p.feed(b"<ListBucketResult></ListBucketResult").unwrap();
        let spaces = vec![b' '; 4096];
        let mut failed = false;
        for _ in 0..100 {
            if p.feed(&spaces).is_err() {
                failed = true;
                break;
            }
        }
        assert!(failed, "oversized unclosed closing tag must fail bounded");
    }
    //    (c) Oversized collected leaf text (including unterminated `&...`) fails cleanly.
    {
        let mut p = ListV2StreamParser::new(false, Some(4));
        p.feed(b"<ListBucketResult><Contents><Key>&").unwrap();
        let mut failed = false;
        for _ in 0..100 {
            if p.feed(&chunk_4k).is_err() {
                failed = true;
                break;
            }
        }
        assert!(failed, "oversized leaf text must fail bounded");
    }
    //    (d) Deep nesting > MAX_XML_DEPTH fails cleanly.
    {
        let mut p = ListV2StreamParser::new(false, Some(4));
        let mut deep = String::new();
        for i in 0..=MAX_XML_DEPTH {
            deep.push_str(&format!("<n{i}>"));
        }
        assert!(p.feed(deep.as_bytes()).is_err());
    }
    //    (e) CompleteMultipartStreamParser exact chunk-split-invariant accounting:
    //        - >256 KiB depth-0 keepalive whitespace MUST pass even when preceded by
    //          split BOM, split 1-byte space, split `<?xml ...?>`, split `<!-- ... -->`,
    //          split `<` carry, or trailing after `</CompleteMultipartUploadResult>`.
    //        - Single-chunk leading-space bypass, repeated depth-0 comments/PIs, and
    //          exact `MAX_COMPLETE_MULTIPART_XML_BYTES` vs `+1` MUST be chunk-split invariant.
    {
        let ws_300k = vec![b' '; 300 * 1024];
        let cases: Vec<(&str, Vec<&[u8]>)> = vec![
            (
                "split BOM + 300k ws",
                vec![
                    &b"\xEF"[..],
                    &b"\xBB\xBF"[..],
                    &ws_300k,
                    b"<CompleteMultipartUploadResult/>",
                ],
            ),
            (
                "1B leading space + 300k ws",
                vec![
                    &b" "[..],
                    &b" "[..],
                    &ws_300k,
                    b"<CompleteMultipartUploadResult/>",
                ],
            ),
            (
                "split <?xml?> + 300k ws",
                vec![
                    b"<?xml version=\"1.0\"",
                    b" encoding=\"UTF-8\"?>",
                    &ws_300k,
                    b"<CompleteMultipartUploadResult/>",
                ],
            ),
            (
                "split comment + 300k ws",
                vec![
                    b"<!-- keepalive",
                    b" ok -->",
                    &ws_300k,
                    b"<CompleteMultipartUploadResult/>",
                ],
            ),
            (
                "split '<' carry + 300k ws",
                vec![
                    b"   <",
                    b"?xml version=\"1.0\"?>",
                    &ws_300k,
                    b"<CompleteMultipartUploadResult/>",
                ],
            ),
            (
                "post-root trailing 300k ws attached to close tag",
                vec![
                    b"<CompleteMultipartUploadResult>",
                    b"</CompleteMultipartUploadResult>",
                    &ws_300k,
                ],
            ),
        ];
        for (label, chunks) in cases {
            let mut p = CompleteMultipartStreamParser::new();
            for ch in chunks {
                p.feed(ch)
                    .unwrap_or_else(|e| panic!("case '{label}' failed: {e}"));
            }
            assert_eq!(p.finish().unwrap(), CompleteMultipartOutcome::Ok, "{label}");
        }

        // Randomized chunk-split invariance on BOM + XML decl + comment + >256 KiB depth-0 ws
        // both before and after the root element.
        let mut full_keepalive = Vec::with_capacity(610 * 1024);
        full_keepalive.extend_from_slice(b"\xEF\xBB\xBF   <?xml version=\"1.0\"?>  <!-- c --> ");
        full_keepalive.extend_from_slice(&ws_300k);
        full_keepalive.extend_from_slice(b"<CompleteMultipartUploadResult/>");
        full_keepalive.extend_from_slice(&ws_300k);
        let mut rng = 0xC0DE_5335_0001u64;
        let mut p_rand = CompleteMultipartStreamParser::new();
        feed_random_chunks(&full_keepalive, &mut rng, |ch| p_rand.feed(ch)).unwrap();
        assert_eq!(p_rand.finish().unwrap(), CompleteMultipartOutcome::Ok);
    }
    {
        let mut rng = 0xC0DE_5335_0002u64;
        // Single-chunk bypass attempts (with and without leading space) MUST fail.
        for prefix in [&b" "[..], &b""[..]] {
            let mut payload = Vec::with_capacity(300 * 1024);
            payload.extend_from_slice(prefix);
            payload.extend_from_slice(b"<CompleteMultipartUploadResult>");
            payload.resize(payload.len() + 300 * 1024, b' ');
            payload.extend_from_slice(b"</CompleteMultipartUploadResult>");
            let mut p = CompleteMultipartStreamParser::new();
            assert!(
                p.feed(&payload).is_err(),
                "single-chunk in-element >256 KiB payload must be rejected"
            );
        }

        // Repeated depth-0 whitespace comments & PIs MUST NOT bypass 256 KiB budget.
        for (open, close) in [(&b"<!--"[..], &b"-->"[..]), (&b"<?pi "[..], &b"?>"[..])] {
            let mut chunk = Vec::with_capacity(64 * 1024 + 16);
            chunk.extend_from_slice(open);
            chunk.resize(chunk.len() + 64 * 1024, b' ');
            chunk.extend_from_slice(close);
            let mut p = CompleteMultipartStreamParser::new();
            let mut failed = false;
            for _ in 0..6 {
                if p.feed(&chunk).is_err() {
                    failed = true;
                    break;
                }
            }
            assert!(failed, "repeated depth-0 comments/PIs must be bounded");
        }

        // Exact boundary: MAX_COMPLETE_MULTIPART_XML_BYTES passes under both 1-chunk and
        // random-chunk feeds; MAX_COMPLETE_MULTIPART_XML_BYTES + 1 fails under BOTH.
        let make_exact = |total_non_idle: usize| -> Vec<u8> {
            let open = b"<CompleteMultipartUploadResult>";
            let close = b"</CompleteMultipartUploadResult>";
            let inner_len = total_non_idle - open.len() - close.len();
            let mut out = Vec::with_capacity(total_non_idle + 600 * 1024);
            out.extend_from_slice(b"\xEF\xBB\xBF");
            out.resize(out.len() + 260 * 1024, b' ');
            out.extend_from_slice(open);
            out.resize(out.len() + inner_len, b' ');
            out.extend_from_slice(close);
            out.resize(out.len() + 260 * 1024, b'\n');
            out
        };
        let ok_doc = make_exact(MAX_COMPLETE_MULTIPART_XML_BYTES);
        let mut p1 = CompleteMultipartStreamParser::new();
        p1.feed(&ok_doc).unwrap();
        assert_eq!(p1.finish().unwrap(), CompleteMultipartOutcome::Ok);
        let mut p2 = CompleteMultipartStreamParser::new();
        feed_random_chunks(&ok_doc, &mut rng, |ch| p2.feed(ch)).unwrap();
        assert_eq!(p2.finish().unwrap(), CompleteMultipartOutcome::Ok);

        let over_doc = make_exact(MAX_COMPLETE_MULTIPART_XML_BYTES + 1);
        let mut p3 = CompleteMultipartStreamParser::new();
        assert!(p3.feed(&over_doc).is_err());
        let mut p4 = CompleteMultipartStreamParser::new();
        assert!(feed_random_chunks(&over_doc, &mut rng, |ch| p4.feed(ch)).is_err());
    }
}

#[test]
fn list_v2_sets_page_hint_sorted_only_on_strictly_ascending_pages() {
    let sorted_xml = br#"<ListBucketResult>
        <IsTruncated>false</IsTruncated>
        <Contents><Key>a/001</Key><Size>1</Size><ETag>"d41d8cd98f00b204e9800998ecf8427e"</ETag></Contents>
        <Contents><Key>a/002</Key><Size>2</Size><ETag>"d41d8cd98f00b204e9800998ecf8427e"</ETag></Contents>
        <Contents><Key>a/003</Key><Size>3</Size><ETag>"d41d8cd98f00b204e9800998ecf8427e"</ETag></Contents>
    </ListBucketResult>"#;
    for summary in [false, true] {
        let mut p = ListV2StreamParser::new(summary, Some(16));
        p.feed(sorted_xml).unwrap();
        let page = p.finish().unwrap();
        assert_ne!(
            page.objects.page_hints & crate::core::PAGE_HINT_SORTED,
            0,
            "strictly ascending ListV2 page (summary={summary}) must set PAGE_HINT_SORTED"
        );
    }

    // Duplicate or out-of-order keys must NOT set PAGE_HINT_SORTED.
    for bad_xml in [
        br#"<ListBucketResult><IsTruncated>false</IsTruncated>
            <Contents><Key>a/002</Key><Size>1</Size></Contents>
            <Contents><Key>a/002</Key><Size>2</Size></Contents>
        </ListBucketResult>"#
            .as_slice(),
        br#"<ListBucketResult><IsTruncated>false</IsTruncated>
            <Contents><Key>a/003</Key><Size>1</Size></Contents>
            <Contents><Key>a/001</Key><Size>2</Size></Contents>
        </ListBucketResult>"#
            .as_slice(),
    ] {
        let mut p = ListV2StreamParser::new(false, Some(8));
        p.feed(bad_xml).unwrap();
        let page = p.finish().unwrap();
        assert_eq!(
            page.objects.page_hints & crate::core::PAGE_HINT_SORTED,
            0,
            "duplicate or out-of-order page must not set PAGE_HINT_SORTED"
        );
    }

    // Late <EncodingType>url</EncodingType> retroactively decodes earlier rows
    // ("a!b" < "a%20b" becomes "a!b" > "a b"): MUST suppress PAGE_HINT_SORTED!
    let late_url_xml = br#"<ListBucketResult>
        <IsTruncated>false</IsTruncated>
        <Contents><Key>a!b</Key><Size>1</Size></Contents>
        <Contents><Key>a%20b</Key><Size>2</Size></Contents>
        <EncodingType>url</EncodingType>
    </ListBucketResult>"#;
    let mut p = ListV2StreamParser::new(false, Some(8));
    p.feed(late_url_xml).unwrap();
    let page = p.finish().unwrap();
    assert_eq!(page.objects.key(0), "a!b");
    assert_eq!(page.objects.key(1), "a b");
    assert_eq!(
        page.objects.page_hints & crate::core::PAGE_HINT_SORTED,
        0,
        "retroactive URL-decoding must suppress PAGE_HINT_SORTED"
    );
}
