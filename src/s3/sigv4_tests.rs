use super::*;
use crate::s3::credentials::Credentials;
use crate::s3::endpoint::BucketEndpoint;
use std::time::Duration;

/// Independent textbook AWS Signature Version 4 implementation built straight
/// from the AWS SigV4 specification (string-formatted canonical request + 4-step
/// HMAC key derivation) to cross-check our cached zero-copy [`SigV4Signer`].
fn textbook_sigv4(
    service: &str,
    req: SignRequest<'_>,
    creds: &CachedCredentials,
    payload: &[u8],
    now: SystemTime,
) -> (String, String, String) {
    let (date_b, amz_b) = crate::time_util::format_amz_timestamps(now);
    let date = std::str::from_utf8(&date_b).unwrap().to_string();
    let amz_date = std::str::from_utf8(&amz_b).unwrap().to_string();
    let payload_sha = crate::utils::encode_lower_hex(sha256_digest(&SHA256, payload).as_ref());

    let mut hdrs: Vec<(String, String)> = vec![
        ("host".to_string(), req.host_header.trim().to_string()),
        ("x-amz-date".to_string(), amz_date.clone()),
    ];
    if service == "s3" {
        hdrs.push(("x-amz-content-sha256".to_string(), payload_sha.clone()));
    }
    if let Some(tok) = creds.session_token.as_deref() {
        hdrs.push(("x-amz-security-token".to_string(), tok.trim().to_string()));
    }
    for eh in req.extra_headers {
        hdrs.push((eh.name.to_ascii_lowercase(), eh.value.trim().to_string()));
    }
    hdrs.sort_by(|a, b| a.0.cmp(&b.0));

    let canonical_headers: String = hdrs.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_headers = hdrs
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        req.method,
        req.canonical_uri,
        req.canonical_query,
        canonical_headers,
        signed_headers,
        payload_sha
    );
    let canonical_hash = crate::utils::encode_lower_hex(
        sha256_digest(&SHA256, canonical_request.as_bytes()).as_ref(),
    );

    let scope = format!("{date}/{}/{service}/aws4_request", req.region);
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{canonical_hash}");

    let k_secret = format!("AWS4{}", creds.secret_access_key);
    let k_date = hmac_sha256(k_secret.as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(&k_date, req.region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let sig = crate::utils::encode_lower_hex(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={sig}",
        creds.access_key_id
    );
    (auth, amz_date, payload_sha)
}

#[test]
fn matches_official_aws_s3_sigv4_documentation_vector() {
    // Official AWS S3 SigV4 GET Object example:
    // https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
    let signer = SigV4Signer::new();
    let creds = CachedCredentials::from_credentials(Credentials::new(
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        None,
        None,
    ));
    let now = crate::time_util::parse_rfc3339_system_time("2013-05-24T00:00:00Z").unwrap();
    let signed = signer.sign(
        SignRequest {
            method: "GET",
            canonical_uri: "/test.txt",
            canonical_query: "",
            host_header: "examplebucket.s3.amazonaws.com",
            region: "us-east-1",
            payload_sha256: EMPTY_PAYLOAD_SHA256,
            extra_headers: &[ExtraHeader {
                name: "range",
                value: "bytes=0-9",
            }],
        },
        &creds,
        now,
    );
    assert_eq!(signed.amz_date_header.to_str().unwrap(), "20130524T000000Z");
    assert_eq!(
        signed.authorization,
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
    );
}

#[test]
fn differential_parity_across_operations_endpoints_and_day_rollover() {
    let signer = SigV4Signer::new();
    let base_time = SystemTime::UNIX_EPOCH + Duration::from_secs(1_767_225_600); // 2026-01-01T00:00:00Z

    let creds_cases = vec![
        CachedCredentials::from_credentials(Credentials::new(
            "AKIAEXAMPLE000000001",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            None,
            None,
        )),
        CachedCredentials::from_credentials(Credentials::new(
            "ASIAEXAMPLE000000002",
            "secret+with/special=chars&more",
            Some("FwoGZXIvYXdzEBYaDExampleSessionToken+/==".to_string()),
            None,
        )),
    ];

    let endpoint_cases = vec![
        BucketEndpoint::resolve("my-bucket", "us-east-1", None, false).unwrap(),
        BucketEndpoint::resolve("my-bucket", "eu-central-1", None, true).unwrap(),
        BucketEndpoint::resolve(
            "mock-bucket",
            "ap-northeast-1",
            Some("http://127.0.0.1:9000"),
            true,
        )
        .unwrap(),
        BucketEndpoint::resolve(
            "data-prod",
            "cn-north-1",
            Some("https://s3.custom.local:8443/gw"),
            true,
        )
        .unwrap(),
    ];

    let op_cases: Vec<(&str, Option<&str>, Vec<(&str, &str)>, &[u8], Vec<ExtraHeader<'_>>)> = vec![
        (
            "GET",
            None,
            vec![
                ("list-type", "2"),
                ("encoding-type", "url"),
                ("prefix", "logs/2026/a b+c&d=e/日/"),
                ("start-after", "logs/2026/key~1_2-3.4!*'()/"),
                ("continuation-token", "1abc+def/ghi=="),
                ("max-keys", "1000"),
            ],
            b"",
            vec![],
        ),
        (
            "GET",
            None,
            vec![
                ("versions", ""),
                ("encoding-type", "url"),
                ("prefix", "v/"),
                ("key-marker", "v/a b"),
                ("version-id-marker", "null"),
                ("delimiter", "/"),
            ],
            b"",
            vec![],
        ),
        ("HEAD", None, vec![], b"", vec![]),
        (
            "HEAD",
            Some("dir/sub dir/file+name#1?x=y&z=2.parquet"),
            vec![],
            b"",
            vec![ExtraHeader {
                name: "x-amz-checksum-mode",
                value: "ENABLED",
            }],
        ),
        (
            "PUT",
            Some("out/part-00000.parquet"),
            vec![],
            b"PAR1\x00\x01\x02hello world binary payload",
            vec![ExtraHeader {
                name: "content-type",
                value: "application/vnd.apache.parquet",
            }],
        ),
        (
            "POST",
            Some("out/part-00001.parquet"),
            vec![("uploads", "")],
            b"",
            vec![ExtraHeader {
                name: "content-type",
                value: "application/vnd.apache.parquet",
            }],
        ),
        (
            "PUT",
            Some("out/part-00001.parquet"),
            vec![("partNumber", "3"), ("uploadId", "upload-id/with+chars==")],
            b"part-bytes-0123456789abcdef",
            vec![],
        ),
        (
            "POST",
            Some("out/part-00001.parquet"),
            vec![("uploadId", "upload-id/with+chars==")],
            b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"abc\"</ETag></Part></CompleteMultipartUpload>",
            vec![ExtraHeader {
                name: "content-type",
                value: "application/xml",
            }],
        ),
        (
            "DELETE",
            Some("out/part-00001.parquet"),
            vec![("uploadId", "upload-1")],
            b"",
            vec![],
        ),
    ];

    let times = [
        base_time,
        base_time + Duration::from_secs(3600),
        base_time + Duration::from_secs(86_400 + 42),
    ];

    let mut total_checked = 0usize;
    for &now in &times {
        for creds in &creds_cases {
            for ep in &endpoint_cases {
                for (method, key, params, payload, extra) in &op_cases {
                    let canonical_uri = match key {
                        Some(k) => ep.object_path(k),
                        None => ep.bucket_path().to_string(),
                    };
                    let mut canonical_query = String::new();
                    append_canonical_query_into(params, &mut canonical_query);
                    let sha = SigV4Signer::payload_sha256(payload);
                    let req = SignRequest {
                        method,
                        canonical_uri: &canonical_uri,
                        canonical_query: &canonical_query,
                        host_header: &ep.host_header,
                        region: &ep.region,
                        payload_sha256: &sha,
                        extra_headers: extra,
                    };
                    let ours = signer.sign(req, creds, now);
                    let (ref_auth, ref_date, ref_sha) =
                        textbook_sigv4("s3", req, creds, payload, now);
                    assert_eq!(ours.amz_date_header.to_str().unwrap(), ref_date);
                    assert_eq!(sha, ref_sha);
                    assert_eq!(ours.authorization, ref_auth);
                    total_checked += 1;
                }
            }
        }
    }
    assert!(total_checked >= 200);
}

#[test]
fn sign_for_service_matches_textbook_sts_sigv4() {
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_767_225_600);
    let creds = CachedCredentials::from_credentials(Credentials::new(
        "AKIASTS0000000000001",
        "sts-secret/key+test=",
        Some("session-tok-123".to_string()),
        None,
    ));
    let body = b"Action=AssumeRole&Version=2011-06-15&RoleArn=arn%3Aaws%3Aiam%3A%3A111122223333%3Arole%2FTest&RoleSessionName=s3tl";
    let sha = SigV4Signer::payload_sha256(body);
    let extra = [ExtraHeader {
        name: "content-type",
        value: "application/x-www-form-urlencoded",
    }];
    let req = SignRequest {
        method: "POST",
        canonical_uri: "/",
        canonical_query: "",
        host_header: "sts.us-west-2.amazonaws.com",
        region: "us-west-2",
        payload_sha256: &sha,
        extra_headers: &extra,
    };
    let ours = sign_for_service(
        "sts",
        req,
        SignCredentials {
            access_key_id: &creds.access_key_id,
            secret_access_key: &creds.secret_access_key,
            session_token: creds.session_token.as_deref(),
        },
        now,
    );
    let (ref_auth, ref_date, _) = textbook_sigv4("sts", req, &creds, body, now);
    assert_eq!(ours.amz_date_header.to_str().unwrap(), ref_date);
    assert_eq!(ours.authorization, ref_auth);
}
