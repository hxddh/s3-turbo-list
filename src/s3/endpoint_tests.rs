use super::*;

#[test]
fn resolves_aws_virtual_and_path_style() {
    let vh = BucketEndpoint::resolve("my-bucket", "us-west-2", None, false).unwrap();
    assert_eq!(vh.host, "my-bucket.s3.us-west-2.amazonaws.com");
    assert_eq!(vh.host_header, "my-bucket.s3.us-west-2.amazonaws.com");
    assert_eq!(vh.base_path, "");
    assert_eq!(vh.bucket_path(), "/");
    assert_eq!(vh.object_path("a/b c.txt"), "/a/b%20c.txt");

    let ps = BucketEndpoint::resolve("my-bucket", "us-west-2", None, true).unwrap();
    assert_eq!(ps.host, "s3.us-west-2.amazonaws.com");
    assert_eq!(ps.base_path, "/my-bucket");
    assert_eq!(ps.bucket_path(), "/my-bucket");
    assert_eq!(ps.object_path("a/b"), "/my-bucket/a/b");

    let cn = BucketEndpoint::resolve("my-bucket", "cn-north-1", None, false).unwrap();
    assert_eq!(cn.host, "my-bucket.s3.cn-north-1.amazonaws.com.cn");

    // Dotted bucket falls back to path style on AWS HTTPS.
    let dot = BucketEndpoint::resolve("a.b.c", "us-east-1", None, false).unwrap();
    assert!(dot.path_style);
    assert_eq!(dot.host, "s3.us-east-1.amazonaws.com");
    assert_eq!(dot.base_path, "/a.b.c");
}

#[test]
fn resolves_custom_endpoint_with_port_and_base_path() {
    let ep = BucketEndpoint::resolve(
        "mock-bucket",
        "us-east-1",
        Some("http://127.0.0.1:9000"),
        false,
    )
    .unwrap();
    assert!(ep.path_style); // IP literal forces path style
    assert_eq!(ep.host, "127.0.0.1");
    assert_eq!(ep.port, 9000);
    assert_eq!(ep.host_header, "127.0.0.1:9000");
    assert_eq!(ep.base_path, "/mock-bucket");

    let vh =
        BucketEndpoint::resolve("data", "bj", Some("https://s3.bj.bcebos.com:443"), false).unwrap();
    assert!(!vh.path_style);
    assert_eq!(vh.host, "data.s3.bj.bcebos.com");
    assert_eq!(vh.host_header, "data.s3.bj.bcebos.com"); // default port omitted

    let prefixed = BucketEndpoint::resolve(
        "b",
        "us-east-1",
        Some("https://proxy.example.com:8443/s3gw/"),
        true,
    )
    .unwrap();
    assert_eq!(prefixed.host_header, "proxy.example.com:8443");
    assert_eq!(prefixed.base_path, "/s3gw/b");
    assert_eq!(prefixed.object_path("k/1"), "/s3gw/b/k/1");

    // Legacy bucket names with leading or trailing '-' are invalid DNS
    // labels (rejected by rustls SNI) and must fall back to path style.
    for bad_bucket in ["-bad", "bad-", "-"] {
        let ep = BucketEndpoint::resolve(
            bad_bucket,
            "us-east-1",
            Some("https://s3.example.com"),
            false,
        )
        .unwrap();
        assert!(
            ep.path_style,
            "bucket '{bad_bucket}' must fall back to path style"
        );
        assert_eq!(ep.host, "s3.example.com");
        assert_eq!(ep.base_path, format!("/{bad_bucket}"));
    }
}

#[test]
fn custom_endpoint_base_path_normalizes_sigv4_special_chars() {
    let ep = BucketEndpoint::resolve(
        "my-bucket",
        "us-east-1",
        Some("https://gw.example.com:8443/v1:prod/tenant@org/a+b/%2a/"),
        true,
    )
    .unwrap();
    assert_eq!(ep.base_path, "/v1%3Aprod/tenant%40org/a%2Bb/%2A/my-bucket");
    assert_eq!(
        ep.object_path("dir/file+1.txt"),
        "/v1%3Aprod/tenant%40org/a%2Bb/%2A/my-bucket/dir/file%2B1.txt"
    );
    // Unreserved characters and slashes remain untouched.
    assert_eq!(normalize_sigv4_base_path("/a-b_c.d~e/1"), "/a-b_c.d~e/1");
}

#[test]
fn resolves_s3_express_directory_bucket_endpoints() {
    assert_eq!(
        parse_s3_express_az_id("my-bucket--use1-az4--x-s3"),
        Some("use1-az4")
    );
    assert_eq!(
        parse_s3_express_az_id("prod-data--apne1-az1--x-s3"),
        Some("apne1-az1")
    );
    assert_eq!(parse_s3_express_az_id("regular-bucket"), None);
    assert_eq!(parse_s3_express_az_id("--use1-az4--x-s3"), None);
    assert_eq!(parse_s3_express_az_id("my-bucket--invalid--x-s3"), None);

    let us =
        BucketEndpoint::resolve("my-bucket--use1-az4--x-s3", "us-east-1", None, false).unwrap();
    assert!(us.is_s3_express);
    assert!(!us.path_style);
    assert_eq!(
        us.host,
        "my-bucket--use1-az4--x-s3.s3express-use1-az4.us-east-1.amazonaws.com"
    );
    assert_eq!(
        us.request_url,
        "https://my-bucket--use1-az4--x-s3.s3express-use1-az4.us-east-1.amazonaws.com/"
    );

    let cn = BucketEndpoint::resolve("data--cnn1-az1--x-s3", "cn-north-1", None, true).unwrap();
    assert!(cn.is_s3_express);
    assert!(!cn.path_style, "AWS S3 Express is always virtual-hosted");
    assert_eq!(
        cn.host,
        "data--cnn1-az1--x-s3.s3express-cnn1-az1.cn-north-1.amazonaws.com.cn"
    );

    // Custom --endpoint-url is still respected while keeping is_s3_express = true.
    let custom = BucketEndpoint::resolve(
        "my-bucket--use1-az4--x-s3",
        "us-east-1",
        Some("http://127.0.0.1:9000"),
        false,
    )
    .unwrap();
    assert!(custom.is_s3_express);
    assert!(custom.path_style);
    assert_eq!(custom.host, "127.0.0.1");
    assert_eq!(custom.base_path, "/my-bucket--use1-az4--x-s3");
}

#[test]
fn resolves_aws_dualstack_and_fips_combinations_with_partition_guards() {
    let ds = BucketEndpoint::resolve_aws_with_flags("my-bucket", "us-west-2", false, false, true)
        .unwrap();
    assert_eq!(ds.host, "my-bucket.s3.dualstack.us-west-2.amazonaws.com");

    let fips_ds =
        BucketEndpoint::resolve_aws_with_flags("my-bucket", "us-gov-west-1", false, true, true)
            .unwrap();
    assert_eq!(
        fips_ds.host,
        "my-bucket.s3-fips.dualstack.us-gov-west-1.amazonaws.com"
    );

    let cn_ds =
        BucketEndpoint::resolve_aws_with_flags("my-bucket", "cn-north-1", true, false, true)
            .unwrap();
    assert_eq!(cn_ds.host, "s3.dualstack.cn-north-1.amazonaws.com.cn");

    // China partition has no S3 FIPS endpoints.
    let cn_fips =
        BucketEndpoint::resolve_aws_with_flags("my-bucket", "cn-north-1", false, true, false);
    assert!(cn_fips.is_err());

    // ISO partitions do not support dualstack.
    let iso_ds =
        BucketEndpoint::resolve_aws_with_flags("my-bucket", "us-iso-east-1", false, false, true);
    assert!(iso_ds.is_err());

    // S3 Express does not support dualstack.
    let express_ds = BucketEndpoint::resolve_aws_with_flags(
        "my-bucket--use1-az4--x-s3",
        "us-east-1",
        false,
        false,
        true,
    );
    assert!(express_ds.is_err());
}

#[test]
fn eusc_sovereign_region_uses_amazonaws_eu_for_s3_and_express() {
    assert_eq!(super::aws_dns_suffix("eusc-de-east-1"), "amazonaws.eu");
    let std_vh = BucketEndpoint::resolve_aws("my-eu-bucket", "eusc-de-east-1", false).unwrap();
    assert_eq!(std_vh.host, "my-eu-bucket.s3.eusc-de-east-1.amazonaws.eu");
    let std_ds =
        BucketEndpoint::resolve_aws_with_flags("my-eu-bucket", "eusc-de-east-1", true, false, true)
            .unwrap();
    assert_eq!(std_ds.host, "s3.dualstack.eusc-de-east-1.amazonaws.eu");

    let express =
        BucketEndpoint::resolve_aws("my-eu-dir--eusc1-az1--x-s3", "eusc-de-east-1", false).unwrap();
    assert_eq!(
        express.host,
        "my-eu-dir--eusc1-az1--x-s3.s3express-eusc1-az1.eusc-de-east-1.amazonaws.eu"
    );
}
