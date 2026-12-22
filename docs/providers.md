# S3-Compatible Endpoints

`s3tl` works with any standards-compatible S3 endpoint (ListObjectsV2;
ListObjectVersions for `--versions`; multipart uploads for `-o s3://`;
HeadObject checksums for `--compare checksum`). There are no provider presets.

## Resolution Rules

| Setting | Explicit | Default |
|---|---|---|
| Endpoint | `--endpoint-url` (`--target-endpoint-url` for diff right side) | `AWS_ENDPOINT_URL_S3` → `AWS_ENDPOINT_URL` → profile `endpoint_url` / `[services]` `s3.endpoint_url` (skipped when `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS` / profile `ignore_configured_endpoint_urls` is `true`) → AWS S3 (honoring `AWS_USE_FIPS_ENDPOINT` / `use_fips_endpoint`, `AWS_USE_DUALSTACK_ENDPOINT` / `use_dualstack_endpoint`, `eusc-*` `.amazonaws.eu` sovereign EU suffix, or S3 Express `s3express-{az_id}` for `--<az_id>--x-s3` buckets) |
| Region | `--region` | AWS S3: auto-detected via `x-amz-bucket-region`; custom endpoint: `AWS_REGION` / profile → `us-east-1` |
| Addressing | `--path-style` or profile `s3 = addressing_style = path` | Path-style for IP or dotted buckets; virtual-hosted otherwise, with automatic one-shot path-style fallback on custom domains whose virtual subdomain fails DNS, TLS hostname verification, or returns a non-S3 reverse-proxy/Ingress HTTP `400`/`404`/`421`/`502`/`503` (recognizing AWS/R2/B2/MinIO/Ceph/OSS/BOS headers so real S3 errors are never masked) |
| Root CA | `AWS_CA_BUNDLE` → profile `ca_bundle` | System root certificate store (fails fast if an explicitly configured CA bundle is unreadable or invalid) |
| Auth | `--no-sign-request` (unsigned public buckets) | Native AWS chain (env static keys → `AWS_PROFILE` / shared profile → env web identity → container credentials → IMDS; fails fast if an explicitly set `AWS_PROFILE` is missing or uses unsupported interactive `mfa_serial`/`login_session`; FIPS-aware and `eusc-*`-aware STS/SSO endpoints and automatic `CreateSession` on S3 Express directory buckets) |

Proxies honor `HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY`, and `NO_PROXY`
(including `*`, IPv4/IPv6 CIDR blocks with optional `:port`, IPv6 literals,
automatic link-local IMDS/ECS/EKS bypass, and loopback bypass for local
container credential endpoints).

## Examples

```bash
# AWS S3 (region auto-detected)
s3tl list s3://my-bucket/ -o out/

# AWS S3 Express One Zone directory bucket (auto endpoint + CreateSession)
s3tl list s3://my-data--use1-az4--x-s3/ --region us-east-1 -o out/

# Public / anonymous bucket (no credentials required)
s3tl list s3://public-dataset/ --no-sign-request -o out/

# Self-hosted MinIO with private enterprise CA (auto path-style fallback if no wildcard DNS/TLS)
AWS_CA_BUNDLE=/etc/ssl/corp-ca.pem \
  s3tl list s3://my-bucket/ -o out/ --endpoint-url https://minio.internal:9000

# Cloudflare R2
s3tl list s3://my-bucket/ -o out/ \
  --endpoint-url https://<account-id>.r2.cloudflarestorage.com --region auto

# Backblaze B2
s3tl list s3://my-bucket/ -o out/ \
  --endpoint-url https://s3.us-west-004.backblazeb2.com --region us-west-004 --path-style

# Alibaba Cloud OSS
s3tl list s3://my-bucket/ -o out/ \
  --endpoint-url https://oss-cn-beijing.aliyuncs.com --region oss-cn-beijing

# Baidu BOS
s3tl list s3://my-bucket/ -o out/ \
  --endpoint-url https://s3.bj.bcebos.com --region bj

# Cross-provider diff (AWS left, MinIO right)
s3tl diff s3://src/data/ s3://dst/data/ -o d/ --target-endpoint-url http://10.0.0.5:9000
```

## Checking an Endpoint

```bash
s3tl check --dry-run                         # strictly offline config & proxy check
s3tl check                                   # resolve AWS credentials & config (no S3 probes)
s3tl check s3://my-bucket/ --endpoint-url https://endpoint
s3tl check s3://public-bucket/ --no-sign-request
```

`s3tl check` probes `HeadBucket`, `ListObjectsV2`, delimiter listing, two-page
pagination, `start-after`, and `ListObjectVersions` in 2 RTTs. Standard S3
endpoints that return keys out of order fail listings with
`endpoint.inconsistent_listing`. S3 Express One Zone directory buckets
(`--<az_id>--x-s3`) default to concurrent `prefix + delimiter="/"` directory-tree
traversal with adaptive density gating (automatically falling back to flat
continuation-token streaming on sparse single-file directory forests while
staying concurrent with crash-safe directory-atomic `_checkpoint.wal` `--resume`
on dense trees), omit `sorting_columns` in Parquet when unsorted, and reject
unsupported `diff` / `--versions` upfront with `endpoint.unsupported`.
