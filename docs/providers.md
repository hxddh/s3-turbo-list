# S3-Compatible Endpoints

`s3tl` works with any standards-compatible S3 endpoint (ListObjectsV2;
ListObjectVersions for `--versions`; multipart uploads for `-o s3://`;
HeadObject checksums for `--compare checksum`). There are no provider presets.

## Resolution Rules

| Setting | Explicit | Default |
|---|---|---|
| Endpoint | `--endpoint-url` (`--target-endpoint-url` for diff right side) | `AWS_ENDPOINT_URL_S3` → `AWS_ENDPOINT_URL` → AWS S3 |
| Region | `--region` | AWS S3: auto-detected via `x-amz-bucket-region`; custom endpoint: `AWS_REGION` / profile → `us-east-1` |
| Addressing | `--path-style` | Path-style for IP, `localhost`, or dotted buckets over HTTPS; virtual-hosted otherwise |

Credentials come from the standard AWS chain (`AWS_PROFILE`, env vars, web
identity, instance/container roles). Proxies honor `HTTPS_PROXY`, `HTTP_PROXY`,
`ALL_PROXY`, and `NO_PROXY` (including `*` and IPv6 literals).

## Examples

```bash
# AWS S3 (region auto-detected)
s3tl list s3://my-bucket/ -o out/

# MinIO (localhost/IP auto-selects path-style)
s3tl list s3://my-bucket/ -o out/ --endpoint-url http://localhost:9000
s3tl list s3://my-bucket/ -o out/ --endpoint-url https://minio.internal:9000 --path-style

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
```

`s3tl check` probes `HeadBucket`, `ListObjectsV2`, delimiter listing, two-page
pagination, `start-after`, and `ListObjectVersions` in 2 RTTs. Endpoints that
return keys out of order fail listings with `endpoint.inconsistent_listing`.
