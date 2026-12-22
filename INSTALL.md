# Installing s3tl

Download a release binary and `SHA256SUMS` from
[GitHub Releases](https://github.com/hxddh/s3-turbo-list/releases), verify the
checksum, and place it on your `PATH`, or build from source with
`cargo build --release` (see [docs/releasing.md](docs/releasing.md)).

## Release Binaries

| Platform | Binary |
|---|---|
| Linux x86_64 (static musl, zero glibc dependency) | `s3tl-<version>-linux-x86_64` |
| Linux ARM64 / aarch64 (static musl, zero glibc dependency) | `s3tl-<version>-linux-aarch64` |
| macOS Apple Silicon | `s3tl-<version>-macos-aarch64` |
| macOS Intel | `s3tl-<version>-macos-x86_64` |

## Verify and Install

```bash
sha256sum -c --ignore-missing SHA256SUMS        # Linux
shasum -a 256 -c --ignore-missing SHA256SUMS    # macOS

VERSION=<version>
TARGET=linux-x86_64        # linux-aarch64, macos-aarch64, macos-x86_64
chmod +x "s3tl-${VERSION}-${TARGET}"
xattr -d com.apple.quarantine "s3tl-${VERSION}-${TARGET}" 2>/dev/null || true   # macOS
sudo install -m 0755 "s3tl-${VERSION}-${TARGET}" /usr/local/bin/s3tl
s3tl --version
```

## Credentials and Check

`s3tl` reads the standard AWS credential chain (env vars, `~/.aws/credentials`,
`~/.aws/config`, web identity, instance/container roles):

```bash
export AWS_PROFILE=my-profile
s3tl check --dry-run            # inspect local config & proxy strictly offline
s3tl check                      # resolve credentials & config (no S3 probes)
s3tl check s3://my-bucket/      # verify endpoint compatibility
```

For non-AWS endpoints, see [docs/providers.md](docs/providers.md).

## Troubleshooting

| Symptom | Fix |
|---|---|
| Permission denied | `chmod +x` |
| macOS quarantine error | `xattr -d com.apple.quarantine <binary>` |
| `auth.*` (exit 3) | Verify `AWS_PROFILE` / credentials with `s3tl check` |
| `config.wrong_region` / `config.no_such_bucket` (exit 3) | Omit `--region` on AWS; verify `--endpoint-url` |
| `usage.output_not_empty` (exit 2) | Use a new directory, or pass `--resume` |
