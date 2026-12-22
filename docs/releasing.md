# Building and Releasing

The release source of truth is the latest git tag / GitHub Release.

## Local Release Build

```bash
./scripts/check-release-env.sh
BUILD_MODE=default ./scripts/build-release.sh
```

`scripts/build-release.sh` writes `dist/s3tl-<version>-<os>-<arch>` and its
`.sha256` file and verifies `--help` and `--version`.

| `BUILD_MODE` | When to use |
|---|---|
| `default` | Standard build (x86_64 Linux, macOS, aarch64 with GCC ≥ 10 or clang). |
| `clang` | Ubuntu 20.04 arm64 with GCC 9 (`aws-lc-sys` memcmp check workaround). |
| `gcc10` | Build with `gcc-10` on older arm64 distros. |
| `no-asm` | Disable `aws-lc-sys` ASM fallback anywhere. |

Cross-compile with `TARGET=<triple> ./scripts/build-release.sh`.

Expected assets in `dist/`:
- `s3tl-<version>-linux-x86_64` (+ `.sha256`)
- `s3tl-<version>-linux-aarch64` (+ `.sha256`)

## Pre-Release Checklist

1. Clean working tree on `main`; `Cargo.toml`, `Cargo.lock`, and `CHANGELOG.md`
   have matching `## [X.Y.Z] - YYYY-MM-DD`.
2. `./scripts/check-release-env.sh` passes.
3. Secret scan returns no real credentials:
   ```bash
   git grep -nE 'AKIA[0-9A-Z]{16}|ASIA[0-9A-Z]{16}|aws_(access_key_id|secret_access_key|session_token)\s*=|AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY)=|BEGIN (RSA|OPENSSH|EC|PRIVATE) KEY|ghp_[A-Za-z0-9_]+|github_pat_[A-Za-z0-9_]+' || true
   ```
4. Quality gates pass:
   ```bash
   cargo fmt --check
   cargo check
   cargo clippy --all-targets -- -D warnings
   cargo test
   for f in examples/*.sh; do bash -n "$f" || exit 1; done
   for f in examples/*.py; do python3 -m py_compile "$f" || exit 1; done
   ```

## Tag and Publish

```bash
VERSION=$(grep '^version' Cargo.toml | head -1 | cut -d'"' -f2)
git tag -a "v${VERSION}" -m "Release v${VERSION}"
git push origin main "v${VERSION}"
```

Or via workflow dispatch when direct tag pushes are restricted:

```bash
gh workflow run release-tag.yml --repo hxddh/s3-turbo-list -f tag="v${VERSION}"
```

`release-assets.yml` validates the source, builds all four platform binaries
(static `musl` Linux `x86_64` / `aarch64` with `mimalloc` and zero `GLIBC`
dependency, plus macOS `arm64` / `x86_64`), enforces ELF static-linking and
`< 10 MB` size gates, publishes the GitHub Release with notes from
`CHANGELOG.md`, and generates `SHA256SUMS`. Manual `workflow_dispatch` runs of
`release-tag.yml` verify that the target commit's `CI` workflow succeeded before
tagging.

## Post-Release Verification

```bash
./scripts/verify-release-assets.sh "v${VERSION}"
git rev-parse main origin/main "v${VERSION}^{}"
```
