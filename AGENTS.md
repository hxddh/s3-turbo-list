# AGENTS.md - s3-turbo-list

## Project Context

`s3tl` (`https://github.com/hxddh/s3-turbo-list`, main branch `main`) is a Rust
CLI for high-performance S3-compatible bucket listing and diffing to Parquet,
with one machine-readable JSON result document per run.
The release source of truth is the latest git tag / GitHub Release.

Read `README.md`, `docs/tuning.md`, and `docs/agent-usage.md` before making
non-trivial changes.

## Architecture & Development Rules

- **Minimal CLI surface**: three commands (`list`, `diff`, `check`), no config
  file. Avoid adding commands or knobs; make the default path faster and
  smarter instead.
- **Standards-compatible S3 hot path**: no provider-specific presets or
  pagination workarounds (AWS S3, MinIO, BOS, R2, B2, OSS all follow the
  standard S3 contract). Runtime splitting is gated only by listing shape
  (`--delimiter` listings are never split).
- **Pure zero-SDK, zero-Arrow runtime engine**: HTTP/2 + HTTP/1.1 direct S3
  transport (`src/s3/`), native zero-SDK AWS credential & region chain
  (`src/s3/credentials/`), direct native Parquet v2 encoder (`src/parquet_v2.rs`),
  and immutable CRC32-framed chunk ledger (`_checkpoint`, `src/checkpoint.rs`).
- **Narrow `src/lib.rs` facade & zero dead code**: keep internal engine modules
  crate-private in `src/lib.rs` so `rustc` enforces strict `dead_code` hygiene
  (`0` warnings, `0` `#[allow(dead_code)]`, tests in sibling `*_tests.rs` files).
- **Atomic datasets & resume**: outputs are written via Run-Tag isolated temp
  files and published atomically via `_manifest.json`; interrupted or mid-run
  failed `-o DIR` and `-o s3://` runs keep committed parts + `_checkpoint` for
  idempotent `--resume`.
- **Keep docs & tests aligned**: do not remove or weaken tests; update
  `README.md`, `docs/`, and `CHANGELOG.md` whenever public behavior changes.
- `dist/` and `target/` are generated and ignored.

## Cloud Safety Rules

Do not run real cloud commands (`aws s3`, `bcecmd`, `mc`, or `s3tl` against
non-local endpoints) without explicit user authorization. Local source
inspection, `cargo` build/test commands, `tests/s3_mock_integration.rs`,
`scripts/mock-s3.py` on `127.0.0.1`, and clearly local MinIO tests are allowed.

## Secrets

Never print, copy, commit, or expose credentials. Run a secret scan before
commits or releases:

```bash
git grep -nE 'AKIA[0-9A-Z]{16}|ASIA[0-9A-Z]{16}|aws_(access_key_id|secret_access_key|session_token)\s*=|AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY)=|BEGIN (RSA|OPENSSH|EC|PRIVATE) KEY|ghp_[A-Za-z0-9_]+|github_pat_[A-Za-z0-9_]+' || true
```

## Build And Test

```bash
cargo fmt --check
cargo check
cargo clippy --all-targets -- -D warnings
cargo test
```

## Git Hygiene

- Never revert user changes unless asked.
- Never push, merge, create tags, or publish releases unless explicitly asked.
- Keep commits focused with conventional commit messages.
