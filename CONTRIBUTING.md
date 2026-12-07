# Contributing to s3tl

## Local Workflow

```bash
cargo fmt --check
cargo check
cargo clippy --all-targets -- -D warnings
cargo test
```

1. Branch from `main`.
2. Add or update unit/mock tests for behavior changes.
3. Keep docs (`README.md`, `docs/`, `CHANGELOG.md`) concise and accurate.
4. Open a PR using the checklist in `.github/pull_request_template.md`.

## Design Principles

- **Minimal CLI**: `list`, `diff`, `check`; no config file. Prefer improving
  defaults over adding flags.
- **Standards-first S3**: do not add endpoint-specific pagination hacks. Guard
  against non-standard behavior with clear error codes and `s3tl check`.
- **Measure performance**: back performance changes with `bench_local` and/or
  A/B runs against `scripts/mock-s3.py` (see [docs/development.md](docs/development.md)).

## Credential & Data Safety

- Never commit credentials, tokens, signed URLs, private keys, or real
  production bucket names.
- Use temporary test buckets for any authorized endpoint validation and clean
  them up afterward.

## License

Contributions are licensed under [Apache-2.0](LICENSE).
