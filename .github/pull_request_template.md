## Checklist

- [ ] `cargo fmt --check` passes.
- [ ] `cargo check` passes.
- [ ] `cargo clippy --all-targets -- -D warnings` passes.
- [ ] `cargo test` passes (all tests).
- [ ] `cargo build` succeeds.
- [ ] Documentation updated if behavior changed (`README.md`, `CHANGELOG.md`, `docs/`).
- [ ] No credentials, access keys, secret keys, session tokens, or private keys in the diff.
- [ ] No real production bucket names in code, tests, examples, or comments.
- [ ] Cloud resources created during validation have been cleaned up.
- [ ] Endpoint compatibility impact has been considered (`s3tl check` or `--trace` where appropriate).
