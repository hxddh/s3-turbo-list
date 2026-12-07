# Security Policy

## Reporting a Vulnerability

Do not post security-sensitive reports publicly. Open a GitHub issue titled
`[SECURITY]` with minimal non-sensitive details (no credentials, tokens, or
unsanitized traces) so a maintainer can establish a private channel.

## Credential Hygiene

- Never include access keys, secret keys, session tokens, signed URLs, or
  private keys in issues, PRs, commits, or docs.
- Sanitize bucket names and account IDs before sharing logs or trace excerpts.

## Supported Versions

Only the latest published [release](https://github.com/hxddh/s3-turbo-list/releases)
receives security updates. This policy covers `s3tl` and its release artifacts,
not third-party S3 services.
