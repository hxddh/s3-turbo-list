//! The command line: three commands, a handful of options.

use clap::{Args, Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(
    name = "s3tl",
    version,
    about = "Fast S3-compatible bucket listing and diffing to Parquet",
    long_about = "Fast S3-compatible bucket listing and diffing to Parquet.\n\n\
        stdout always carries one JSON result document (schema s3tl.result/2), \
        unless `-o -` streams rows there, in which case the result is the last \
        line on stderr. Exit codes: 0 ok, 1 internal, 2 usage, 3 auth/config, \
        4 retryable (network, throttling), 5 output, 130 interrupted (resumable).",
    disable_help_subcommand = true,
    propagate_version = true
)]
pub struct Cli {
    #[command(subcommand)]
    pub cmd: Command,
    #[command(flatten)]
    pub global: GlobalOpts,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// List objects under s3://bucket[/prefix]
    List {
        /// s3://bucket[/prefix]
        #[arg(value_name = "S3_URL")]
        source: String,
        /// Output: a directory (Parquet dataset) or `-` (NDJSON on stdout).
        /// Without it, only the result's statistics are produced.
        #[arg(short, long, value_name = "DIR|-|s3://BUCKET/PREFIX/")]
        output: Option<String>,
        /// List one level: objects plus one row per folder (e.g. '/')
        #[arg(long, value_name = "CHAR")]
        delimiter: Option<String>,
        /// Continue an interrupted run into the same output directory
        #[arg(long)]
        resume: bool,
        /// List every version and delete marker (ListObjectVersions)
        #[arg(long, conflicts_with = "delimiter")]
        versions: bool,
    },
    /// Compare two prefixes key by key; writes only keys that differ
    Diff {
        /// s3://bucket[/prefix] (left side)
        #[arg(value_name = "S3_URL")]
        source: String,
        /// s3://bucket[/prefix] (right side)
        #[arg(value_name = "S3_URL")]
        target: String,
        /// Output directory (Parquet dataset). Without it, only counts.
        #[arg(short, long, value_name = "DIR|s3://BUCKET/PREFIX/")]
        output: Option<String>,
        /// Endpoint of the right side (default: --endpoint-url)
        #[arg(long, value_name = "URL")]
        target_endpoint_url: Option<String>,
        /// How keys on both sides compare: size+ETag, size only, or
        /// size+ETag then stored checksums for same-size pairs whose ETags
        /// differ (one HeadObject per side for each such pair)
        #[arg(long, value_enum, default_value_t = Compare::Etag)]
        compare: Compare,
        /// Continue an interrupted run into the same output directory
        #[arg(long)]
        resume: bool,
    },
    /// Check credentials, endpoint and proxy; with S3_URL, probe the endpoint
    Check {
        /// s3://bucket[/prefix] to probe (a few requests)
        #[arg(value_name = "S3_URL")]
        source: Option<String>,
    },
}

/// `diff --compare`.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compare {
    Etag,
    Size,
    Checksum,
}

impl From<Compare> for crate::core::CompareMode {
    fn from(c: Compare) -> Self {
        match c {
            Compare::Etag => Self::Etag,
            Compare::Size => Self::Size,
            Compare::Checksum => Self::Checksum,
        }
    }
}

#[derive(Args, Debug)]
pub struct GlobalOpts {
    /// S3-compatible endpoint (default: AWS_ENDPOINT_URL_S3 / AWS_ENDPOINT_URL, else AWS S3)
    #[arg(long, global = true, value_name = "URL")]
    pub endpoint_url: Option<String>,
    /// Path-style addressing (automatic for IP and localhost endpoints)
    #[arg(long, global = true)]
    pub path_style: bool,
    /// Do not sign requests or load AWS credentials (for public buckets)
    #[arg(long, global = true)]
    pub no_sign_request: bool,
    /// Signing region (default: detected from the bucket on AWS, else AWS_REGION, else us-east-1)
    #[arg(long, global = true, value_name = "REGION")]
    pub region: Option<String>,
    /// Maximum concurrent requests per side (default: 100, raised up to 1024
    /// on a high-latency endpoint)
    #[arg(short = 'c', long, global = true, value_name = "N",
          value_parser = clap::value_parser!(u16).range(1..=4096))]
    pub concurrency: Option<u16>,
    /// Print the plan as the result and exit without contacting S3
    #[arg(long, global = true)]
    pub dry_run: bool,
    /// Write every ListObjectsV2 request as a JSONL trace event (`-`: stderr)
    #[arg(long, global = true, value_name = "FILE")]
    pub trace: Option<String>,
    /// Progress and diagnostics on stderr (-v info, -vv debug)
    #[arg(short, long, global = true, action = clap::ArgAction::Count)]
    pub verbose: u8,
    /// Page size of each ListObjectsV2 request (testing)
    #[arg(long, global = true, hide = true, value_name = "N",
          value_parser = clap::value_parser!(i32).range(1..=1000))]
    pub max_keys: Option<i32>,
    /// Start from one segment instead of startup discovery (testing)
    #[arg(long, global = true, hide = true)]
    pub no_auto_hints: bool,
}

impl Command {
    pub fn name(&self) -> &'static str {
        match self {
            Command::List { .. } => "list",
            Command::Diff { .. } => "diff",
            Command::Check { .. } => "check",
        }
    }
}

/// A parsed `s3://bucket[/prefix]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Url {
    pub bucket: String,
    pub prefix: String,
}

impl S3Url {
    pub fn parse(value: &str) -> Result<Self, String> {
        let rest = value.strip_prefix("s3://").ok_or_else(|| {
            format!(
                "'{}' is not an S3 URL: expected s3://bucket[/prefix]",
                crate::redact::RedactedUri(value)
            )
        })?;
        let (bucket, prefix) = match rest.split_once('/') {
            Some((bucket, prefix)) => (bucket, prefix),
            None => (rest, ""),
        };
        if bucket.is_empty() {
            return Err(format!(
                "'{}' has no bucket: expected s3://bucket[/prefix]",
                crate::redact::RedactedUri(value)
            ));
        }
        if !crate::redact::is_valid_s3_bucket(bucket) {
            return Err(format!(
                "'{}' has an invalid bucket name: expected s3://bucket[/prefix]",
                crate::redact::RedactedUri(value)
            ));
        }
        Ok(Self {
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
        })
    }

    pub fn url(&self) -> String {
        if self.prefix.is_empty() {
            format!("s3://{}/", self.bucket)
        } else {
            format!("s3://{}/{}", self.bucket, self.prefix)
        }
    }
}

#[cfg(test)]
#[path = "cli_tests.rs"]
mod tests;
