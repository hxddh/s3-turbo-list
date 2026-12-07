//! Resume state of an interrupted `list -o DIR` or `diff -o DIR` run:
//! `DIR/_checkpoint.json`.
//!
//! The checkpoint lives in the dataset directory it describes, so it can
//! only ever be resumed into the same output. It records exactly the key
//! ranges whose rows were not yet committed, and the identity of the run
//! (source, endpoint, delimiter, page size; a diff's target and compare
//! mode): a resume under a different identity is refused rather than
//! splicing two listings together.

use serde::{Deserialize, Serialize};
use std::path::Path;

/// File name of the checkpoint inside the output directory.
pub const CHECKPOINT_FILE: &str = "_checkpoint.json";
/// File name of the append-only crash-recovery WAL inside the output directory.
pub const MANIFEST_WAL_FILE: &str = "_manifest.jsonl";
/// Schema version of `_manifest.jsonl` records.
pub const MANIFEST_WAL_SCHEMA: &str = "s3tl.wal/2";

/// One line in the append-only crash-recovery WAL (`_manifest.jsonl`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WalRecord {
    Header {
        schema: String,
        identity: CheckpointIdentity,
        started_at: String,
    },
    Commit {
        #[serde(default)]
        seq: u64,
        parts: Vec<String>,
        remaining: Vec<ResumeRange>,
        committed_at: String,
    },
}

/// Append-only crash-safe write-ahead log (`DIR/_manifest.jsonl`) backing
/// `_checkpoint.json`. Each record is a single `\n`-terminated JSON line
/// flushed with `sync_data()`. If `SIGKILL` or power loss truncates the final
/// line or interrupts a checkpoint rewrite, replay recovers cleanly up to the
/// last complete `Commit` record.
pub struct ManifestWal;

impl ManifestWal {
    pub fn path(dir: &Path) -> std::path::PathBuf {
        dir.join(MANIFEST_WAL_FILE)
    }

    /// Append a `Commit` record (writing the `Header` first if the WAL does
    /// not yet exist or is empty, and truncating any torn trailing partial
    /// line left by a hard crash before appending) and sync the file to disk.
    pub fn append_commit(
        dir: &Path,
        identity: &CheckpointIdentity,
        parts: &[String],
        remaining: &[ResumeRange],
    ) -> std::io::Result<()> {
        Self::append_commit_with_seq(dir, identity, 0, parts, remaining)
    }

    /// Like [`Self::append_commit`], recording a monotonic `seq` number so
    /// recovery can strictly order WAL commits against `_checkpoint.json`.
    pub fn append_commit_with_seq(
        dir: &Path,
        identity: &CheckpointIdentity,
        seq: u64,
        parts: &[String],
        remaining: &[ResumeRange],
    ) -> std::io::Result<()> {
        use std::io::{Read, Seek, SeekFrom, Write};
        let path = Self::path(dir);
        let existed = path.exists();
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;

        let mut existing = Vec::new();
        file.read_to_end(&mut existing)?;

        // Truncate any torn non-newline-terminated trailing bytes from a prior
        // SIGKILL/power-loss so the new record never fuses onto a partial line.
        let mut valid_len = existing.len();
        if valid_len > 0 && !existing.ends_with(b"\n") {
            valid_len = existing
                .iter()
                .rposition(|&b| b == b'\n')
                .map_or(0, |idx| idx + 1);
            file.set_len(valid_len as u64)?;
        }
        file.seek(SeekFrom::Start(valid_len as u64))?;

        let needs_header = valid_len == 0;
        if needs_header {
            let header = WalRecord::Header {
                schema: MANIFEST_WAL_SCHEMA.to_string(),
                identity: identity.clone(),
                started_at: chrono::Utc::now().to_rfc3339(),
            };
            let mut line = serde_json::to_vec(&header).map_err(std::io::Error::other)?;
            line.push(b'\n');
            file.write_all(&line)?;
        }
        let commit = WalRecord::Commit {
            seq,
            parts: parts.to_vec(),
            remaining: remaining.to_vec(),
            committed_at: chrono::Utc::now().to_rfc3339(),
        };
        let mut line = serde_json::to_vec(&commit).map_err(std::io::Error::other)?;
        line.push(b'\n');
        file.write_all(&line)?;
        file.sync_data()?;
        if !existed {
            crate::utils::sync_dir(dir)?;
        }
        Ok(())
    }

    /// Recover a [`Checkpoint`] from `_manifest.jsonl`, ignoring any partial
    /// or torn final line left by a hard crash (`SIGKILL` / power loss).
    pub fn recover(
        dir: &Path,
        expected: &CheckpointIdentity,
    ) -> Result<Checkpoint, CheckpointError> {
        let path = Self::path(dir);
        let raw = match std::fs::read_to_string(&path) {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(CheckpointError::Missing);
            }
            Err(e) => return Err(CheckpointError::Unreadable(e.to_string())),
        };
        let mut header_identity: Option<CheckpointIdentity> = None;
        let mut latest_commit: Option<(u64, Vec<String>, Vec<ResumeRange>, String)> = None;
        let lines: Vec<&str> = raw.split_inclusive('\n').collect();
        let last_idx = lines.len().saturating_sub(1);

        for (idx, raw_line) in lines.iter().enumerate() {
            let is_complete_line = raw_line.ends_with('\n');
            let trimmed = raw_line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let parsed: Result<WalRecord, _> = serde_json::from_str(trimmed);
            match parsed {
                Ok(WalRecord::Header {
                    schema, identity, ..
                }) => {
                    if schema != MANIFEST_WAL_SCHEMA {
                        return Err(CheckpointError::Unreadable(format!(
                            "unsupported WAL schema '{}'",
                            schema
                        )));
                    }
                    let mismatch = identity.differences(expected);
                    if !mismatch.is_empty() {
                        return Err(CheckpointError::Mismatch(
                            mismatch
                                .into_iter()
                                .map(|(field, values)| format!("{} ({})", field, values))
                                .collect(),
                        ));
                    }
                    header_identity = Some(identity);
                }
                Ok(WalRecord::Commit {
                    seq,
                    parts,
                    remaining,
                    committed_at,
                }) => {
                    if header_identity.is_none() {
                        return Err(CheckpointError::Unreadable(
                            "WAL commit record appeared before header".to_string(),
                        ));
                    }
                    latest_commit = Some((seq, parts, remaining, committed_at));
                }
                Err(_) if idx == last_idx && (!is_complete_line || latest_commit.is_some()) => {
                    // Torn trailing write from SIGKILL/OOM: ignore and stop at
                    // the last complete commit.
                    break;
                }
                Err(e) => {
                    return Err(CheckpointError::Unreadable(format!(
                        "corrupt WAL record at line {}: {}",
                        idx + 1,
                        e
                    )));
                }
            }
        }

        let Some(identity) = header_identity else {
            return Err(CheckpointError::Missing);
        };
        let Some((seq, parts, remaining, updated_at)) = latest_commit else {
            return Err(CheckpointError::Missing);
        };
        Ok(Checkpoint {
            schema: CHECKPOINT_SCHEMA.to_string(),
            identity,
            remaining,
            updated_at,
            parts: Some(parts),
            seq,
        })
    }

    /// Remove `_manifest.jsonl` if present.
    pub fn remove(dir: &Path) -> std::io::Result<()> {
        match std::fs::remove_file(Self::path(dir)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }
}

/// Fields that must match between a checkpoint and the resuming run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointIdentity {
    pub bucket: String,
    pub prefix: String,
    /// The endpoint the listing ran against (`None`: AWS S3).
    pub endpoint_url: Option<String>,
    pub delimiter: String,
    pub max_keys: Option<i32>,
    /// `list --versions` (absent in checkpoints written before 1.1).
    #[serde(default)]
    pub versions: bool,
    /// A diff's right side (since 1.13; absent for a list).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<CheckpointTarget>,
    /// A diff's `--compare` (since 1.13; absent for a list).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compare: Option<String>,
}

/// The right side of a diff checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointTarget {
    pub bucket: String,
    pub prefix: String,
    /// The endpoint the right side was listed against (`None`: AWS S3).
    pub endpoint_url: Option<String>,
}

impl CheckpointIdentity {
    /// Names of the fields that differ (empty: same run).
    /// Each field that differs, with "checkpoint: X, this run: Y" (an
    /// endpoint redacted). Endpoints compare normalized: scheme and host
    /// case, a default port and a trailing slash do not count.
    pub fn differences(&self, current: &CheckpointIdentity) -> Vec<(&'static str, String)> {
        let show = |v: &dyn std::fmt::Debug| format!("{:?}", v);
        let endpoint = |e: &Option<String>| {
            e.as_deref()
                .map_or("AWS S3".to_string(), crate::redact::redact_url)
        };
        let mut out = Vec::new();
        let mut differ = |field, same: bool, was: String, now: String| {
            if !same {
                out.push((field, format!("checkpoint: {}, this run: {}", was, now)));
            }
        };
        differ(
            "bucket",
            self.bucket == current.bucket,
            show(&self.bucket),
            show(&current.bucket),
        );
        differ(
            "prefix",
            self.prefix == current.prefix,
            show(&self.prefix),
            show(&current.prefix),
        );
        differ(
            "endpoint_url",
            normalized_endpoint(&self.endpoint_url) == normalized_endpoint(&current.endpoint_url),
            endpoint(&self.endpoint_url),
            endpoint(&current.endpoint_url),
        );
        differ(
            "delimiter",
            self.delimiter == current.delimiter,
            show(&self.delimiter),
            show(&current.delimiter),
        );
        differ(
            "max_keys",
            self.max_keys == current.max_keys,
            show(&self.max_keys),
            show(&current.max_keys),
        );
        differ(
            "versions",
            self.versions == current.versions,
            show(&self.versions),
            show(&current.versions),
        );
        let target = |t: &Option<CheckpointTarget>| match t {
            None => "none (a list)".to_string(),
            Some(t) => format!(
                "s3://{}/{} at {}",
                t.bucket,
                t.prefix,
                endpoint(&t.endpoint_url)
            ),
        };
        let same_target = match (&self.target, &current.target) {
            (None, None) => true,
            (Some(a), Some(b)) => {
                a.bucket == b.bucket
                    && a.prefix == b.prefix
                    && normalized_endpoint(&a.endpoint_url) == normalized_endpoint(&b.endpoint_url)
            }
            _ => false,
        };
        differ(
            "target",
            same_target,
            target(&self.target),
            target(&current.target),
        );
        differ(
            "compare",
            self.compare == current.compare,
            show(&self.compare),
            show(&current.compare),
        );
        out
    }
}

/// An endpoint URL as compared for a resume: credentials and query
/// removed (checkpoints before 1.13 stored them), scheme and host
/// lower-cased, the scheme's default port and a trailing slash dropped.
pub fn normalized_endpoint(endpoint: &Option<String>) -> Option<String> {
    let redacted = crate::redact::redact_url(endpoint.as_deref()?.trim());
    let url = redacted
        .replacen("<redacted>@", "", 1)
        .trim_end_matches('/')
        .to_string();
    let url = url.as_str();
    let (scheme, rest) = url.split_once("://").unwrap_or(("https", url));
    let scheme = scheme.to_ascii_lowercase();
    let (authority, path) = rest.split_once('/').map_or((rest, ""), |(a, p)| (a, p));
    let mut authority = authority.to_ascii_lowercase();
    for default in [("http", ":80"), ("https", ":443")] {
        if scheme == default.0 && authority.ends_with(default.1) {
            authority.truncate(authority.len() - default.1.len());
        }
    }
    Some(if path.is_empty() {
        format!("{}://{}", scheme, authority)
    } else {
        format!("{}://{}/{}", scheme, authority, path)
    })
}

/// A key range still to be listed: keys after `start_after` (exclusive, ""
/// for the start of the listing prefix) up to and including `end` (`None`:
/// the end of the listing prefix). The same bounds a segment task uses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeRange {
    pub start_after: String,
    #[serde(default)]
    pub end: Option<String>,
}

/// What a list run's reactor knows at exit about the key space it did not
/// finish: published for the final checkpoint save.
#[derive(Debug, Clone, Default)]
pub struct ResumeProgress {
    /// Ranges not yet written (unstarted segments, pending split children,
    /// and in-flight segments cut at their last durably sent key).
    pub remaining: Vec<ResumeRange>,
    /// Ranges this run listed in whole or in part.
    pub ranges_with_progress: usize,
}

/// The checkpoint document.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub schema: String,
    pub identity: CheckpointIdentity,
    /// Exactly the key ranges not yet written.
    pub remaining: Vec<ResumeRange>,
    pub updated_at: String,
    /// The committed part files (`part-NNNNN.parquet`) the checkpoint
    /// accounts for (since 1.13; absent before). A part outside it was
    /// renamed into place by a run that stopped before saving its
    /// checkpoint (killed outright): its keys are still in `remaining`, so
    /// a resume removes it rather than list them twice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts: Option<Vec<String>>,
    /// Monotonic checkpoint generation sequence number (since 2.1).
    /// Used to order `_manifest.jsonl` WAL records against `_checkpoint.json`
    /// if a crash occurs between WAL sync and atomic JSON rename.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub seq: u64,
}

fn is_zero(v: &u64) -> bool {
    *v == 0
}

/// Checkpoint schema version. Bumped to `s3tl.checkpoint/2` in v2.1 to match
/// the v2 Parquet schemas (`s3tl.list/2`, `s3tl.list-versions/2`, `s3tl.diff/2`)
/// and prevent resuming incompatible v1.x 5-column directories into mixed-schema
/// datasets.
pub const CHECKPOINT_SCHEMA: &str = "s3tl.checkpoint/2";

/// Why a checkpoint cannot be resumed.
#[derive(Debug, PartialEq, Eq)]
pub enum CheckpointError {
    Missing,
    Unreadable(String),
    /// The fields that differ, each "field (checkpoint: X, this run: Y)".
    Mismatch(Vec<String>),
}

impl std::fmt::Display for CheckpointError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Missing => write!(f, "no checkpoint in the output directory"),
            Self::Unreadable(e) => write!(f, "checkpoint is unreadable: {}", e),
            Self::Mismatch(fields) => write!(
                f,
                "checkpoint belongs to a different run (differs in {})",
                fields.join("; ")
            ),
        }
    }
}

impl Checkpoint {
    pub fn new(identity: CheckpointIdentity, remaining: Vec<ResumeRange>) -> Self {
        Self {
            schema: CHECKPOINT_SCHEMA.to_string(),
            identity,
            remaining,
            updated_at: chrono::Utc::now().to_rfc3339(),
            parts: None,
            seq: 0,
        }
    }

    /// The checkpoint, accounting for the committed parts of `dir`.
    pub fn with_parts_of(mut self, dir: &Path) -> Self {
        self.parts = Some(part_files(dir).into_iter().map(|(_, name)| name).collect());
        self
    }

    /// Set the monotonic generation sequence number (e.g. `prev.seq + 1`).
    pub fn with_seq(mut self, seq: u64) -> Self {
        self.seq = seq;
        self
    }

    /// Path to the temporary checkpoint staging file (`_checkpoint.json.tmp`).
    pub fn tmp_path(dir: &Path) -> std::path::PathBuf {
        dir.join(format!("{}.tmp", CHECKPOINT_FILE))
    }

    /// Remove the committed parts of `dir` this checkpoint does not account
    /// for (see `parts`), any orphaned `.part-*.parquet.tmp` files, and any
    /// leftover `_checkpoint.json.tmp` file left behind by a hard crash;
    /// returns how many committed parts were removed.
    /// A checkpoint without the list (written before 1.13) removes no committed parts.
    pub fn remove_unaccounted_parts(&self, dir: &Path) -> usize {
        let mut touched = false;
        // Clean up any leftover `_checkpoint.json.tmp` from a crash mid-save.
        if std::fs::remove_file(Self::tmp_path(dir)).is_ok() {
            touched = true;
        }
        // Clean up any torn `.part-*.parquet.tmp` files left by SIGKILL/OOM.
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            if let Ok(name) = entry.file_name().into_string()
                && name.starts_with(".part-")
                && name.ends_with(".parquet.tmp")
                && std::fs::remove_file(entry.path()).is_ok()
            {
                touched = true;
            }
        }
        let Some(parts) = &self.parts else {
            if touched {
                let _ = crate::utils::sync_dir(dir);
            }
            return 0;
        };
        let mut removed = 0;
        for (path, name) in part_files(dir) {
            if !parts.contains(&name) && std::fs::remove_file(&path).is_ok() {
                removed += 1;
                touched = true;
            }
        }
        if touched {
            let _ = crate::utils::sync_dir(dir);
        }
        removed
    }

    pub fn path(dir: &Path) -> std::path::PathBuf {
        dir.join(CHECKPOINT_FILE)
    }

    /// Load `_checkpoint.json` alone (without WAL fallback or precedence).
    fn load_json(dir: &Path, identity: &CheckpointIdentity) -> Result<Self, CheckpointError> {
        let path = Self::path(dir);
        let content = match std::fs::read_to_string(&path) {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(CheckpointError::Missing);
            }
            Err(e) => return Err(CheckpointError::Unreadable(e.to_string())),
        };
        let cp: Checkpoint = serde_json::from_str(&content)
            .map_err(|e| CheckpointError::Unreadable(e.to_string()))?;
        if cp.schema != CHECKPOINT_SCHEMA {
            return Err(CheckpointError::Unreadable(format!(
                "unsupported schema '{}' (expected '{}'; v1 checkpoints cannot be resumed into v2 datasets)",
                cp.schema, CHECKPOINT_SCHEMA
            )));
        }
        let mismatch = cp.identity.differences(identity);
        if !mismatch.is_empty() {
            return Err(CheckpointError::Mismatch(
                mismatch
                    .into_iter()
                    .map(|(field, values)| format!("{} ({})", field, values))
                    .collect(),
            ));
        }
        Ok(cp)
    }

    /// Returns `true` when `wal` represents a strictly newer commit than `json`.
    fn wal_is_newer(json: &Checkpoint, wal: &Checkpoint) -> bool {
        if wal.seq != json.seq {
            return wal.seq > json.seq;
        }
        let wal_parts = wal.parts.as_ref().map_or(0, Vec::len);
        let json_parts = json.parts.as_ref().map_or(0, Vec::len);
        if wal_parts != json_parts {
            return wal_parts > json_parts;
        }
        wal.updated_at > json.updated_at
    }

    /// Load the checkpoint of `dir` and check it belongs to `identity`.
    ///
    /// Inspects both `_checkpoint.json` and `_manifest.jsonl` (`ManifestWal`):
    /// - If both are valid, returns whichever commit is newer (so a crash
    ///   between WAL fsync and `_checkpoint.json` atomic rename never reverts
    ///   to stale JSON or deletes already-committed parts).
    /// - If `_checkpoint.json` is missing or damaged/0-byte (e.g. power loss
    ///   or full disk), falls back cleanly to `_manifest.jsonl`.
    /// - Identity mismatches are always surfaced rather than hidden.
    pub fn load(dir: &Path, identity: &CheckpointIdentity) -> Result<Self, CheckpointError> {
        let json_res = Self::load_json(dir, identity);
        let wal_res = ManifestWal::recover(dir, identity);

        match (json_res, wal_res) {
            (Ok(json_cp), Ok(wal_cp)) => {
                if Self::wal_is_newer(&json_cp, &wal_cp) {
                    Ok(wal_cp)
                } else {
                    Ok(json_cp)
                }
            }
            (Ok(json_cp), Err(CheckpointError::Missing)) => Ok(json_cp),
            (Ok(_), Err(CheckpointError::Mismatch(m))) => Err(CheckpointError::Mismatch(m)),
            // Valid JSON snapshot still works if WAL was corrupt/truncated before first commit.
            (Ok(json_cp), Err(CheckpointError::Unreadable(_))) => Ok(json_cp),
            // Missing or damaged/0-byte `_checkpoint.json` falls back cleanly to valid WAL.
            (Err(CheckpointError::Missing | CheckpointError::Unreadable(_)), Ok(wal_cp)) => {
                Ok(wal_cp)
            }
            (Err(CheckpointError::Mismatch(m)), _) | (_, Err(CheckpointError::Mismatch(m))) => {
                Err(CheckpointError::Mismatch(m))
            }
            (Err(CheckpointError::Unreadable(e)), _) => Err(CheckpointError::Unreadable(e)),
            (Err(CheckpointError::Missing), Err(e)) => Err(e),
        }
    }

    /// Write atomically and durably: append commit to `_manifest.jsonl` WAL
    /// (propagating any I/O error), then write `_checkpoint.json` via temp file,
    /// fsync, rename, and dir sync. A crash at any point leaves either the
    /// previous checkpoint or a newer WAL record intact.
    pub fn save(&self, dir: &Path) -> Result<(), String> {
        let wal_path = ManifestWal::path(dir);
        let prior_wal_len = match std::fs::metadata(&wal_path) {
            Ok(m) => Some(m.len()),
            Err(_) => None,
        };
        let mut appended_wal = false;
        if let Some(parts) = &self.parts {
            ManifestWal::append_commit_with_seq(
                dir,
                &self.identity,
                self.seq,
                parts,
                &self.remaining,
            )
            .map_err(|e| {
                format!(
                    "could not write checkpoint WAL {}: {}",
                    wal_path.display(),
                    e
                )
            })?;
            appended_wal = true;
        }
        let path = Self::path(dir);
        let tmp = Self::tmp_path(dir);
        let json = serde_json::to_vec_pretty(self).map_err(|e| e.to_string())?;
        let result = (|| -> std::io::Result<()> {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&json)?;
            f.sync_all()?;
            std::fs::rename(&tmp, &path)?;
            crate::utils::sync_dir(dir)
        })();
        result.map_err(|e| {
            let _ = std::fs::remove_file(&tmp);
            // Roll back the WAL append we just made so a caller that unpublishes
            // `self.parts` never leaves `_manifest.jsonl` pointing to deleted files.
            if appended_wal {
                match prior_wal_len {
                    None => {
                        let _ = std::fs::remove_file(&wal_path);
                    }
                    Some(len) => {
                        if let Ok(file) = std::fs::OpenOptions::new().write(true).open(&wal_path) {
                            let _ = file.set_len(len);
                            let _ = file.sync_data();
                        }
                    }
                }
                let _ = crate::utils::sync_dir(dir);
            }
            format!("could not write checkpoint {}: {}", path.display(), e)
        })
    }

    /// Remove the checkpoint, any leftover `.tmp` file, and WAL of `dir`
    /// (a finished run). Missing is fine.
    pub fn remove(dir: &Path) -> Result<(), String> {
        let mut removed_any = false;
        for path in [Self::path(dir), Self::tmp_path(dir)] {
            match std::fs::remove_file(&path) {
                Ok(()) => removed_any = true,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.to_string()),
            }
        }
        if ManifestWal::path(dir).exists() {
            ManifestWal::remove(dir).map_err(|e| e.to_string())?;
            removed_any = true;
        }
        if removed_any {
            crate::utils::sync_dir(dir).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

/// The committed part files of `dir` (`part-NNNNN.parquet`), by index.
fn part_files(dir: &Path) -> Vec<(std::path::PathBuf, String)> {
    let mut parts: Vec<(usize, std::path::PathBuf, String)> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            let index = name
                .strip_prefix("part-")?
                .strip_suffix(".parquet")?
                .parse::<usize>()
                .ok()?;
            Some((index, entry.path(), name))
        })
        .collect();
    parts.sort();
    parts
        .into_iter()
        .map(|(_, path, name)| (path, name))
        .collect()
}

/// Default row threshold per Parquet part before mid-run WAL rotation and
/// durable commit on local `-o DIR` runs (~2M rows). Overridable via
/// `S3TL_WAL_PART_ROWS` for tuning or deterministic crash-recovery tests.
pub const DEFAULT_WAL_PART_ROWS: usize = 2_000_000;

/// Read `S3TL_WAL_PART_ROWS` from the environment, falling back to
/// [`DEFAULT_WAL_PART_ROWS`].
pub fn wal_part_rows_from_env() -> usize {
    std::env::var("S3TL_WAL_PART_ROWS")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_WAL_PART_ROWS)
}

#[derive(Debug, Clone)]
struct TrackedSegment {
    start: String,
    end: Option<String>,
    /// Highest key durably flushed to a committed Parquet part on disk.
    durable_cursor: Option<String>,
    /// Last key actually emitted by this segment past `start`, recorded once
    /// the segment finishes listing (`None` if it emitted zero rows).
    final_last_key: Option<String>,
    finished: bool,
}

/// Exact key-space partition tracker for mid-run incremental WAL commits in
/// `list -o DIR` mode.
///
/// Maintains the invariant that every key in the listing scope is accounted
/// for either by a durably committed Parquet part (`<= durable_cursor` or a
/// pruned completed segment) OR by exactly one range in `remaining`
/// (`unstarted_hints` + `pending_children` + active/unflushed `segments`).
#[derive(Debug, Default, Clone)]
pub struct ListWalTracker {
    unstarted_hints: std::collections::BTreeMap<usize, ResumeRange>,
    pending_children: std::collections::HashMap<usize, ResumeRange>,
    segments: std::collections::HashMap<usize, TrackedSegment>,
}

impl ListWalTracker {
    pub fn init_hints(&mut self, pairs: impl IntoIterator<Item = (usize, String, Option<String>)>) {
        self.unstarted_hints.clear();
        self.pending_children.clear();
        self.segments.clear();
        for (index, start_after, end) in pairs {
            self.unstarted_hints
                .insert(index, ResumeRange { start_after, end });
        }
    }

    pub fn start_segment(
        &mut self,
        index: usize,
        from_hints: bool,
        start: String,
        end: Option<String>,
    ) {
        if from_hints {
            self.unstarted_hints.remove(&index);
        } else {
            self.pending_children.remove(&index);
        }
        self.segments.insert(
            index,
            TrackedSegment {
                start,
                end,
                durable_cursor: None,
                final_last_key: None,
                finished: false,
            },
        );
    }

    /// Atomically shrink split parents and register all child ranges produced
    /// by a single split/handover batch so no WAL commit can observe a gap.
    pub fn link_children(&mut self, children: &[(usize, usize, String, Option<String>)]) {
        for (child_index, parent_index, start, end) in children {
            if let Some(parent) = self.segments.get_mut(parent_index) {
                if parent.end.as_deref().is_none_or(|cur| start.as_str() < cur) {
                    parent.end = Some(start.clone());
                }
            } else if let Some(parent) = self.pending_children.get_mut(parent_index)
                && parent.end.as_deref().is_none_or(|cur| start.as_str() < cur)
            {
                parent.end = Some(start.clone());
            }
            self.pending_children.insert(
                *child_index,
                ResumeRange {
                    start_after: start.clone(),
                    end: end.clone(),
                },
            );
        }
    }

    /// Mark segment `index` as finished listing; its range stays in
    /// `remaining` until every emitted key up to `sent_cursor` has been
    /// durably flushed by its assigned output worker.
    pub fn finish_segment(&mut self, index: usize, sent_cursor: Option<String>) {
        if let Some(seg) = self.segments.get_mut(&index) {
            seg.finished = true;
            seg.final_last_key = sent_cursor.filter(|k| k.as_str() > seg.start.as_str());
        }
    }

    /// Advance per-segment durable cursors for keys just flushed into a
    /// committed part, prune finished segments whose rows are all durable,
    /// and return the exact sorted remaining key ranges.
    pub fn advance_durable_and_remaining(
        &mut self,
        seg_max_keys: &std::collections::HashMap<u32, String>,
    ) -> Vec<ResumeRange> {
        for (&seg_id, max_key) in seg_max_keys {
            if let Some(seg) = self.segments.get_mut(&(seg_id as usize))
                && seg
                    .durable_cursor
                    .as_deref()
                    .is_none_or(|cur| max_key.as_str() > cur)
            {
                seg.durable_cursor = Some(max_key.clone());
            }
        }
        self.segments.retain(|_, seg| {
            if !seg.finished {
                return true;
            }
            match (&seg.final_last_key, &seg.durable_cursor) {
                (None, _) => false,
                (Some(final_key), Some(durable)) if durable.as_str() >= final_key.as_str() => false,
                _ => true,
            }
        });
        let mut remaining = Vec::with_capacity(
            self.unstarted_hints.len() + self.pending_children.len() + self.segments.len(),
        );
        for range in self.unstarted_hints.values() {
            remaining.push(range.clone());
        }
        for range in self.pending_children.values() {
            remaining.push(range.clone());
        }
        for seg in self.segments.values() {
            let start_after = seg
                .durable_cursor
                .clone()
                .unwrap_or_else(|| seg.start.clone());
            if seg
                .end
                .as_deref()
                .is_some_and(|end| start_after.as_str() >= end)
            {
                continue;
            }
            remaining.push(ResumeRange {
                start_after,
                end: seg.end.clone(),
            });
        }
        remaining.sort_by(|a, b| a.start_after.cmp(&b.start_after));
        remaining
    }
}

struct WalState {
    seq: u64,
    committed_parts: Vec<String>,
    published_this_run: Vec<std::path::PathBuf>,
    list_tracker: ListWalTracker,
}

/// Coordinates crash-safe mid-run Parquet part rotation and incremental
/// `_manifest.jsonl` WAL commits for local `-o DIR` runs.
pub struct WalCommitter {
    dir: std::path::PathBuf,
    identity: CheckpointIdentity,
    rotate_rows: usize,
    next_part_index: std::sync::atomic::AtomicUsize,
    /// Valid newline-terminated length of `_manifest.jsonl` before this run
    /// started (`None` if no WAL existed). Used to cleanly roll back mid-run
    /// appends on non-resumable failures without corrupting a prior run's WAL.
    initial_wal_len: Option<u64>,
    state: std::sync::Mutex<WalState>,
}

impl WalCommitter {
    pub fn new(
        dir: std::path::PathBuf,
        identity: CheckpointIdentity,
        first_part: usize,
        initial_seq: u64,
        existing_parts: Vec<String>,
        rotate_rows: usize,
    ) -> Self {
        let wal_path = ManifestWal::path(&dir);
        let initial_wal_len = std::fs::read(&wal_path).ok().map(|bytes| {
            if bytes.ends_with(b"\n") {
                bytes.len() as u64
            } else {
                bytes
                    .iter()
                    .rposition(|&b| b == b'\n')
                    .map_or(0, |idx| (idx + 1) as u64)
            }
        });
        Self {
            dir,
            identity,
            rotate_rows: rotate_rows.max(1),
            next_part_index: std::sync::atomic::AtomicUsize::new(first_part),
            initial_wal_len,
            state: std::sync::Mutex::new(WalState {
                seq: initial_seq,
                committed_parts: existing_parts,
                published_this_run: Vec::new(),
                list_tracker: ListWalTracker::default(),
            }),
        }
    }

    pub fn rotate_rows(&self) -> usize {
        self.rotate_rows
    }

    /// Allocate the next globally unique part file index for this run.
    pub fn alloc_part_index(&self) -> usize {
        self.next_part_index
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// Allocate the next monotonic checkpoint sequence number (strictly higher
    /// than any mid-run WAL commit issued by this run).
    pub fn next_seq(&self) -> u64 {
        let mut state = self.state.lock().unwrap();
        state.seq = state.seq.saturating_add(1);
        state.seq
    }

    pub fn init_list_hints(
        &self,
        pairs: impl IntoIterator<Item = (usize, String, Option<String>)>,
    ) {
        self.state.lock().unwrap().list_tracker.init_hints(pairs);
    }

    pub fn start_list_segment(
        &self,
        index: usize,
        from_hints: bool,
        start: String,
        end: Option<String>,
    ) {
        self.state
            .lock()
            .unwrap()
            .list_tracker
            .start_segment(index, from_hints, start, end);
    }

    pub fn link_list_children(&self, children: &[(usize, usize, String, Option<String>)]) {
        if !children.is_empty() {
            self.state
                .lock()
                .unwrap()
                .list_tracker
                .link_children(children);
        }
    }

    pub fn finish_list_segment(&self, index: usize, sent_cursor: Option<String>) {
        self.state
            .lock()
            .unwrap()
            .list_tracker
            .finish_segment(index, sent_cursor);
    }

    /// Publish a closed `list -o DIR` part file (`.part-NNNNN.parquet.tmp` ->
    /// `part-NNNNN.parquet`), advance durable per-segment cursors, and fsync a
    /// `WalRecord::Commit` into `_manifest.jsonl`.
    pub fn publish_list_part_and_commit(
        &self,
        part_index: usize,
        seg_max_keys: &std::collections::HashMap<u32, String>,
    ) -> Result<(), String> {
        let tmp = crate::data_map::tmp_part_path(&self.dir, part_index);
        std::fs::File::open(&tmp)
            .and_then(|f| f.sync_all())
            .map_err(|e| format!("cannot sync {}: {}", tmp.display(), e))?;
        let mut state = self.state.lock().unwrap();
        let mut next_tracker = state.list_tracker.clone();
        let remaining = next_tracker.advance_durable_and_remaining(seg_max_keys);
        self.publish_renamed_and_append_locked(part_index, &mut state, remaining)?;
        state.list_tracker = next_tracker;
        Ok(())
    }

    /// Publish a closed `diff -o DIR` part file and fsync a `WalRecord::Commit`
    /// covering all keys up to `resume_after`.
    pub fn publish_diff_part_and_commit(
        &self,
        part_index: usize,
        resume_after: &str,
    ) -> Result<(), String> {
        let tmp = crate::data_map::tmp_part_path(&self.dir, part_index);
        std::fs::File::open(&tmp)
            .and_then(|f| f.sync_all())
            .map_err(|e| format!("cannot sync {}: {}", tmp.display(), e))?;
        let mut state = self.state.lock().unwrap();
        let remaining = vec![ResumeRange {
            start_after: resume_after.to_string(),
            end: None,
        }];
        self.publish_renamed_and_append_locked(part_index, &mut state, remaining)
    }

    fn publish_renamed_and_append_locked(
        &self,
        part_index: usize,
        state: &mut WalState,
        remaining: Vec<ResumeRange>,
    ) -> Result<(), String> {
        let name = crate::data_map::part_file_name(part_index);
        let tmp = crate::data_map::tmp_part_path(&self.dir, part_index);
        let target = self.dir.join(&name);
        std::fs::rename(&tmp, &target)
            .and_then(|()| crate::utils::sync_dir(&self.dir))
            .map_err(|e| format!("cannot commit {}: {}", tmp.display(), e))?;

        let next_seq = state.seq.saturating_add(1);
        let mut next_parts = state.committed_parts.clone();
        if !next_parts.contains(&name) {
            next_parts.push(name);
        }
        if let Err(e) = ManifestWal::append_commit_with_seq(
            &self.dir,
            &self.identity,
            next_seq,
            &next_parts,
            &remaining,
        ) {
            let _ = std::fs::remove_file(&target);
            let _ = crate::utils::sync_dir(&self.dir);
            return Err(format!(
                "cannot append WAL commit {}: {}",
                ManifestWal::path(&self.dir).display(),
                e
            ));
        }
        state.seq = next_seq;
        state.committed_parts = next_parts;
        state.published_this_run.push(target);
        Ok(())
    }

    /// Undo all parts and WAL records published mid-run by this run (called on
    /// non-resumable failures or failed final commits so the directory returns
    /// cleanly to its pre-run state).
    pub fn rollback(&self) {
        let mut state = self.state.lock().unwrap();
        for path in state.published_this_run.drain(..) {
            let _ = std::fs::remove_file(path);
        }
        let wal_path = ManifestWal::path(&self.dir);
        let mut touched_wal = false;
        match self.initial_wal_len {
            None => {
                if std::fs::remove_file(&wal_path).is_ok() {
                    touched_wal = true;
                }
            }
            Some(len) => {
                if let Ok(meta) = std::fs::metadata(&wal_path)
                    && meta.len() > len
                    && let Ok(file) = std::fs::OpenOptions::new().write(true).open(&wal_path)
                {
                    let _ = file.set_len(len);
                    let _ = file.sync_data();
                    touched_wal = true;
                }
            }
        }
        if touched_wal {
            let _ = crate::utils::sync_dir(&self.dir);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity() -> CheckpointIdentity {
        CheckpointIdentity {
            bucket: "b".into(),
            prefix: "p/".into(),
            endpoint_url: Some("http://localhost:9000".into()),
            delimiter: String::new(),
            max_keys: None,
            versions: false,
            target: None,
            compare: None,
        }
    }

    fn range(start: &str, end: Option<&str>) -> ResumeRange {
        ResumeRange {
            start_after: start.into(),
            end: end.map(str::to_string),
        }
    }

    #[test]
    fn save_then_load_roundtrips() {
        let dir = tempfile::tempdir().unwrap();
        let cp = Checkpoint::new(identity(), vec![range("", Some("m")), range("q", None)]);
        cp.save(dir.path()).unwrap();
        assert!(!dir.path().join("_checkpoint.json.tmp").exists());
        let loaded = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(loaded, cp);
    }

    #[test]
    fn a_diff_checkpoint_names_its_target_and_compare_mode() {
        let diff = CheckpointIdentity {
            target: Some(CheckpointTarget {
                bucket: "r".into(),
                prefix: "q/".into(),
                endpoint_url: Some("HTTP://LOCALHOST:9000/".into()),
            }),
            compare: Some("etag".into()),
            ..identity()
        };
        let same = CheckpointIdentity {
            target: Some(CheckpointTarget {
                endpoint_url: Some("http://localhost:9000".into()),
                ..diff.target.clone().unwrap()
            }),
            ..diff.clone()
        };
        assert!(
            diff.differences(&same).is_empty(),
            "endpoints compare normalized"
        );
        let fields = |a: &CheckpointIdentity, b: &CheckpointIdentity| {
            a.differences(b)
                .into_iter()
                .map(|(f, _)| f)
                .collect::<Vec<_>>()
        };
        assert_eq!(fields(&identity(), &diff), ["target", "compare"]);
        let other = CheckpointIdentity {
            target: Some(CheckpointTarget {
                prefix: "other/".into(),
                ..diff.target.clone().unwrap()
            }),
            compare: Some("size".into()),
            ..diff.clone()
        };
        assert_eq!(fields(&diff, &other), ["target", "compare"]);

        // A list checkpoint carries neither field, as before 1.13.
        let json = serde_json::to_string(&identity()).unwrap();
        assert!(!json.contains("target") && !json.contains("compare"));
        let dir = tempfile::tempdir().unwrap();
        Checkpoint::new(diff.clone(), vec![range("p/k", None)])
            .save(dir.path())
            .unwrap();
        assert!(Checkpoint::load(dir.path(), &diff).is_ok());
        assert!(matches!(
            Checkpoint::load(dir.path(), &identity()),
            Err(CheckpointError::Mismatch(_))
        ));
    }

    #[test]
    fn load_reports_missing_and_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            Checkpoint::load(dir.path(), &identity()),
            Err(CheckpointError::Missing)
        );
        Checkpoint::new(identity(), vec![range("", None)])
            .save(dir.path())
            .unwrap();
        let mut other = identity();
        other.endpoint_url = None;
        other.max_keys = Some(2);
        match Checkpoint::load(dir.path(), &other) {
            Err(CheckpointError::Mismatch(fields)) => {
                assert_eq!(fields.len(), 2, "{fields:?}");
                assert!(
                    fields[0].starts_with("endpoint_url (checkpoint: "),
                    "{fields:?}"
                );
                assert!(fields[1].starts_with("max_keys (checkpoint: None, this run: Some(2))"));
            }
            other => panic!("{other:?}"),
        }
        // A checkpoint written before 1.13 kept credentials in the URL; it
        // still belongs to a run against the same host.
        let mut with_creds = identity();
        with_creds.endpoint_url = Some("http://user:secret@localhost:9000".into());
        assert!(with_creds.differences(&identity()).is_empty());
        // The same endpoint written differently is the same endpoint.
        let mut same = identity();
        same.endpoint_url = same.endpoint_url.map(|e| format!("{}/", e.to_uppercase()));
        assert!(Checkpoint::load(dir.path(), &same).is_ok());
    }

    #[test]
    fn load_rejects_garbage_and_foreign_schema() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(Checkpoint::path(dir.path()), "not json").unwrap();
        assert!(matches!(
            Checkpoint::load(dir.path(), &identity()),
            Err(CheckpointError::Unreadable(_))
        ));
        let mut cp = Checkpoint::new(identity(), vec![]);
        cp.schema = "other/9".into();
        std::fs::write(
            Checkpoint::path(dir.path()),
            serde_json::to_string(&cp).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            Checkpoint::load(dir.path(), &identity()),
            Err(CheckpointError::Unreadable(_))
        ));
    }

    #[test]
    fn parts_outside_the_checkpoint_are_removed_on_resume() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["part-00000.parquet", "part-00001.parquet"] {
            std::fs::write(dir.path().join(name), b"x").unwrap();
        }
        let cp = Checkpoint::new(identity(), vec![range("m", None)]).with_parts_of(dir.path());
        cp.save(dir.path()).unwrap();
        // A resume renamed its part into place and was killed before it
        // saved its checkpoint: the part's keys are still in `remaining`.
        std::fs::write(dir.path().join("part-00002.parquet"), b"x").unwrap();
        let loaded = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(loaded.remove_unaccounted_parts(dir.path()), 1);
        assert!(!dir.path().join("part-00002.parquet").exists());
        assert!(dir.path().join("part-00001.parquet").exists());
        // A checkpoint written before 1.13 has no list and removes nothing.
        std::fs::write(dir.path().join("part-00002.parquet"), b"x").unwrap();
        let old = Checkpoint::new(identity(), vec![]);
        assert_eq!(old.remove_unaccounted_parts(dir.path()), 0);
        assert!(!serde_json::to_string(&old).unwrap().contains("parts"));
    }

    #[test]
    fn remove_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        Checkpoint::remove(dir.path()).unwrap();
        Checkpoint::new(identity(), vec![])
            .with_parts_of(dir.path())
            .save(dir.path())
            .unwrap();
        assert!(ManifestWal::path(dir.path()).exists());
        Checkpoint::remove(dir.path()).unwrap();
        assert!(!Checkpoint::path(dir.path()).exists());
        assert!(!ManifestWal::path(dir.path()).exists());
    }

    #[test]
    fn wal_recovers_after_sigkill_and_ignores_torn_trailing_line() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("part-00000.parquet"), b"p0").unwrap();
        std::fs::write(dir.path().join("part-00001.parquet"), b"p1").unwrap();
        // Orphan uncommitted part and torn .tmp file from SIGKILL mid-write.
        std::fs::write(dir.path().join("part-00002.parquet"), b"orphan").unwrap();
        std::fs::write(dir.path().join(".part-00003.parquet.tmp"), b"torn").unwrap();

        ManifestWal::append_commit(
            dir.path(),
            &identity(),
            &["part-00000.parquet".into()],
            &[range("m", None)],
        )
        .unwrap();
        ManifestWal::append_commit(
            dir.path(),
            &identity(),
            &["part-00000.parquet".into(), "part-00001.parquet".into()],
            &[range("q", None)],
        )
        .unwrap();
        // Simulate SIGKILL truncating a 3rd WAL line mid-write.
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(ManifestWal::path(dir.path()))
            .unwrap();
        f.write_all(b"{\"type\":\"commit\",\"parts\":[\"part-00002")
            .unwrap();
        drop(f);

        // No `_checkpoint.json` exists, yet `Checkpoint::load` recovers commit #2.
        assert!(!Checkpoint::path(dir.path()).exists());
        let recovered = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(recovered.remaining, vec![range("q", None)]);
        assert_eq!(
            recovered.parts,
            Some(vec![
                "part-00000.parquet".into(),
                "part-00001.parquet".into()
            ])
        );

        // Unaccounted part AND torn .tmp file are cleaned up on resume.
        assert_eq!(recovered.remove_unaccounted_parts(dir.path()), 1);
        assert!(dir.path().join("part-00001.parquet").exists());
        assert!(!dir.path().join("part-00002.parquet").exists());
        assert!(!dir.path().join(".part-00003.parquet.tmp").exists());

        // Mismatched identity is still refused.
        let mut wrong = identity();
        wrong.bucket = "other".into();
        assert!(matches!(
            Checkpoint::load(dir.path(), &wrong),
            Err(CheckpointError::Mismatch(_))
        ));
    }

    #[test]
    fn newer_wal_beats_stale_checkpoint_json_and_preserves_committed_parts() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("part-00000.parquet"), b"p0").unwrap();
        // Generation 1 saved both WAL and `_checkpoint.json`.
        Checkpoint::new(identity(), vec![range("m", None)])
            .with_parts_of(dir.path())
            .with_seq(1)
            .save(dir.path())
            .unwrap();

        // Generation 2 commits part-00001 and appends to WAL, then crashes
        // before `_checkpoint.json.tmp` is renamed over `_checkpoint.json`.
        std::fs::write(dir.path().join("part-00001.parquet"), b"p1").unwrap();
        std::fs::write(Checkpoint::tmp_path(dir.path()), b"{partial").unwrap();
        ManifestWal::append_commit_with_seq(
            dir.path(),
            &identity(),
            2,
            &["part-00000.parquet".into(), "part-00001.parquet".into()],
            &[range("q", None)],
        )
        .unwrap();

        let loaded = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(loaded.seq, 2);
        assert_eq!(loaded.remaining, vec![range("q", None)]);
        assert_eq!(
            loaded.parts,
            Some(vec![
                "part-00000.parquet".into(),
                "part-00001.parquet".into(),
            ])
        );

        // `remove_unaccounted_parts` MUST NOT delete `part-00001.parquet` and
        // MUST clean up leftover `_checkpoint.json.tmp`.
        assert_eq!(loaded.remove_unaccounted_parts(dir.path()), 0);
        assert!(dir.path().join("part-00001.parquet").exists());
        assert!(!Checkpoint::tmp_path(dir.path()).exists());
    }

    #[test]
    fn corrupt_or_empty_checkpoint_json_falls_back_to_wal_and_repairs_torn_wal_on_next_save() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("part-00000.parquet"), b"p0").unwrap();
        Checkpoint::new(identity(), vec![range("m", None)])
            .with_parts_of(dir.path())
            .with_seq(1)
            .save(dir.path())
            .unwrap();

        // Simulate power loss leaving a 0-byte `_checkpoint.json` and a torn
        // trailing line in `_manifest.jsonl`.
        std::fs::write(Checkpoint::path(dir.path()), b"").unwrap();
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(ManifestWal::path(dir.path()))
            .unwrap();
        f.write_all(b"{\"type\":\"commit\",\"parts\":[\"torn")
            .unwrap();
        drop(f);

        let recovered = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(recovered.seq, 1);
        assert_eq!(recovered.remaining, vec![range("m", None)]);

        // Subsequent save truncates the torn tail before appending, so WAL
        // stays completely valid and does not fuse records.
        std::fs::write(dir.path().join("part-00001.parquet"), b"p1").unwrap();
        Checkpoint::new(identity(), vec![range("z", None)])
            .with_parts_of(dir.path())
            .with_seq(2)
            .save(dir.path())
            .unwrap();
        let wal_recovered = ManifestWal::recover(dir.path(), &identity()).unwrap();
        assert_eq!(wal_recovered.seq, 2);
        assert_eq!(wal_recovered.remaining, vec![range("z", None)]);

        // `Checkpoint::remove` also removes leftover `_checkpoint.json.tmp`.
        std::fs::write(Checkpoint::tmp_path(dir.path()), b"leftover").unwrap();
        Checkpoint::remove(dir.path()).unwrap();
        assert!(!Checkpoint::tmp_path(dir.path()).exists());
    }

    #[test]
    fn load_rejects_v1_checkpoint_schema_to_prevent_mixed_parquet_columns() {
        let dir = tempfile::tempdir().unwrap();
        let mut cp = Checkpoint::new(identity(), vec![range("m", None)]);
        cp.schema = "s3tl.checkpoint/1".into();
        std::fs::write(
            Checkpoint::path(dir.path()),
            serde_json::to_string(&cp).unwrap(),
        )
        .unwrap();
        match Checkpoint::load(dir.path(), &identity()) {
            Err(CheckpointError::Unreadable(msg)) => {
                assert!(msg.contains("s3tl.checkpoint/1"), "{msg}");
            }
            other => panic!("expected Unreadable for v1 checkpoint, got {other:?}"),
        }
    }

    #[test]
    fn list_wal_tracker_preserves_exact_partition_across_splits_and_flushes() {
        let mut tracker = ListWalTracker::default();
        tracker.init_hints([(0, String::new(), None)]);

        // Start root segment 0 over ("", None).
        tracker.start_segment(0, true, String::new(), None);
        let empty_flush = std::collections::HashMap::new();
        assert_eq!(
            tracker.advance_durable_and_remaining(&empty_flush),
            vec![range("", None)]
        );

        // Multi-way split: 0 -> ("", Some("m")], child 1 -> ("m", Some("t")], child 2 -> ("t", None).
        tracker.link_children(&[
            (1, 0, "m".into(), Some("t".into())),
            (2, 0, "t".into(), None),
        ]);
        assert_eq!(
            tracker.advance_durable_and_remaining(&empty_flush),
            vec![
                range("", Some("m")),
                range("m", Some("t")),
                range("t", None),
            ]
        );

        // Start child 1 and flush keys up to "e" in segment 0.
        tracker.start_segment(1, false, "m".into(), Some("t".into()));
        let mut flushed = std::collections::HashMap::new();
        flushed.insert(0u32, "e".to_string());
        assert_eq!(
            tracker.advance_durable_and_remaining(&flushed),
            vec![
                range("e", Some("m")),
                range("m", Some("t")),
                range("t", None),
            ]
        );

        // Segment 0 finishes listing up to "k", BEFORE Worker 0 flushes "k".
        // Worker 1 commits "p" from segment 1; segment 0 MUST stay in remaining as ("e", Some("m")].
        tracker.finish_segment(0, Some("k".into()));
        let mut w1_flush = std::collections::HashMap::new();
        w1_flush.insert(1u32, "p".to_string());
        assert_eq!(
            tracker.advance_durable_and_remaining(&w1_flush),
            vec![
                range("e", Some("m")),
                range("p", Some("t")),
                range("t", None),
            ]
        );

        // Now Worker 0 flushes "k": segment 0 is completely durable and pruned!
        let mut w0_flush = std::collections::HashMap::new();
        w0_flush.insert(0u32, "k".to_string());
        assert_eq!(
            tracker.advance_durable_and_remaining(&w0_flush),
            vec![range("p", Some("t")), range("t", None)]
        );

        // Segment 2 starts and finishes with ZERO rows (sent_cursor = Some("t") == start):
        // pruned immediately on next commit.
        tracker.start_segment(2, false, "t".into(), None);
        tracker.finish_segment(2, Some("t".into()));
        assert_eq!(
            tracker.advance_durable_and_remaining(&empty_flush),
            vec![range("p", Some("t"))]
        );
    }

    #[test]
    fn wal_committer_publishes_incrementally_and_rolls_back_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalCommitter::new(dir.path().to_path_buf(), identity(), 0, 0, Vec::new(), 10);
        let p0 = wal.alloc_part_index();
        assert_eq!(p0, 0);
        std::fs::write(crate::data_map::tmp_part_path(dir.path(), p0), b"parquet0").unwrap();
        wal.publish_diff_part_and_commit(p0, "k0010").unwrap();

        assert!(dir.path().join("part-00000.parquet").exists());
        assert!(!crate::data_map::tmp_part_path(dir.path(), p0).exists());
        let recovered = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(recovered.seq, 1);
        assert_eq!(recovered.parts, Some(vec!["part-00000.parquet".into()]));
        assert_eq!(recovered.remaining, vec![range("k0010", None)]);

        // Rollback removes mid-run parts and WAL on a fresh run.
        wal.rollback();
        assert!(!dir.path().join("part-00000.parquet").exists());
        assert!(!ManifestWal::path(dir.path()).exists());
    }

    #[test]
    fn wal_committer_rollback_restores_wal_even_with_zero_midrun_commits() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalCommitter::new(dir.path().to_path_buf(), identity(), 0, 0, Vec::new(), 100);
        // Simulate a WAL entry appended outside mid-run rotation (e.g. final commit attempt).
        ManifestWal::append_commit_with_seq(
            dir.path(),
            &identity(),
            1,
            &["part-00000.parquet".into()],
            &[range("k", None)],
        )
        .unwrap();
        assert!(ManifestWal::path(dir.path()).exists());
        // Even though `published_this_run` is empty, rollback must restore WAL to initial state.
        wal.rollback();
        assert!(!ManifestWal::path(dir.path()).exists());
    }

    #[test]
    fn checkpoint_save_rolls_back_wal_when_checkpoint_write_fails() {
        let dir = tempfile::tempdir().unwrap();
        // Seed a valid initial checkpoint (seq 1).
        let mut cp1 = Checkpoint::new(identity(), vec![range("a", None)]).with_seq(1);
        cp1.parts = Some(vec!["part-00000.parquet".into()]);
        cp1.save(dir.path()).unwrap();
        let wal_before = std::fs::read(ManifestWal::path(dir.path())).unwrap();

        // Block `_checkpoint.json.tmp` creation by placing a directory at that path.
        let tmp_path = dir.path().join("_checkpoint.json.tmp");
        std::fs::create_dir(&tmp_path).unwrap();

        let mut cp2 = Checkpoint::new(identity(), vec![range("m", None)]).with_seq(2);
        cp2.parts = Some(vec![
            "part-00000.parquet".into(),
            "part-00001.parquet".into(),
        ]);
        assert!(cp2.save(dir.path()).is_err());
        let _ = std::fs::remove_dir(&tmp_path);

        // `_manifest.jsonl` must have been rolled back to its exact pre-save state so
        // seq 2 does not leak into WAL and shadow seq 1 on `--resume`.
        let wal_after = std::fs::read(ManifestWal::path(dir.path())).unwrap();
        assert_eq!(wal_after, wal_before);
        let loaded = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(loaded.seq, 1);
    }
}
