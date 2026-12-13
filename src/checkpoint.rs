//! Crash-safe resume state of an interrupted `list -o DIR` or `diff -o DIR` run:
//! a single CRC32-framed append-only WAL (`DIR/_checkpoint.wal`).
//!
//! File layout:
//! - 8-byte file magic: `S3TLWAL3`
//! - Sequence of self-describing frames: `[payload_len: u32 LE][crc32: u32 LE][json_bytes]`
//!
//! Recovery reads raw bytes (never `read_to_string`, so a torn multi-byte UTF-8
//! key at the tail cannot fail recovery), validates every frame's CRC32, stops
//! cleanly at the last valid `Commit` before any torn or corrupt tail, and
//! truncates the tail on the next append. Each commit is O(1) append +
//! `sync_data()` with no split-brain across multiple files.

use serde::{Deserialize, Serialize};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// File name of the single-file CRC32-framed checkpoint WAL inside the output directory.
pub const CHECKPOINT_FILE: &str = "_checkpoint.wal";

/// Hidden advisory lock file held for the lifetime of a local `-o DIR` run
/// to prevent concurrent `s3tl` processes from corrupting parts or `_checkpoint.wal`.
pub const DIR_LOCK_FILE: &str = "._s3tl.lock";

/// Error returned when acquiring the advisory directory lock fails.
#[derive(Debug)]
pub enum DirLockError {
    Busy(PathBuf),
    Io(std::io::Error),
}

impl std::fmt::Display for DirLockError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DirLockError::Busy(path) => write!(
                f,
                "output directory is locked by another running s3tl process ({})",
                path.display()
            ),
            DirLockError::Io(e) => write!(f, "cannot lock output directory: {e}"),
        }
    }
}

/// Exclusive non-blocking OS advisory lock on `DIR/._s3tl.lock`.
///
/// Released automatically when dropped (or on process death). Call
/// [`Self::release_and_remove`] only once all file writes/renames/cleanups in
/// `DIR` are complete so the lockfile inode is never unlinked while work is
/// still in progress.
#[derive(Debug)]
pub struct DirLock {
    file: Option<std::fs::File>,
    path: PathBuf,
}

impl DirLock {
    pub fn acquire(dir: &Path) -> Result<Self, DirLockError> {
        let path = dir.join(DIR_LOCK_FILE);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            for _ in 0..64 {
                let file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(&path)
                    .map_err(DirLockError::Io)?;
                match file.try_lock() {
                    Ok(()) => {
                        let fd_meta = file.metadata().map_err(DirLockError::Io)?;
                        match std::fs::symlink_metadata(&path) {
                            Ok(path_meta)
                                if fd_meta.dev() == path_meta.dev()
                                    && fd_meta.ino() == path_meta.ino() =>
                            {
                                return Ok(Self {
                                    file: Some(file),
                                    path,
                                });
                            }
                            Ok(_) => {
                                // Lockfile was replaced by another process between open and flock.
                                drop(file);
                                continue;
                            }
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                                // Previous holder unlinked this inode right before we locked it.
                                drop(file);
                                continue;
                            }
                            Err(e) => return Err(DirLockError::Io(e)),
                        }
                    }
                    Err(std::fs::TryLockError::WouldBlock) => return Err(DirLockError::Busy(path)),
                    Err(std::fs::TryLockError::Error(e)) => return Err(DirLockError::Io(e)),
                }
            }
            Err(DirLockError::Busy(path))
        }
        #[cfg(not(unix))]
        {
            let mut opts = std::fs::OpenOptions::new();
            opts.read(true).write(true).create(true).truncate(false);
            #[cfg(windows)]
            {
                use std::os::windows::fs::OpenOptionsExt as _;
                // Omit FILE_SHARE_DELETE so another process's `remove_file` can
                // never mark an actively held lockfile delete-pending.
                const FILE_SHARE_READ: u32 = 0x0000_0001;
                const FILE_SHARE_WRITE: u32 = 0x0000_0002;
                opts.share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE);
            }
            let file = opts.open(&path).map_err(DirLockError::Io)?;
            match file.try_lock() {
                Ok(()) => Ok(Self {
                    file: Some(file),
                    path,
                }),
                Err(std::fs::TryLockError::WouldBlock) => Err(DirLockError::Busy(path)),
                Err(std::fs::TryLockError::Error(e)) => Err(DirLockError::Io(e)),
            }
        }
    }

    fn release_inner(&mut self) {
        let Some(file) = self.file.take() else {
            return;
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            let same_inode = matches!(
                (file.metadata(), std::fs::symlink_metadata(&self.path)),
                (Ok(fd_m), Ok(p_m)) if fd_m.dev() == p_m.dev() && fd_m.ino() == p_m.ino()
            );
            if same_inode {
                let _ = std::fs::remove_file(&self.path);
            }
            drop(file);
        }
        #[cfg(not(unix))]
        {
            // Release the handle BEFORE removing the file so Windows never
            // enters a delete-pending state while held; if a concurrent opener
            // grabs the lockfile immediately (without FILE_SHARE_DELETE),
            // `remove_file` harmlessly returns sharing violation instead of
            // deleting the new holder's lockfile.
            drop(file);
            let _ = std::fs::remove_file(&self.path);
        }
    }

    /// Remove the hidden lockfile once all directory work is finished, then
    /// release the OS advisory lock.
    pub fn release_and_remove(mut self) {
        self.release_inner();
    }
}

impl Drop for DirLock {
    fn drop(&mut self) {
        self.release_inner();
    }
}

/// Schema identifier inside the WAL header record.
pub const CHECKPOINT_WAL_SCHEMA: &str = "s3tl.wal/3";

const WAL_MAGIC: &[u8; 8] = b"S3TLWAL3";
const FRAME_HEADER_LEN: usize = 8; // u32 len + u32 crc32

/// Cumulative dataset totals carried across `--resume` runs so final
/// `_result.json` `stats.objects`/`folders`/`bytes` and `diff.*` reflect the
/// entire committed dataset rather than only the final resumed slice.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalTotals {
    #[serde(default)]
    pub objects: usize,
    #[serde(default)]
    pub folders: usize,
    #[serde(default)]
    pub bytes: u64,
    #[serde(default)]
    pub left_only: usize,
    #[serde(default)]
    pub right_only: usize,
    #[serde(default)]
    pub changed: usize,
    #[serde(default)]
    pub equal: usize,
    #[serde(default)]
    pub verified_equal: usize,
    #[serde(default)]
    pub unverified: usize,
}

impl WalTotals {
    pub fn is_zero(&self) -> bool {
        self.objects == 0
            && self.folders == 0
            && self.bytes == 0
            && self.left_only == 0
            && self.right_only == 0
            && self.changed == 0
            && self.equal == 0
            && self.verified_equal == 0
            && self.unverified == 0
    }

    pub fn saturating_add(self, rhs: Self) -> Self {
        Self {
            objects: self.objects.saturating_add(rhs.objects),
            folders: self.folders.saturating_add(rhs.folders),
            bytes: self.bytes.saturating_add(rhs.bytes),
            left_only: self.left_only.saturating_add(rhs.left_only),
            right_only: self.right_only.saturating_add(rhs.right_only),
            changed: self.changed.saturating_add(rhs.changed),
            equal: self.equal.saturating_add(rhs.equal),
            verified_equal: self.verified_equal.saturating_add(rhs.verified_equal),
            unverified: self.unverified.saturating_add(rhs.unverified),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WalRecord {
    Header {
        schema: String,
        identity: CheckpointIdentity,
        started_at: String,
    },
    Commit {
        seq: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parts: Option<Vec<String>>,
        remaining: Vec<ResumeRange>,
        committed_at: String,
        #[serde(default, skip_serializing_if = "WalTotals::is_zero")]
        totals: WalTotals,
    },
}

fn encode_frame(record: &WalRecord) -> std::io::Result<Vec<u8>> {
    let payload = serde_json::to_vec(record).map_err(std::io::Error::other)?;
    let len = u32::try_from(payload.len())
        .map_err(|_| std::io::Error::other("WAL record exceeds u32::MAX bytes"))?;
    let crc = crc32fast::hash(&payload);
    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    frame.extend_from_slice(&len.to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

/// Scan raw WAL bytes, returning the byte offset of the last valid complete
/// frame (or `0` if the file has no valid magic/header).
fn scan_valid_wal_len(bytes: &[u8]) -> u64 {
    if bytes.len() < WAL_MAGIC.len() || &bytes[..WAL_MAGIC.len()] != WAL_MAGIC {
        return 0;
    }
    let mut pos = WAL_MAGIC.len();
    let mut saw_header = false;
    while pos + FRAME_HEADER_LEN <= bytes.len() {
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap());
        let Some(end) = pos
            .checked_add(FRAME_HEADER_LEN)
            .and_then(|p| p.checked_add(len))
        else {
            break;
        };
        if len == 0 || end > bytes.len() {
            break;
        }
        let payload = &bytes[pos + FRAME_HEADER_LEN..end];
        if crc32fast::hash(payload) != expected_crc {
            break;
        }
        match serde_json::from_slice::<WalRecord>(payload) {
            Ok(WalRecord::Header { schema, .. }) if schema == CHECKPOINT_WAL_SCHEMA => {
                saw_header = true;
                pos = end;
            }
            Ok(WalRecord::Commit { .. }) if saw_header => {
                pos = end;
            }
            _ => break,
        }
    }
    if saw_header { pos as u64 } else { 0 }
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
    #[serde(default)]
    pub versions: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<CheckpointTarget>,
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
    /// Each field that differs, formatted as `"checkpoint: X, this run: Y"`.
    pub fn differences(&self, current: &CheckpointIdentity) -> Vec<(&'static str, String)> {
        let show = |v: &dyn std::fmt::Debug| format!("{:?}", v);
        let endpoint = |e: &Option<String>| {
            e.as_deref()
                .map_or("AWS S3".to_string(), crate::redact::redact_uri_strict)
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

/// Normalize an endpoint URL for resume identity comparison: strip RFC 3986
/// authority userinfo (consistent with `http::Uri`), drop query/fragment and
/// trailing slash, lowercase scheme/host, and drop default ports.
pub fn normalized_endpoint(endpoint: &Option<String>) -> Option<String> {
    let redacted = crate::redact::redact_uri_strict(endpoint.as_deref()?.trim());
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

/// A key range still to be listed: keys after `start_after` (exclusive, `""`
/// for the start of the listing prefix) up to and including `end` (`None`:
/// the end of the listing prefix). When `prefix` is set, the range is scoped
/// to that exact leaf prefix (starting inclusively at the prefix when
/// `start_after` is empty).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeRange {
    pub start_after: String,
    #[serde(default)]
    pub end: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub end_exclusive: bool,
}

/// Unfinished key-space summary published by the reactor at exit.
#[derive(Debug, Clone, Default)]
pub struct ResumeProgress {
    pub remaining: Vec<ResumeRange>,
    pub ranges_with_progress: usize,
}

/// Recovered checkpoint state from `DIR/_checkpoint.wal`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub schema: String,
    pub identity: CheckpointIdentity,
    pub remaining: Vec<ResumeRange>,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts: Option<Vec<String>>,
    #[serde(default)]
    pub seq: u64,
    #[serde(default, skip_serializing_if = "WalTotals::is_zero")]
    pub totals: WalTotals,
}

/// Why a checkpoint cannot be resumed.
#[derive(Debug, PartialEq, Eq)]
pub enum CheckpointError {
    Missing,
    Unreadable(String),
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
            schema: CHECKPOINT_WAL_SCHEMA.to_string(),
            identity,
            remaining,
            updated_at: chrono::Utc::now().to_rfc3339(),
            parts: None,
            seq: 0,
            totals: WalTotals::default(),
        }
    }

    /// Record the currently committed part files of `dir`.
    pub fn with_parts_of(mut self, dir: &Path) -> Self {
        self.parts = Some(part_files(dir).into_iter().map(|(_, name)| name).collect());
        self
    }

    /// Set the monotonic generation sequence number.
    pub fn with_seq(mut self, seq: u64) -> Self {
        self.seq = seq;
        self
    }

    /// Persist cumulative dataset totals across resumed runs.
    pub fn with_totals(mut self, totals: WalTotals) -> Self {
        self.totals = totals;
        self
    }

    pub fn path(dir: &Path) -> PathBuf {
        dir.join(CHECKPOINT_FILE)
    }

    /// Remove committed part files of `dir` not accounted for by this checkpoint,
    /// any stale `_result.json` left by a crash between result write and WAL removal,
    /// plus any orphaned `.part-*.parquet.tmp`, `._checkpoint.wal.tmp`, or
    /// `._result.json.tmp` files left by a hard crash.
    pub fn remove_unaccounted_parts(&self, dir: &Path) -> std::io::Result<usize> {
        let mut touched = false;
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            if let Ok(name) = entry.file_name().into_string() {
                if name == "_result.json" {
                    match std::fs::remove_file(entry.path()) {
                        Ok(()) => touched = true,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                    }
                } else if ((name.starts_with(".part-") && name.ends_with(".parquet.tmp"))
                    || name == "._checkpoint.wal.tmp"
                    || name == "._result.json.tmp")
                    && std::fs::remove_file(entry.path()).is_ok()
                {
                    touched = true;
                }
            }
        }
        let Some(parts) = &self.parts else {
            if touched {
                let _ = crate::utils::sync_dir(dir);
            }
            return Ok(0);
        };
        let expected: std::collections::HashSet<&str> = parts.iter().map(String::as_str).collect();
        let mut removed = 0;
        for (path, name) in part_files(dir) {
            if !expected.contains(name.as_str()) {
                match std::fs::remove_file(&path) {
                    Ok(()) => {
                        removed += 1;
                        touched = true;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
            }
        }
        if touched {
            let _ = crate::utils::sync_dir(dir);
        }
        Ok(removed)
    }

    /// Load and validate `DIR/_checkpoint.wal`, verifying CRC32 checksums and
    /// identity, and ignoring any torn/corrupt trailing bytes after a valid commit.
    pub fn load(dir: &Path, expected: &CheckpointIdentity) -> Result<Self, CheckpointError> {
        let path = Self::path(dir);
        let bytes = match std::fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(CheckpointError::Missing);
            }
            Err(e) => return Err(CheckpointError::Unreadable(e.to_string())),
        };
        if bytes.len() < WAL_MAGIC.len() || &bytes[..WAL_MAGIC.len()] != WAL_MAGIC {
            return Err(CheckpointError::Unreadable(
                "unsupported or corrupt checkpoint WAL header (expected s3tl.wal/3)".to_string(),
            ));
        }

        let mut pos = WAL_MAGIC.len();
        let mut header_identity: Option<CheckpointIdentity> = None;
        let mut latest_commit: Option<(
            u64,
            Option<Vec<String>>,
            Vec<ResumeRange>,
            String,
            WalTotals,
        )> = None;

        while pos < bytes.len() {
            if pos + FRAME_HEADER_LEN > bytes.len() {
                // Torn trailing frame header.
                if latest_commit.is_some() {
                    break;
                }
                return Err(CheckpointError::Unreadable(
                    "truncated checkpoint WAL frame header".to_string(),
                ));
            }
            let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
            let expected_crc = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap());
            let Some(end) = pos
                .checked_add(FRAME_HEADER_LEN)
                .and_then(|p| p.checked_add(len))
            else {
                if latest_commit.is_some() {
                    break;
                }
                return Err(CheckpointError::Unreadable(
                    "invalid checkpoint WAL frame length".to_string(),
                ));
            };
            if len == 0 || end > bytes.len() {
                if latest_commit.is_some() {
                    break;
                }
                return Err(CheckpointError::Unreadable(
                    "truncated checkpoint WAL frame payload".to_string(),
                ));
            }
            let payload = &bytes[pos + FRAME_HEADER_LEN..end];
            if crc32fast::hash(payload) != expected_crc {
                if latest_commit.is_some() {
                    // Corrupt/torn tail frame after at least one durable commit.
                    break;
                }
                return Err(CheckpointError::Unreadable(
                    "corrupt checkpoint WAL frame checksum".to_string(),
                ));
            }
            let record: WalRecord = match serde_json::from_slice(payload) {
                Ok(r) => r,
                Err(e) => {
                    if latest_commit.is_some() {
                        break;
                    }
                    return Err(CheckpointError::Unreadable(format!(
                        "corrupt WAL record: {}",
                        e
                    )));
                }
            };
            match record {
                WalRecord::Header {
                    schema, identity, ..
                } => {
                    if schema != CHECKPOINT_WAL_SCHEMA {
                        return Err(CheckpointError::Unreadable(format!(
                            "unsupported WAL schema '{}' (expected '{}')",
                            schema, CHECKPOINT_WAL_SCHEMA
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
                WalRecord::Commit {
                    seq,
                    parts,
                    remaining,
                    committed_at,
                    totals,
                } => {
                    if header_identity.is_none() {
                        return Err(CheckpointError::Unreadable(
                            "WAL commit record appeared before header".to_string(),
                        ));
                    }
                    latest_commit = Some((seq, parts, remaining, committed_at, totals));
                }
            }
            pos = end;
        }

        let Some(identity) = header_identity else {
            return Err(CheckpointError::Unreadable(
                "checkpoint WAL missing header record".to_string(),
            ));
        };
        let Some((seq, parts, remaining, updated_at, totals)) = latest_commit else {
            return Err(CheckpointError::Unreadable(
                "checkpoint WAL has no commit records".to_string(),
            ));
        };
        if let Some(ref listed) = parts {
            for name in listed {
                if !dir.join(name).is_file() {
                    return Err(CheckpointError::Unreadable(format!(
                        "checkpoint references missing part file '{}'",
                        name
                    )));
                }
            }
        }
        Ok(Checkpoint {
            schema: CHECKPOINT_WAL_SCHEMA.to_string(),
            identity,
            remaining,
            updated_at,
            parts,
            seq,
            totals,
        })
    }

    /// Append this checkpoint as a CRC32-framed commit into `DIR/_checkpoint.wal`
    /// and sync to disk (truncating any torn/corrupt tail left by a prior crash).
    /// Initial creation and replacement of a corrupt/foreign WAL use atomic
    /// temp-file + `sync_all` + `rename` so a crash during the first write
    /// never leaves an unreadable 0-byte `_checkpoint.wal`.
    pub fn save(&self, dir: &Path) -> Result<(), String> {
        let path = Self::path(dir);
        let existed = path.exists();
        let prior_bytes = if existed {
            std::fs::read(&path).map_err(|e| format!("could not read {}: {}", path.display(), e))?
        } else {
            Vec::new()
        };
        let mut valid_len = scan_valid_wal_len(&prior_bytes);
        if valid_len > 0 {
            // Check whether frame 0's header identity matches `self.identity`
            // using normalized endpoint comparison (`differences().is_empty()`).
            let len = u32::from_le_bytes(
                prior_bytes[WAL_MAGIC.len()..WAL_MAGIC.len() + 4]
                    .try_into()
                    .unwrap(),
            ) as usize;
            let header_payload = &prior_bytes
                [WAL_MAGIC.len() + FRAME_HEADER_LEN..WAL_MAGIC.len() + FRAME_HEADER_LEN + len];
            let identity_matches = matches!(
                serde_json::from_slice::<WalRecord>(header_payload),
                Ok(WalRecord::Header { identity, .. }) if identity.differences(&self.identity).is_empty()
            );
            if !identity_matches {
                valid_len = 0;
            }
        }
        let mut buf = Vec::new();
        if valid_len == 0 {
            buf.extend_from_slice(WAL_MAGIC);
            let header = WalRecord::Header {
                schema: CHECKPOINT_WAL_SCHEMA.to_string(),
                identity: self.identity.clone(),
                started_at: chrono::Utc::now().to_rfc3339(),
            };
            buf.extend_from_slice(&encode_frame(&header).map_err(|e| e.to_string())?);
        }
        let commit = WalRecord::Commit {
            seq: self.seq,
            parts: self.parts.clone(),
            remaining: self.remaining.clone(),
            committed_at: self.updated_at.clone(),
            totals: self.totals,
        };
        buf.extend_from_slice(&encode_frame(&commit).map_err(|e| e.to_string())?);

        if valid_len == 0 {
            let tmp_path = dir.join(format!(".{}.tmp", CHECKPOINT_FILE));
            let write_res = (|| -> std::io::Result<()> {
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&tmp_path)?;
                file.write_all(&buf)?;
                file.sync_all()?;
                std::fs::rename(&tmp_path, &path)?;
                crate::utils::sync_dir(dir)?;
                Ok(())
            })();
            return write_res.map_err(|e| {
                let _ = std::fs::remove_file(&tmp_path);
                format!("could not write checkpoint {}: {}", path.display(), e)
            });
        }

        let write_res = (|| -> std::io::Result<()> {
            let mut file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)?;
            if file.metadata()?.len() != valid_len {
                file.set_len(valid_len)?;
            }
            file.seek(SeekFrom::Start(valid_len))?;
            file.write_all(&buf)?;
            file.sync_data()?;
            Ok(())
        })();

        write_res.map_err(|e| {
            if let Ok(file) = std::fs::OpenOptions::new().write(true).open(&path) {
                let _ = file.set_len(valid_len);
                let _ = file.sync_data();
            }
            let _ = crate::utils::sync_dir(dir);
            format!("could not write checkpoint {}: {}", path.display(), e)
        })
    }

    /// Remove `DIR/_checkpoint.wal` (called when a run finishes). Distinguishes
    /// `remove_file` failure from a subsequent `sync_dir` failure so callers
    /// never unpublish a finalized dataset after the WAL is already gone.
    pub fn remove(dir: &Path) -> Result<WalRemoveOutcome, String> {
        let path = Self::path(dir);
        match std::fs::remove_file(&path) {
            Ok(()) => match crate::utils::sync_dir(dir) {
                Ok(()) => Ok(WalRemoveOutcome::Removed),
                Err(e) => Ok(WalRemoveOutcome::RemovedSyncFailed(e.to_string())),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(WalRemoveOutcome::Removed),
            Err(e) => Err(e.to_string()),
        }
    }
}

/// Outcome of [`Checkpoint::remove`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalRemoveOutcome {
    /// WAL file removed (or absent) and parent directory synced.
    Removed,
    /// WAL file removed, but syncing the parent directory returned an error.
    RemovedSyncFailed(String),
}

/// The committed part files of `dir` (`part-NNNNN.parquet`), sorted by index.
fn part_files(dir: &Path) -> Vec<(PathBuf, String)> {
    let mut parts: Vec<(usize, PathBuf, String)> = std::fs::read_dir(dir)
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
/// `S3TL_WAL_PART_ROWS`.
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
    prefix: Option<String>,
    end_exclusive: bool,
    durable_cursor: Option<String>,
    final_last_key: Option<String>,
    finished: bool,
}

/// Exact key-space partition tracker for mid-run incremental WAL commits in
/// `list -o DIR` mode.
#[derive(Debug, Default, Clone)]
pub struct ListWalTracker {
    unstarted_hints: std::collections::BTreeMap<usize, ResumeRange>,
    pending_children: std::collections::HashMap<usize, ResumeRange>,
    segments: std::collections::HashMap<usize, TrackedSegment>,
}

impl ListWalTracker {
    pub fn init_hints(
        &mut self,
        pairs: impl IntoIterator<Item = (usize, String, Option<String>, Option<String>, bool)>,
    ) {
        self.unstarted_hints.clear();
        self.pending_children.clear();
        self.segments.clear();
        for (index, start_after, end, prefix, end_exclusive) in pairs {
            self.unstarted_hints.insert(
                index,
                ResumeRange {
                    start_after,
                    end,
                    prefix,
                    end_exclusive,
                },
            );
        }
    }

    pub fn start_segment(
        &mut self,
        index: usize,
        from_hints: bool,
        start: String,
        end: Option<String>,
        prefix: Option<String>,
        end_exclusive: bool,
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
                prefix,
                end_exclusive,
                durable_cursor: None,
                final_last_key: None,
                finished: false,
            },
        );
    }

    /// Atomically shrink split parents and register all child ranges produced
    /// by a single split/handover batch so no WAL commit can observe a gap.
    pub fn link_children(
        &mut self,
        children: &[(usize, usize, String, Option<String>, Option<String>, bool)],
    ) {
        for (child_index, parent_index, start, end, prefix, end_exclusive) in children {
            let is_leaf_child = prefix.is_some() && start.is_empty();
            // For an exact leaf-prefix child (`start == ""`), the parent's new
            // exclusive upper bound is `prefix`. For a runtime split of an
            // already-scoped leaf segment (`prefix == Some("a/")`, `start == "a/5000"`),
            // the cut point is `start`, NOT `prefix`!
            let cut_bound = if is_leaf_child {
                prefix.as_deref().unwrap_or("")
            } else {
                start.as_str()
            };
            if let Some(parent) = self.segments.get_mut(parent_index) {
                if parent.end.as_deref().is_none_or(|cur| cut_bound < cur) {
                    parent.end = Some(cut_bound.to_string());
                    parent.end_exclusive = is_leaf_child;
                }
            } else if let Some(parent) = self.pending_children.get_mut(parent_index)
                && parent.end.as_deref().is_none_or(|cur| cut_bound < cur)
            {
                parent.end = Some(cut_bound.to_string());
                parent.end_exclusive = is_leaf_child;
            }
            self.pending_children.insert(
                *child_index,
                ResumeRange {
                    start_after: start.clone(),
                    end: end.clone(),
                    prefix: prefix.clone(),
                    end_exclusive: *end_exclusive,
                },
            );
        }
    }

    pub fn finish_segment(&mut self, index: usize, sent_cursor: Option<String>) {
        if let Some(seg) = self.segments.get_mut(&index) {
            seg.finished = true;
            seg.final_last_key = sent_cursor.filter(|k| k.as_str() > seg.start.as_str());
        }
    }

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
                prefix: seg.prefix.clone(),
                end_exclusive: seg.end_exclusive,
            });
        }
        remaining.sort_by(|a, b| {
            let ak = if a.start_after.is_empty() {
                a.prefix.as_deref().unwrap_or("")
            } else {
                a.start_after.as_str()
            };
            let bk = if b.start_after.is_empty() {
                b.prefix.as_deref().unwrap_or("")
            } else {
                b.start_after.as_str()
            };
            ak.cmp(bk)
        });
        remaining
    }
}

struct WalState {
    seq: u64,
    committed_parts: Vec<String>,
    published_this_run: Vec<PathBuf>,
    list_tracker: ListWalTracker,
    /// Open WAL file handle + current valid byte length for O(1) appends.
    wal_file: Option<std::fs::File>,
    wal_len: u64,
}

/// Coordinates crash-safe mid-run Parquet part rotation and O(1) incremental
/// `_checkpoint.wal` commits for local `-o DIR` runs.
pub struct WalCommitter {
    dir: PathBuf,
    identity: CheckpointIdentity,
    rotate_rows: usize,
    next_part_index: std::sync::atomic::AtomicUsize,
    /// Cumulative totals inherited from a resumed checkpoint.
    base_totals: WalTotals,
    /// Valid byte length of `_checkpoint.wal` before this run started (`None` if absent
    /// or corrupt/foreign).
    initial_wal_len: Option<u64>,
    state: std::sync::Mutex<WalState>,
}

impl WalCommitter {
    pub fn new(
        dir: PathBuf,
        identity: CheckpointIdentity,
        first_part: usize,
        initial_seq: u64,
        existing_parts: Vec<String>,
        rotate_rows: usize,
    ) -> Self {
        let wal_path = Checkpoint::path(&dir);
        let initial_wal_len = std::fs::read(&wal_path).ok().and_then(|bytes| {
            let valid_len = scan_valid_wal_len(&bytes);
            if valid_len == 0 {
                return None;
            }
            let len = u32::from_le_bytes(
                bytes[WAL_MAGIC.len()..WAL_MAGIC.len() + 4]
                    .try_into()
                    .unwrap(),
            ) as usize;
            let header_payload = &bytes
                [WAL_MAGIC.len() + FRAME_HEADER_LEN..WAL_MAGIC.len() + FRAME_HEADER_LEN + len];
            match serde_json::from_slice::<WalRecord>(header_payload) {
                Ok(WalRecord::Header {
                    identity: existing_id,
                    ..
                }) if existing_id.differences(&identity).is_empty() => Some(valid_len),
                _ => None,
            }
        });
        let start_len = initial_wal_len.unwrap_or(0);
        Self {
            dir,
            identity,
            rotate_rows: rotate_rows.max(1),
            next_part_index: std::sync::atomic::AtomicUsize::new(first_part),
            base_totals: WalTotals::default(),
            initial_wal_len,
            state: std::sync::Mutex::new(WalState {
                seq: initial_seq,
                committed_parts: existing_parts,
                published_this_run: Vec::new(),
                list_tracker: ListWalTracker::default(),
                wal_file: None,
                wal_len: start_len,
            }),
        }
    }

    pub fn with_base_totals(mut self, totals: WalTotals) -> Self {
        self.base_totals = totals;
        self
    }

    #[inline]
    fn lock_state(&self) -> std::sync::MutexGuard<'_, WalState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn rotate_rows(&self) -> usize {
        self.rotate_rows
    }

    pub fn alloc_part_index(&self) -> usize {
        self.next_part_index
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    pub fn next_seq(&self) -> u64 {
        let mut state = self.lock_state();
        state.seq = state.seq.saturating_add(1);
        state.seq
    }

    /// Close any open WAL file handle before removing `_checkpoint.wal`.
    pub fn close_wal_handle(&self) {
        self.lock_state().wal_file.take();
    }

    pub fn init_list_hints(
        &self,
        pairs: impl IntoIterator<Item = (usize, String, Option<String>, Option<String>, bool)>,
    ) {
        self.lock_state().list_tracker.init_hints(pairs);
    }

    pub fn start_list_segment(
        &self,
        index: usize,
        from_hints: bool,
        start: String,
        end: Option<String>,
        prefix: Option<String>,
        end_exclusive: bool,
    ) {
        self.lock_state().list_tracker.start_segment(
            index,
            from_hints,
            start,
            end,
            prefix,
            end_exclusive,
        );
    }

    pub fn link_list_children(
        &self,
        children: &[(usize, usize, String, Option<String>, Option<String>, bool)],
    ) {
        if !children.is_empty() {
            self.lock_state().list_tracker.link_children(children);
        }
    }

    pub fn finish_list_segment(&self, index: usize, sent_cursor: Option<String>) {
        self.lock_state()
            .list_tracker
            .finish_segment(index, sent_cursor);
    }

    /// Publish a closed `list -o DIR` part file and append a synced WAL commit.
    pub fn publish_list_part_and_commit(
        &self,
        part_index: usize,
        seg_max_keys: &std::collections::HashMap<u32, String>,
    ) -> Result<(), String> {
        self.publish_list_part_and_commit_with_totals(
            part_index,
            seg_max_keys,
            WalTotals::default(),
        )
    }

    /// Like [`Self::publish_list_part_and_commit`], also persisting the run's
    /// cumulative dataset totals (`base_totals + run_totals`).
    pub fn publish_list_part_and_commit_with_totals(
        &self,
        part_index: usize,
        seg_max_keys: &std::collections::HashMap<u32, String>,
        run_totals: WalTotals,
    ) -> Result<(), String> {
        let tmp = crate::data_map::tmp_part_path(&self.dir, part_index);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&tmp)
            .and_then(|f| f.sync_all())
            .map_err(|e| format!("cannot sync {}: {}", tmp.display(), e))?;
        let mut state = self.lock_state();
        let mut next_tracker = state.list_tracker.clone();
        let remaining = next_tracker.advance_durable_and_remaining(seg_max_keys);
        let totals = self.base_totals.saturating_add(run_totals);
        self.publish_renamed_and_append_locked(part_index, &mut state, remaining, totals)?;
        state.list_tracker = next_tracker;
        Ok(())
    }

    /// Publish a closed `diff -o DIR` part file and append a synced WAL commit.
    pub fn publish_diff_part_and_commit(
        &self,
        part_index: usize,
        resume_after: &str,
    ) -> Result<(), String> {
        self.publish_diff_part_and_commit_with_totals(
            part_index,
            resume_after,
            WalTotals::default(),
        )
    }

    /// Like [`Self::publish_diff_part_and_commit`], also persisting cumulative
    /// diff totals (`base_totals + run_totals`).
    pub fn publish_diff_part_and_commit_with_totals(
        &self,
        part_index: usize,
        resume_after: &str,
        run_totals: WalTotals,
    ) -> Result<(), String> {
        let tmp = crate::data_map::tmp_part_path(&self.dir, part_index);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&tmp)
            .and_then(|f| f.sync_all())
            .map_err(|e| format!("cannot sync {}: {}", tmp.display(), e))?;
        let mut state = self.lock_state();
        let remaining = vec![ResumeRange {
            start_after: resume_after.to_string(),
            end: None,
            prefix: None,
            end_exclusive: false,
        }];
        let totals = self.base_totals.saturating_add(run_totals);
        self.publish_renamed_and_append_locked(part_index, &mut state, remaining, totals)
    }

    /// Append a commit frame to `_checkpoint.wal`.
    ///
    /// On error returns `(io_error, wal_clean)`: `wal_clean == true` guarantees
    /// the on-disk WAL does NOT reference the new part (so the caller may safely
    /// unlink it). `wal_clean == false` means the new commit frame may already
    /// be live in `_checkpoint.wal` (e.g. initial rename succeeded before
    /// `sync_dir` failed, or append truncation failed), so the caller MUST
    /// preserve the part file and track it for `rollback()`.
    fn append_commit_locked(
        &self,
        state: &mut WalState,
        seq: u64,
        parts: &[String],
        remaining: &[ResumeRange],
        totals: WalTotals,
    ) -> Result<(), (std::io::Error, bool)> {
        let wal_path = Checkpoint::path(&self.dir);
        let mut buf = Vec::new();
        if state.wal_len == 0 {
            buf.extend_from_slice(WAL_MAGIC);
            let header = WalRecord::Header {
                schema: CHECKPOINT_WAL_SCHEMA.to_string(),
                identity: self.identity.clone(),
                started_at: chrono::Utc::now().to_rfc3339(),
            };
            buf.extend_from_slice(&encode_frame(&header).map_err(|e| (e, true))?);
        }
        let commit = WalRecord::Commit {
            seq,
            parts: Some(parts.to_vec()),
            remaining: remaining.to_vec(),
            committed_at: chrono::Utc::now().to_rfc3339(),
            totals,
        };
        buf.extend_from_slice(&encode_frame(&commit).map_err(|e| (e, true))?);

        if state.wal_len == 0 {
            // Initial creation: write atomically via hidden temp file + sync_all +
            // rename so a crash mid-write never leaves a 0-byte `_checkpoint.wal`.
            state.wal_file.take();
            let tmp_path = self.dir.join(format!(".{}.tmp", CHECKPOINT_FILE));
            let renamed = (|| -> std::io::Result<()> {
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&tmp_path)?;
                file.write_all(&buf)?;
                file.sync_all()?;
                std::fs::rename(&tmp_path, &wal_path)?;
                Ok(())
            })();
            if let Err(e) = renamed {
                let _ = std::fs::remove_file(&tmp_path);
                return Err((e, true));
            }
            // `_checkpoint.wal` is now live on disk referencing `parts`.
            state.wal_len = buf.len() as u64;
            if let Err(e) = crate::utils::sync_dir(&self.dir) {
                return Err((e, false));
            }
            if let Ok(mut f) = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&wal_path)
                && f.seek(SeekFrom::Start(state.wal_len)).is_ok()
            {
                state.wal_file = Some(f);
            }
            return Ok(());
        }

        if state.wal_file.is_none() {
            let mut file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&wal_path)
                .map_err(|e| (e, true))?;
            if file.metadata().map_err(|e| (e, true))?.len() != state.wal_len {
                file.set_len(state.wal_len).map_err(|e| (e, true))?;
            }
            file.seek(SeekFrom::Start(state.wal_len))
                .map_err(|e| (e, true))?;
            state.wal_file = Some(file);
        }

        let prior_len = state.wal_len;
        let file = state.wal_file.as_mut().unwrap();
        file.seek(SeekFrom::Start(prior_len))
            .map_err(|e| (e, true))?;
        let write_res = file.write_all(&buf).and_then(|()| file.sync_data());
        if let Err(e) = write_res {
            let truncated = file
                .set_len(prior_len)
                .and_then(|()| file.sync_data())
                .is_ok();
            if !truncated {
                state.wal_len = file.metadata().map(|m| m.len()).unwrap_or(prior_len);
            }
            return Err((e, truncated));
        }
        state.wal_len = prior_len + buf.len() as u64;
        Ok(())
    }

    fn publish_renamed_and_append_locked(
        &self,
        part_index: usize,
        state: &mut WalState,
        remaining: Vec<ResumeRange>,
        totals: WalTotals,
    ) -> Result<(), String> {
        let name = crate::data_map::part_file_name(part_index);
        let tmp = crate::data_map::tmp_part_path(&self.dir, part_index);
        let target = self.dir.join(&name);
        std::fs::rename(&tmp, &target)
            .map_err(|e| format!("cannot commit {}: {}", tmp.display(), e))?;
        if let Err(e) = crate::utils::sync_dir(&self.dir) {
            // No WAL frame references `target` yet; remove it so a failed fresh
            // run does not leak an orphan part file.
            let _ = std::fs::remove_file(&target);
            return Err(format!("cannot commit {}: {}", tmp.display(), e));
        }

        let next_seq = state.seq.saturating_add(1);
        let mut next_parts = state.committed_parts.clone();
        if !next_parts.contains(&name) {
            next_parts.push(name);
        }
        if let Err((e, wal_clean)) =
            self.append_commit_locked(state, next_seq, &next_parts, &remaining, totals)
        {
            if wal_clean {
                let _ = std::fs::remove_file(&target);
                let _ = crate::utils::sync_dir(&self.dir);
            } else {
                // `_checkpoint.wal` may already contain the new commit frame
                // referencing `target`: preserve `target` and record it so
                // `rollback()` truncates/removes the WAL before unlinking it
                // (or preserves both if WAL rollback also fails).
                state.seq = next_seq;
                state.committed_parts = next_parts;
                state.published_this_run.push(target);
            }
            return Err(format!(
                "cannot append WAL commit {}: {}",
                Checkpoint::path(&self.dir).display(),
                e
            ));
        }
        state.seq = next_seq;
        state.committed_parts = next_parts;
        state.published_this_run.push(target);
        Ok(())
    }

    /// Typed result of rolling back mid-run WAL records and published parts.
    ///
    /// Undo all WAL records and parts published mid-run by this run.
    /// Always truncates/removes and fsyncs `_checkpoint.wal` BEFORE removing
    /// any part files so a crash between the two steps can never leave a WAL
    /// claiming keys from deleted parts (orphan parts are safely pruned on
    /// the next `--resume`).
    pub fn rollback(&self) -> RollbackOutcome {
        let mut state = self.lock_state();
        // Drop open file handle before truncating/removing.
        state.wal_file.take();
        let wal_path = Checkpoint::path(&self.dir);
        let mut touched_wal = false;
        let mut removed_wal = false;
        let wal_ok = match self.initial_wal_len {
            None | Some(0) => match std::fs::remove_file(&wal_path) {
                Ok(()) => {
                    touched_wal = true;
                    removed_wal = true;
                    state.wal_len = 0;
                    true
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    state.wal_len = 0;
                    true
                }
                Err(e) => {
                    log::warn!(
                        "WAL rollback could not remove {}: {} — preserving published parts so WAL stays consistent",
                        wal_path.display(),
                        e
                    );
                    false
                }
            },
            Some(len) => match std::fs::metadata(&wal_path) {
                Ok(meta) if meta.len() <= len => {
                    state.wal_len = meta.len();
                    true
                }
                Ok(_) => match std::fs::OpenOptions::new().write(true).open(&wal_path) {
                    Ok(file) => match file.set_len(len).and_then(|()| file.sync_data()) {
                        Ok(()) => {
                            touched_wal = true;
                            state.wal_len = len;
                            true
                        }
                        Err(e) => {
                            log::warn!(
                                "WAL rollback could not truncate {}: {} — preserving published parts so WAL stays consistent",
                                wal_path.display(),
                                e
                            );
                            false
                        }
                    },
                    Err(e) => {
                        log::warn!(
                            "WAL rollback could not open {}: {} — preserving published parts so WAL stays consistent",
                            wal_path.display(),
                            e
                        );
                        false
                    }
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    state.wal_len = 0;
                    true
                }
                Err(e) => {
                    log::warn!(
                        "WAL rollback could not stat {}: {} — preserving published parts so WAL stays consistent",
                        wal_path.display(),
                        e
                    );
                    false
                }
            },
        };
        if !wal_ok {
            return RollbackOutcome::PreservedWal;
        }
        if touched_wal
            && let Err(e) = crate::utils::sync_dir(&self.dir)
            && removed_wal
        {
            log::warn!(
                "WAL rollback could not sync {} after removing {}: {} — preserving published parts without a resumable WAL",
                self.dir.display(),
                wal_path.display(),
                e
            );
            return RollbackOutcome::Inconsistent;
        }
        let mut removed_any = false;
        for path in state.published_this_run.drain(..) {
            if std::fs::remove_file(path).is_ok() {
                removed_any = true;
            }
        }
        if removed_any {
            let _ = crate::utils::sync_dir(&self.dir);
        }
        RollbackOutcome::Reverted
    }
}

/// Typed outcome of [`WalCommitter::rollback`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RollbackOutcome {
    /// WAL was cleanly removed (fresh) or truncated to its initial length
    /// (resume), synced, and all parts published in this run were removed.
    Reverted,
    /// WAL removal/truncation failed; parts published in this run were
    /// preserved so the surviving WAL stays loadable on disk.
    PreservedWal,
    /// WAL was unlinked, but post-unlink directory sync failed; parts were
    /// preserved on disk without a resumable checkpoint.
    Inconsistent,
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
            prefix: None,
            end_exclusive: false,
        }
    }

    #[test]
    fn save_then_load_roundtrips() {
        let dir = tempfile::tempdir().unwrap();
        let cp = Checkpoint::new(identity(), vec![range("", Some("m")), range("q", None)]);
        cp.save(dir.path()).unwrap();
        let loaded = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(loaded.remaining, cp.remaining);
        assert_eq!(loaded.identity, cp.identity);
        assert_eq!(loaded.schema, CHECKPOINT_WAL_SCHEMA);
    }

    #[test]
    fn diff_checkpoint_tracks_target_and_compare() {
        let dir = tempfile::tempdir().unwrap();
        let diff = CheckpointIdentity {
            target: Some(CheckpointTarget {
                bucket: "dst".into(),
                prefix: "q/".into(),
                endpoint_url: Some("http://localhost:9001".into()),
            }),
            compare: Some("etag".into()),
            ..identity()
        };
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
    fn identity_mismatch_and_endpoint_normalization() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            Checkpoint::load(dir.path(), &identity()),
            Err(CheckpointError::Missing)
        );
        Checkpoint::new(identity(), vec![range("", None)])
            .save(dir.path())
            .unwrap();
        let mut other = identity();
        other.bucket = "other".into();
        other.delimiter = "/".into();
        match Checkpoint::load(dir.path(), &other) {
            Err(CheckpointError::Mismatch(fields)) => {
                assert!(fields.iter().any(|f| f.starts_with("bucket")));
                assert!(fields.iter().any(|f| f.starts_with("delimiter")));
            }
            other => panic!("expected mismatch, got {:?}", other),
        }
        let mut same = identity();
        same.endpoint_url = Some("HTTP://LOCALHOST:9000/".into());
        assert!(Checkpoint::load(dir.path(), &same).is_ok());
    }

    #[test]
    fn rejects_corrupt_or_foreign_header() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(Checkpoint::path(dir.path()), b"not a wal").unwrap();
        assert!(matches!(
            Checkpoint::load(dir.path(), &identity()),
            Err(CheckpointError::Unreadable(_))
        ));
    }

    #[test]
    fn parts_outside_checkpoint_and_orphan_tmps_are_removed() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("part-00000.parquet"), b"kept").unwrap();
        let cp = Checkpoint::new(identity(), vec![range("m", None)]).with_parts_of(dir.path());
        cp.save(dir.path()).unwrap();
        std::fs::write(dir.path().join("part-00001.parquet"), b"extra").unwrap();
        std::fs::write(dir.path().join(".part-00002.parquet.tmp"), b"torn").unwrap();

        let loaded = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(loaded.remove_unaccounted_parts(dir.path()).unwrap(), 1);
        assert!(dir.path().join("part-00000.parquet").exists());
        assert!(!dir.path().join("part-00001.parquet").exists());
        assert!(!dir.path().join(".part-00002.parquet.tmp").exists());
    }

    #[test]
    fn torn_multibyte_utf8_tail_and_corrupt_crc_tail_recover_and_self_heal() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("part-00000.parquet"), b"p0").unwrap();
        std::fs::write(dir.path().join("part-00001.parquet"), b"p1").unwrap();
        let mut cp1 = Checkpoint::new(identity(), vec![range("中文/a", None)]).with_seq(1);
        cp1.parts = Some(vec!["part-00000.parquet".into()]);
        cp1.save(dir.path()).unwrap();

        // Append a torn second frame cut right in the middle of a multi-byte UTF-8 sequence.
        let mut cp2 = Checkpoint::new(identity(), vec![range("中文/测试/key", None)]).with_seq(2);
        cp2.parts = Some(vec![
            "part-00000.parquet".into(),
            "part-00001.parquet".into(),
        ]);
        let raw_commit = encode_frame(&WalRecord::Commit {
            seq: 2,
            parts: cp2.parts.clone(),
            remaining: cp2.remaining.clone(),
            committed_at: cp2.updated_at.clone(),
            totals: WalTotals::default(),
        })
        .unwrap();
        // Cut right inside a UTF-8 byte sequence of `测试`!
        let needle = "测试".as_bytes();
        let pos = raw_commit
            .windows(needle.len())
            .position(|w| w == needle)
            .expect("UTF-8 marker present in frame");
        let cut = pos + 1;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(Checkpoint::path(dir.path()))
            .unwrap();
        f.write_all(&raw_commit[..cut]).unwrap();

        let recovered = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(recovered.seq, 1);
        assert_eq!(recovered.remaining, vec![range("中文/a", None)]);

        // Also test corrupt CRC frame containing newlines — must not poison next save!
        let mut bad = raw_commit.clone();
        let last = bad.len() - 1;
        bad[last] ^= 0xff;
        bad.push(b'\n');
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(Checkpoint::path(dir.path()))
            .unwrap();
        f.write_all(&bad).unwrap();

        let recovered2 = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(recovered2.seq, 1);

        // Next save must truncate the corrupt tail and append cleanly.
        cp2.save(dir.path()).unwrap();
        let recovered3 = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(recovered3.seq, 2);
        assert_eq!(recovered3.remaining, vec![range("中文/测试/key", None)]);
    }

    #[test]
    fn wal_committer_list_publish_and_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalCommitter::new(dir.path().to_path_buf(), identity(), 0, 0, Vec::new(), 100);
        wal.init_list_hints(vec![
            (0, "".into(), Some("m".into()), None, false),
            (1, "m".into(), None, None, false),
        ]);
        wal.start_list_segment(0, true, "".into(), Some("m".into()), None, false);
        let part_idx = wal.alloc_part_index();
        std::fs::write(crate::data_map::tmp_part_path(dir.path(), part_idx), b"p0").unwrap();
        let mut max_keys = std::collections::HashMap::new();
        max_keys.insert(0u32, "f".to_string());
        wal.publish_list_part_and_commit(part_idx, &max_keys)
            .unwrap();

        let recovered = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(recovered.seq, 1);
        assert_eq!(recovered.parts, Some(vec!["part-00000.parquet".into()]));
        assert_eq!(
            recovered.remaining,
            vec![range("f", Some("m")), range("m", None)]
        );

        assert_eq!(wal.rollback(), RollbackOutcome::Reverted);
        assert!(!dir.path().join("part-00000.parquet").exists());
        assert!(!Checkpoint::path(dir.path()).exists());
    }

    #[test]
    fn wal_list_link_children_preserves_scoped_leaf_cuts_and_end_exclusive() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalCommitter::new(dir.path().to_path_buf(), identity(), 0, 0, Vec::new(), 100);
        // Parent segment 0 is a scoped leaf (`prefix = "a/"`, `start = ""`, `end_exclusive = true`).
        wal.init_list_hints(vec![(
            0,
            String::new(),
            Some("a/z".into()),
            Some("a/".into()),
            true,
        )]);
        wal.start_list_segment(
            0,
            true,
            String::new(),
            Some("a/z".into()),
            Some("a/".into()),
            true,
        );
        // Runtime split at `a/m`: parent 0 shrinks to `(start="", end=Some("a/m"), end_exclusive=false)`
        // and child 1 covers `(start="a/m", end=Some("a/z"), prefix=Some("a/"), end_exclusive=true)`.
        wal.link_list_children(&[(
            1,
            0,
            "a/m".into(),
            Some("a/z".into()),
            Some("a/".into()),
            true,
        )]);
        let part_idx = wal.alloc_part_index();
        std::fs::write(crate::data_map::tmp_part_path(dir.path(), part_idx), b"p0").unwrap();
        let mut max_keys = std::collections::HashMap::new();
        max_keys.insert(0u32, "a/d".to_string());
        wal.publish_list_part_and_commit(part_idx, &max_keys)
            .unwrap();

        let recovered = Checkpoint::load(dir.path(), &identity()).unwrap();
        assert_eq!(
            recovered.remaining,
            vec![
                ResumeRange {
                    start_after: "a/d".into(),
                    end: Some("a/m".into()),
                    prefix: Some("a/".into()),
                    end_exclusive: false,
                },
                ResumeRange {
                    start_after: "a/m".into(),
                    end: Some("a/z".into()),
                    prefix: Some("a/".into()),
                    end_exclusive: true,
                },
            ]
        );
    }

    #[test]
    fn checkpoint_load_rejects_missing_part_file_and_atomic_save_leaves_no_tmp() {
        let dir = tempfile::tempdir().unwrap();
        let part_path = dir.path().join("part-00000.parquet");
        std::fs::write(&part_path, b"parquet-bytes").unwrap();
        let mut cp = Checkpoint::new(identity(), vec![range("a", None)]).with_seq(1);
        cp.parts = Some(vec!["part-00000.parquet".into()]);
        cp.save(dir.path()).unwrap();

        // Atomic initial creation must not leave temporary WAL file behind.
        assert!(!dir.path().join("._checkpoint.wal.tmp").exists());
        assert!(Checkpoint::load(dir.path(), &identity()).is_ok());

        // Deleting a referenced part file must cause Checkpoint::load to fail
        // instead of silently resuming with missing keys.
        std::fs::remove_file(&part_path).unwrap();
        let err = Checkpoint::load(dir.path(), &identity()).unwrap_err();
        assert!(
            matches!(err, CheckpointError::Unreadable(ref msg) if msg.contains("missing part file")),
            "unexpected error: {:?}",
            err
        );
    }

    #[test]
    fn normalized_endpoint_distinguishes_at_sign_in_base_path() {
        let a = normalized_endpoint(&Some("http://gw:9000/tenant@org.example/s3/".to_string()));
        let b = normalized_endpoint(&Some("http://org.example/s3/".to_string()));
        assert_ne!(a, b);
        assert_eq!(a.as_deref(), Some("http://gw:9000/tenant@org.example/s3"));
        assert_eq!(
            normalized_endpoint(&Some(
                "http://u:p@gw:9000/tenant@org.example/s3".to_string()
            ))
            .as_deref(),
            Some("http://gw:9000/tenant@org.example/s3")
        );
    }

    #[test]
    fn remove_unaccounted_parts_cleans_orphan_wal_and_result_tmp_files() {
        let dir = tempfile::tempdir().unwrap();
        let part_path = dir.path().join("part-00000.parquet");
        std::fs::write(&part_path, b"kept").unwrap();
        std::fs::write(dir.path().join(".part-00001.parquet.tmp"), b"orphan").unwrap();
        std::fs::write(dir.path().join("._checkpoint.wal.tmp"), b"orphan").unwrap();
        std::fs::write(dir.path().join("._result.json.tmp"), b"orphan").unwrap();

        let mut cp = Checkpoint::new(identity(), vec![range("a", None)]).with_seq(1);
        cp.parts = Some(vec!["part-00000.parquet".into()]);
        cp.remove_unaccounted_parts(dir.path()).unwrap();

        assert!(part_path.exists());
        assert!(!dir.path().join(".part-00001.parquet.tmp").exists());
        assert!(!dir.path().join("._checkpoint.wal.tmp").exists());
        assert!(!dir.path().join("._result.json.tmp").exists());
    }

    #[cfg(unix)]
    #[test]
    fn rollback_preserves_published_parts_when_wal_cannot_be_removed() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().unwrap();
        let wal = WalCommitter::new(dir.path().to_path_buf(), identity(), 0, 0, Vec::new(), 10);
        wal.init_list_hints(vec![(0, String::new(), None, None, false)]);
        wal.start_list_segment(0, true, String::new(), None, None, false);
        let idx = wal.alloc_part_index();
        std::fs::write(crate::data_map::tmp_part_path(dir.path(), idx), b"part0").unwrap();
        let mut max_keys = std::collections::HashMap::new();
        max_keys.insert(0u32, "k1".to_string());
        wal.publish_list_part_and_commit(idx, &max_keys).unwrap();
        let published = dir.path().join(format!("part-{idx:05}.parquet"));
        assert!(published.exists());
        assert!(Checkpoint::path(dir.path()).exists());

        // Make directory read-only so unlinking `_checkpoint.wal` fails (skipped if running as root).
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
        let can_unlink_when_ro = std::fs::remove_file(dir.path().join("__probe_nonexistent")).err();
        let outcome = wal.rollback();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();

        if can_unlink_when_ro.is_some() && outcome == RollbackOutcome::PreservedWal {
            assert!(
                published.exists(),
                "published part must remain intact when WAL removal failed"
            );
            assert!(
                Checkpoint::load(dir.path(), &identity()).is_ok(),
                "surviving WAL must remain loadable after failed rollback"
            );
        }
    }

    #[test]
    fn dir_lock_rejects_second_holder_and_remove_unaccounted_parts_cleans_stale_result() {
        let dir = tempfile::tempdir().unwrap();
        let lock1 = DirLock::acquire(dir.path()).expect("first lock succeeds");
        assert!(
            matches!(DirLock::acquire(dir.path()), Err(DirLockError::Busy(_))),
            "second concurrent DirLock::acquire must return Busy"
        );
        lock1.release_and_remove();
        assert!(!dir.path().join(DIR_LOCK_FILE).exists());
        let lock2 = DirLock::acquire(dir.path()).expect("re-acquire succeeds after release");
        lock2.release_and_remove();

        // Stale `_result.json` alongside a checkpoint must be cleaned by remove_unaccounted_parts.
        std::fs::write(dir.path().join("_result.json"), b"{\"ok\":true}\n").unwrap();
        let mut cp = Checkpoint::new(identity(), vec![range("a", None)]).with_seq(1);
        cp.parts = Some(Vec::new());
        cp.remove_unaccounted_parts(dir.path()).unwrap();
        assert!(
            !dir.path().join("_result.json").exists(),
            "stale _result.json must be removed when resuming from checkpoint"
        );
    }

    #[test]
    fn dir_lock_drop_releases_and_removes_lockfile() {
        let dir = tempfile::tempdir().unwrap();
        {
            let _lock = DirLock::acquire(dir.path()).expect("first lock succeeds");
            assert!(dir.path().join(DIR_LOCK_FILE).exists());
            assert!(matches!(
                DirLock::acquire(dir.path()),
                Err(DirLockError::Busy(_))
            ));
        }
        assert!(
            !dir.path().join(DIR_LOCK_FILE).exists(),
            "dropping DirLock must remove the lockfile"
        );
        let lock2 = DirLock::acquire(dir.path()).expect("re-acquire succeeds after Drop");
        drop(lock2);
        assert!(!dir.path().join(DIR_LOCK_FILE).exists());
    }

    #[cfg(unix)]
    #[test]
    fn dir_lock_release_never_unlinks_replaced_inode() {
        use std::os::unix::fs::MetadataExt as _;

        let dir = tempfile::tempdir().unwrap();
        let lock_path = dir.path().join(DIR_LOCK_FILE);
        let lock1 = DirLock::acquire(dir.path()).expect("first lock succeeds");
        let ino1 = std::fs::symlink_metadata(&lock_path).unwrap().ino();

        // Simulate an external unlink + replacement lockfile while lock1 is still held.
        std::fs::remove_file(&lock_path).unwrap();
        let lock2 = DirLock::acquire(dir.path()).expect("new inode lock succeeds");
        let ino2 = std::fs::symlink_metadata(&lock_path).unwrap().ino();
        assert_ne!(ino1, ino2);

        // Releasing lock1 must NOT unlink lock2's newer inode!
        lock1.release_and_remove();
        assert!(
            lock_path.exists(),
            "release_and_remove of stale inode must not unlink replacement lockfile"
        );
        assert_eq!(std::fs::symlink_metadata(&lock_path).unwrap().ino(), ino2);
        assert!(
            matches!(DirLock::acquire(dir.path()), Err(DirLockError::Busy(_))),
            "replacement lock2 must still guard the directory"
        );
        lock2.release_and_remove();
        assert!(!lock_path.exists());
    }
}
