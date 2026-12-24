//! Crash-safe immutable chunk ledger for resumable `list` and `diff` runs
//! (both local `-o DIR` and S3 `-o s3://`).
//!
//! File / object layout (`_checkpoint`):
//! - 8-byte file magic: `S3TLLDG5`
//! - Sequence of CRC32-framed JSON records:
//!   `[payload_len: u32 LE][crc32: u32 LE][json_bytes]`
//!
//! Every committed Parquet part (or zero-row diff progress advance) appends one
//! immutable [`CommittedChunk`] record sealed with its own CRC32. Final dataset
//! `stats`, `diff`, `top_prefixes`, and `files` (including per-part `min_key` /
//! `max_key`) are derived solely by pure-folding the committed chunks
//! ([`fold_chunks`]) — uncommitted in-memory drafts never touch the ledger.

use crate::core::{DiffCounts, PrefixMetric, PrefixSketchEntry, PrefixStats};
use serde::{Deserialize, Serialize};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// File / object name of the CRC32-framed checkpoint ledger inside the output prefix.
pub const CHECKPOINT_FILE: &str = "_checkpoint";

/// File / object name of the atomic dataset publish fence (`s3tl.result/2`).
pub const MANIFEST_FILE: &str = "_manifest.json";

/// Hidden advisory lock file held for the lifetime of a local `-o DIR` run.
pub const DIR_LOCK_FILE: &str = "._s3tl.lock";

/// Schema identifier inside the ledger header record.
pub const CHECKPOINT_LEDGER_SCHEMA: &str = "s3tl.ledger/5";

const LEDGER_MAGIC: &[u8; 8] = b"S3TLLDG5";
const FRAME_HEADER_LEN: usize = 8; // u32 len + u32 crc32

static RUN_TAG_SEQ: AtomicU64 = AtomicU64::new(1);

/// Generate a unique 8-lowercase-hex-character run tag isolating a run's
/// `part-<run_tag>-NNNNN.parquet` files from concurrent writers targeting the
/// same S3 prefix or directory.
pub fn generate_run_tag() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let pid = u64::from(std::process::id());
    let seq = RUN_TAG_SEQ.fetch_add(1, Ordering::Relaxed);
    // SplitMix64 mixing so even back-to-back calls in the same nanosecond differ.
    let mut z = nanos ^ pid.rotate_left(21) ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    format!("{:08x}", (z as u32) ^ ((z >> 32) as u32))
}

/// File name of committed part `index` isolated by `run_tag`.
pub fn part_file_name(run_tag: &str, index: usize) -> String {
    format!("part-{}-{:05}.parquet", run_tag, index)
}

/// Hidden local staging path for part `index` before atomic commit.
pub fn tmp_part_path(dir: &Path, run_tag: &str, index: usize) -> PathBuf {
    dir.join(format!("._part-{}-{:05}.parquet.tmp", run_tag, index))
}

/// Parse `part-<run_tag>-<digits>.parquet` -> `Some((run_tag, index))`.
pub fn parse_part_file_name(name: &str) -> Option<(&str, usize)> {
    let rest = name.strip_prefix("part-")?.strip_suffix(".parquet")?;
    let (tag, digits) = rest.split_once('-')?;
    if tag.len() != 8 || !tag.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    let index = digits.parse::<usize>().ok()?;
    Some((tag, index))
}

/// Whether `name` is an uncommitted hidden temp control/staging file created by `s3tl`.
pub fn is_temp_control_file(name: &str) -> bool {
    (name.starts_with("._part-") && name.ends_with(".parquet.tmp"))
        || name == "._checkpoint.tmp"
        || name == "._manifest.json.tmp"
}

// ── Advisory local directory lock ──────────────────────────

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
                                drop(file);
                                continue;
                            }
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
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
            drop(file);
            let _ = std::fs::remove_file(&self.path);
        }
    }

    pub fn release_and_remove(mut self) {
        self.release_inner();
    }
}

impl Drop for DirLock {
    fn drop(&mut self) {
        self.release_inner();
    }
}

// ── Immutable CommittedChunk & Pure Fold ───────────────────

/// One sealed, immutable dataset unit recorded in the checkpoint ledger.
///
/// For `diff` progress checkpoints where a range had only `equal` keys (0
/// differing rows written), `part_name` is empty (`""`) and `rows == 0`, while
/// `diff.equal` / `objects` still fold cleanly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedChunk {
    pub chunk_id: u64,
    pub part_index: usize,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub part_name: String,
    #[serde(default)]
    pub rows: usize,
    #[serde(default)]
    pub file_bytes: u64,
    #[serde(default)]
    pub objects: usize,
    #[serde(default)]
    pub folders: usize,
    #[serde(default)]
    pub data_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_key: Option<String>,
    #[serde(default, skip_serializing_if = "DiffCounts::is_zero")]
    pub diff: DiffCounts,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prefix_sketch: Vec<PrefixSketchEntry>,
    #[serde(default)]
    pub crc32: u32,
}

impl CommittedChunk {
    /// Construct and seal a [`CommittedChunk`] from an [`crate::core::OutputPart`].
    pub fn from_output_part(
        chunk_id: u64,
        part: &crate::core::OutputPart,
        part_name: String,
        file_bytes: u64,
    ) -> Self {
        let rows = if part_name.is_empty() { 0 } else { part.rows };
        Self {
            chunk_id,
            part_index: part.index,
            part_name,
            rows,
            file_bytes,
            objects: part.objects,
            folders: part.folders,
            data_bytes: part.data_bytes,
            min_key: part.min_key.clone(),
            max_key: part.max_key.clone(),
            diff: part.diff,
            prefix_sketch: part.prefix_sketch.clone(),
            crc32: 0,
        }
        .seal()
    }

    /// Deterministic CRC32 over all semantic fields of this chunk (excluding `crc32`).
    pub fn compute_crc32(&self) -> u32 {
        let mut h = crc32fast::Hasher::new();
        h.update(&self.chunk_id.to_le_bytes());
        h.update(&(self.part_index as u64).to_le_bytes());
        h.update(&(self.part_name.len() as u32).to_le_bytes());
        h.update(self.part_name.as_bytes());
        h.update(&(self.rows as u64).to_le_bytes());
        h.update(&self.file_bytes.to_le_bytes());
        h.update(&(self.objects as u64).to_le_bytes());
        h.update(&(self.folders as u64).to_le_bytes());
        h.update(&self.data_bytes.to_le_bytes());
        if let Some(ref k) = self.min_key {
            h.update(&[1u8]);
            h.update(&(k.len() as u32).to_le_bytes());
            h.update(k.as_bytes());
        } else {
            h.update(&[0u8]);
        }
        if let Some(ref k) = self.max_key {
            h.update(&[1u8]);
            h.update(&(k.len() as u32).to_le_bytes());
            h.update(k.as_bytes());
        } else {
            h.update(&[0u8]);
        }
        h.update(&(self.diff.left_only as u64).to_le_bytes());
        h.update(&(self.diff.right_only as u64).to_le_bytes());
        h.update(&(self.diff.changed as u64).to_le_bytes());
        h.update(&(self.diff.equal as u64).to_le_bytes());
        h.update(&(self.diff.verified_equal as u64).to_le_bytes());
        h.update(&(self.diff.unverified as u64).to_le_bytes());
        h.update(&(self.prefix_sketch.len() as u32).to_le_bytes());
        for p in &self.prefix_sketch {
            h.update(&(p.prefix.len() as u32).to_le_bytes());
            h.update(p.prefix.as_bytes());
            h.update(&(p.est_objects as u64).to_le_bytes());
            h.update(&(p.objects as u64).to_le_bytes());
            h.update(&p.bytes.to_le_bytes());
        }
        h.finalize()
    }

    pub fn seal(mut self) -> Self {
        self.crc32 = self.compute_crc32();
        self
    }

    pub fn verify(&self) -> bool {
        self.crc32 == self.compute_crc32()
    }
}

/// One committed Parquet file entry derived by folding the chunk ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoldedFile {
    pub part_index: usize,
    pub part_name: String,
    pub rows: usize,
    pub file_bytes: u64,
    pub min_key: Option<String>,
    pub max_key: Option<String>,
}

/// Complete dataset summary derived purely from committed chunks ([`fold_chunks`]).
#[derive(Debug, Clone, Default)]
pub struct FoldedLedger {
    pub objects: usize,
    pub folders: usize,
    pub data_bytes: u64,
    pub total_rows: usize,
    pub diff: DiffCounts,
    pub top_prefixes: Vec<PrefixMetric>,
    pub files: Vec<FoldedFile>,
    pub next_part_index: usize,
}

/// Pure fold: derive all dataset totals, `top_prefixes`, `diff` counts, and
/// ordered file list exclusively from committed immutable chunks.
pub fn fold_chunks(chunks: &[CommittedChunk]) -> FoldedLedger {
    let mut out = FoldedLedger::default();
    let mut merged_prefixes = PrefixStats::default();
    for c in chunks {
        out.objects = out.objects.saturating_add(c.objects);
        out.folders = out.folders.saturating_add(c.folders);
        out.data_bytes = out.data_bytes.saturating_add(c.data_bytes);
        out.total_rows = out.total_rows.saturating_add(c.rows);
        out.diff = out.diff.saturating_add(c.diff);
        if !c.prefix_sketch.is_empty() {
            merged_prefixes.merge(PrefixStats::from_snapshot(&c.prefix_sketch));
        }
        if !c.part_name.is_empty() {
            out.next_part_index = out.next_part_index.max(c.part_index.saturating_add(1));
            out.files.push(FoldedFile {
                part_index: c.part_index,
                part_name: c.part_name.clone(),
                rows: c.rows,
                file_bytes: c.file_bytes,
                min_key: c.min_key.clone(),
                max_key: c.max_key.clone(),
            });
        }
    }
    out.files.sort_by_key(|f| f.part_index);
    out.top_prefixes = merged_prefixes.top_prefixes(10);
    out
}

// ── Ledger Frame Serialization ─────────────────────────────

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum LedgerRecord {
    Header {
        schema: String,
        run_tag: String,
        identity: CheckpointIdentity,
        started_at: String,
    },
    Commit {
        seq: u64,
        chunks: Vec<CommittedChunk>,
        remaining: Vec<ResumeRange>,
        committed_at: String,
    },
}

fn encode_frame(record: &LedgerRecord) -> std::io::Result<Vec<u8>> {
    let payload = serde_json::to_vec(record).map_err(std::io::Error::other)?;
    let len = u32::try_from(payload.len())
        .map_err(|_| std::io::Error::other("ledger record exceeds u32::MAX bytes"))?;
    let crc = crc32fast::hash(&payload);
    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    frame.extend_from_slice(&len.to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

fn scan_valid_ledger_len(bytes: &[u8]) -> u64 {
    if bytes.len() < LEDGER_MAGIC.len() || &bytes[..LEDGER_MAGIC.len()] != LEDGER_MAGIC {
        return 0;
    }
    let mut pos = LEDGER_MAGIC.len();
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
        match serde_json::from_slice::<LedgerRecord>(payload) {
            Ok(LedgerRecord::Header { schema, .. }) if schema == CHECKPOINT_LEDGER_SCHEMA => {
                saw_header = true;
                pos = end;
            }
            Ok(LedgerRecord::Commit { ref chunks, .. })
                if saw_header && chunks.iter().all(CommittedChunk::verify) =>
            {
                pos = end;
            }
            _ => break,
        }
    }
    if saw_header { pos as u64 } else { 0 }
}

// ── Identity & Checkpoint ──────────────────────────────────

/// Fields that must match between a checkpoint / manifest and a `--resume` run.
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
    pub endpoint_url: Option<String>,
}

impl CheckpointIdentity {
    /// Each field that differs, formatted as `"checkpoint: X, this run: Y"`.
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

/// Normalize an endpoint URL for resume identity comparison.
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

pub use crate::core::{ResumeProgress, ResumeRange};

/// Recovered checkpoint ledger state (from local `DIR/_checkpoint` or S3 `<prefix>_checkpoint`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub schema: String,
    pub run_tag: String,
    pub identity: CheckpointIdentity,
    pub chunks: Vec<CommittedChunk>,
    pub remaining: Vec<ResumeRange>,
    pub updated_at: String,
    #[serde(default)]
    pub seq: u64,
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
            Self::Missing => write!(f, "no checkpoint in the output location"),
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
    pub fn new(
        run_tag: String,
        identity: CheckpointIdentity,
        chunks: Vec<CommittedChunk>,
        remaining: Vec<ResumeRange>,
    ) -> Self {
        Self {
            schema: CHECKPOINT_LEDGER_SCHEMA.to_string(),
            run_tag,
            identity,
            chunks,
            remaining,
            updated_at: crate::time_util::format_rfc3339_now(),
            seq: 0,
        }
    }

    pub fn with_seq(mut self, seq: u64) -> Self {
        self.seq = seq;
        self
    }

    pub fn path(dir: &Path) -> PathBuf {
        dir.join(CHECKPOINT_FILE)
    }

    pub fn fold(&self) -> FoldedLedger {
        fold_chunks(&self.chunks)
    }

    /// Names of all committed Parquet part files referenced by this ledger.
    pub fn committed_part_names(&self) -> Vec<String> {
        self.chunks
            .iter()
            .filter(|c| !c.part_name.is_empty())
            .map(|c| c.part_name.clone())
            .collect()
    }

    /// Serialize this checkpoint as a standalone CRC32-framed byte payload
    /// (used for S3 `<prefix>_checkpoint` uploads and virtual `ChunkStore` DST).
    pub fn serialize_bytes(&self) -> Result<Vec<u8>, String> {
        let mut buf = Vec::new();
        buf.extend_from_slice(LEDGER_MAGIC);
        let header = LedgerRecord::Header {
            schema: CHECKPOINT_LEDGER_SCHEMA.to_string(),
            run_tag: self.run_tag.clone(),
            identity: self.identity.clone(),
            started_at: crate::time_util::format_rfc3339_now(),
        };
        buf.extend_from_slice(&encode_frame(&header).map_err(|e| e.to_string())?);
        let commit = LedgerRecord::Commit {
            seq: self.seq,
            chunks: self.chunks.clone(),
            remaining: self.remaining.clone(),
            committed_at: self.updated_at.clone(),
        };
        buf.extend_from_slice(&encode_frame(&commit).map_err(|e| e.to_string())?);
        Ok(buf)
    }

    /// Parse and validate raw CRC32-framed ledger bytes (shared across local
    /// disk, S3 object storage, and virtual memory DST).
    pub fn parse_bytes(
        bytes: &[u8],
        expected: &CheckpointIdentity,
    ) -> Result<Self, CheckpointError> {
        if bytes.len() < LEDGER_MAGIC.len() || &bytes[..LEDGER_MAGIC.len()] != LEDGER_MAGIC {
            return Err(CheckpointError::Unreadable(
                "unsupported or corrupt checkpoint ledger header (expected s3tl.ledger/5)"
                    .to_string(),
            ));
        }

        let mut pos = LEDGER_MAGIC.len();
        let mut header: Option<(String, CheckpointIdentity)> = None;
        let mut latest_commit: Option<(u64, Vec<CommittedChunk>, Vec<ResumeRange>, String)> = None;

        while pos < bytes.len() {
            if pos + FRAME_HEADER_LEN > bytes.len() {
                if latest_commit.is_some() {
                    break;
                }
                return Err(CheckpointError::Unreadable(
                    "truncated checkpoint ledger frame header".to_string(),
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
                    "invalid checkpoint ledger frame length".to_string(),
                ));
            };
            if len == 0 || end > bytes.len() {
                if latest_commit.is_some() {
                    break;
                }
                return Err(CheckpointError::Unreadable(
                    "truncated checkpoint ledger frame payload".to_string(),
                ));
            }
            let payload = &bytes[pos + FRAME_HEADER_LEN..end];
            if crc32fast::hash(payload) != expected_crc {
                if latest_commit.is_some() {
                    break;
                }
                return Err(CheckpointError::Unreadable(
                    "corrupt checkpoint ledger frame checksum".to_string(),
                ));
            }
            let record: LedgerRecord = match serde_json::from_slice(payload) {
                Ok(r) => r,
                Err(e) => {
                    if latest_commit.is_some() {
                        break;
                    }
                    return Err(CheckpointError::Unreadable(format!(
                        "corrupt ledger record: {}",
                        e
                    )));
                }
            };
            match record {
                LedgerRecord::Header {
                    schema,
                    run_tag,
                    identity,
                    ..
                } => {
                    if schema != CHECKPOINT_LEDGER_SCHEMA {
                        return Err(CheckpointError::Unreadable(format!(
                            "unsupported ledger schema '{}' (expected '{}')",
                            schema, CHECKPOINT_LEDGER_SCHEMA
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
                    header = Some((run_tag, identity));
                }
                LedgerRecord::Commit {
                    seq,
                    chunks,
                    remaining,
                    committed_at,
                } => {
                    if header.is_none() {
                        return Err(CheckpointError::Unreadable(
                            "ledger commit record appeared before header".to_string(),
                        ));
                    }
                    if !chunks.iter().all(CommittedChunk::verify) {
                        if latest_commit.is_some() {
                            break;
                        }
                        return Err(CheckpointError::Unreadable(
                            "corrupt CommittedChunk checksum in ledger".to_string(),
                        ));
                    }
                    latest_commit = Some((seq, chunks, remaining, committed_at));
                }
            }
            pos = end;
        }

        let Some((run_tag, identity)) = header else {
            return Err(CheckpointError::Unreadable(
                "checkpoint ledger missing header record".to_string(),
            ));
        };
        let Some((seq, chunks, remaining, updated_at)) = latest_commit else {
            return Err(CheckpointError::Unreadable(
                "checkpoint ledger has no commit records".to_string(),
            ));
        };
        Ok(Checkpoint {
            schema: CHECKPOINT_LEDGER_SCHEMA.to_string(),
            run_tag,
            identity,
            chunks,
            remaining,
            updated_at,
            seq,
        })
    }

    /// Load and validate `DIR/_checkpoint`, verifying CRC32 checksums, identity,
    /// and that every committed part file referenced by the ledger exists on disk.
    pub fn load(dir: &Path, expected: &CheckpointIdentity) -> Result<Self, CheckpointError> {
        let path = Self::path(dir);
        let bytes = match std::fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(CheckpointError::Missing);
            }
            Err(e) => return Err(CheckpointError::Unreadable(e.to_string())),
        };
        let cp = Self::parse_bytes(&bytes, expected)?;
        for c in &cp.chunks {
            if !c.part_name.is_empty() && !dir.join(&c.part_name).is_file() {
                return Err(CheckpointError::Unreadable(format!(
                    "checkpoint references missing part file '{}'",
                    c.part_name
                )));
            }
        }
        Ok(cp)
    }

    /// Remove committed part files of `dir` not accounted for by this ledger,
    /// any stale `_manifest.json` left by a crash before `_checkpoint` removal,
    /// plus any orphaned `._*.tmp` files.
    pub fn remove_unaccounted_parts(&self, dir: &Path) -> std::io::Result<usize> {
        let mut touched = false;
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            if let Ok(name) = entry.file_name().into_string() {
                if name == MANIFEST_FILE {
                    match std::fs::remove_file(entry.path()) {
                        Ok(()) => touched = true,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                    }
                } else if is_temp_control_file(&name) && std::fs::remove_file(entry.path()).is_ok()
                {
                    touched = true;
                }
            }
        }
        let expected: std::collections::HashSet<&str> = self
            .chunks
            .iter()
            .filter(|c| !c.part_name.is_empty())
            .map(|c| c.part_name.as_str())
            .collect();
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

    /// Persist this checkpoint into `DIR/_checkpoint` (atomic temp+rename on
    /// first write; O(1) append+sync_data on subsequent writes).
    pub fn save(&self, dir: &Path) -> Result<(), String> {
        let path = Self::path(dir);
        let prior_bytes = match std::fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(format!("could not read {}: {}", path.display(), e)),
        };
        let mut valid_len = scan_valid_ledger_len(&prior_bytes);
        if valid_len > 0 {
            let len = u32::from_le_bytes(
                prior_bytes[LEDGER_MAGIC.len()..LEDGER_MAGIC.len() + 4]
                    .try_into()
                    .unwrap(),
            ) as usize;
            let header_payload = &prior_bytes[LEDGER_MAGIC.len() + FRAME_HEADER_LEN
                ..LEDGER_MAGIC.len() + FRAME_HEADER_LEN + len];
            let matches_header = matches!(
                serde_json::from_slice::<LedgerRecord>(header_payload),
                Ok(LedgerRecord::Header { identity, run_tag, .. })
                    if run_tag == self.run_tag && identity.differences(&self.identity).is_empty()
            );
            if !matches_header {
                valid_len = 0;
            }
        }
        if valid_len == 0 {
            let buf = self.serialize_bytes()?;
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

        let commit = LedgerRecord::Commit {
            seq: self.seq,
            chunks: self.chunks.clone(),
            remaining: self.remaining.clone(),
            committed_at: self.updated_at.clone(),
        };
        let buf = encode_frame(&commit).map_err(|e| e.to_string())?;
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

    /// Remove `DIR/_checkpoint` (called after `_manifest.json` is durably published).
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
    Removed,
    RemovedSyncFailed(String),
}

/// All committed part files (`part-<run_tag>-NNNNN.parquet`) in `dir`, sorted by index.
pub fn part_files(dir: &Path) -> Vec<(PathBuf, String)> {
    let mut parts: Vec<(usize, String, PathBuf)> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            let (_tag, index) = parse_part_file_name(&name)?;
            Some((index, name, entry.path()))
        })
        .collect();
    parts.sort();
    parts
        .into_iter()
        .map(|(_, name, path)| (path, name))
        .collect()
}

/// Default row threshold per Parquet part before mid-run ledger rotation on
/// local `-o DIR` runs (~2M rows). Overridable via `S3TL_WAL_PART_ROWS`.
pub const DEFAULT_WAL_PART_ROWS: usize = 2_000_000;

pub fn wal_part_rows_from_env() -> usize {
    std::env::var("S3TL_WAL_PART_ROWS")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_WAL_PART_ROWS)
}

// ── List Key-Space Partition Tracker ───────────────────────

#[derive(Debug, Clone)]
struct TrackedSegment {
    start: String,
    end: Option<String>,
    prefix: Option<String>,
    end_exclusive: bool,
    durable_cursor: Option<String>,
    final_last_key: Option<String>,
    finished: bool,
    unordered: bool,
    final_pages_sent: usize,
    durable_pages: usize,
}

/// Exact key-space partition tracker for mid-run incremental commits in `list` mode.
#[derive(Debug, Default, Clone)]
pub struct ListWalTracker {
    unstarted_hints: std::collections::BTreeMap<usize, ResumeRange>,
    pending_children: std::collections::HashMap<usize, ResumeRange>,
    segments: std::collections::HashMap<usize, TrackedSegment>,
    express_parent_of: std::collections::HashMap<usize, usize>,
    express_dir_tree: bool,
}

impl ListWalTracker {
    pub fn set_express_dir_tree(&mut self, enabled: bool) {
        self.express_dir_tree = enabled;
    }

    pub fn init_hints(
        &mut self,
        pairs: impl IntoIterator<Item = (usize, String, Option<String>, Option<String>, bool)>,
    ) {
        self.unstarted_hints.clear();
        self.pending_children.clear();
        self.segments.clear();
        self.express_parent_of.clear();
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
                start: if self.express_dir_tree {
                    String::new()
                } else {
                    start
                },
                end: if self.express_dir_tree { None } else { end },
                prefix,
                end_exclusive: if self.express_dir_tree {
                    false
                } else {
                    end_exclusive
                },
                durable_cursor: None,
                final_last_key: None,
                finished: false,
                unordered: self.express_dir_tree,
                final_pages_sent: 0,
                durable_pages: 0,
            },
        );
    }

    pub fn link_children(
        &mut self,
        children: &[(usize, usize, String, Option<String>, Option<String>, bool)],
    ) {
        for (child_index, parent_index, start, end, prefix, end_exclusive) in children {
            let is_leaf_child = prefix.is_some() && start.is_empty();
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

    pub fn register_express_subdirs_and_finish(
        &mut self,
        parent_index: usize,
        children: &[(usize, String)],
        pages_sent: usize,
    ) {
        for (child_index, child_prefix) in children {
            self.express_parent_of.insert(*child_index, parent_index);
            self.pending_children.insert(
                *child_index,
                ResumeRange {
                    start_after: String::new(),
                    end: None,
                    prefix: Some(child_prefix.clone()),
                    end_exclusive: false,
                },
            );
        }
        if let Some(seg) = self.segments.get_mut(&parent_index) {
            seg.finished = true;
            seg.unordered = true;
            seg.final_pages_sent = pages_sent;
        }
    }

    pub fn finish_segment(&mut self, index: usize, sent_cursor: Option<String>) {
        if let Some(seg) = self.segments.get_mut(&index) {
            seg.finished = true;
            seg.final_last_key = sent_cursor.filter(|k| k.as_str() > seg.start.as_str());
        }
    }

    fn has_unretired_express_ancestor(&self, mut id: usize) -> bool {
        while let Some(&parent) = self.express_parent_of.get(&id) {
            if self.segments.contains_key(&parent) {
                return true;
            }
            id = parent;
        }
        false
    }

    pub fn advance_durable_and_remaining_with_pages(
        &mut self,
        seg_max_keys: &std::collections::HashMap<u32, String>,
        seg_pages: &std::collections::HashMap<u32, usize>,
    ) -> Vec<ResumeRange> {
        for (&seg_id, max_key) in seg_max_keys {
            if let Some(seg) = self.segments.get_mut(&(seg_id as usize))
                && !seg.unordered
                && seg
                    .durable_cursor
                    .as_deref()
                    .is_none_or(|cur| max_key.as_str() > cur)
            {
                seg.durable_cursor = Some(max_key.clone());
            }
        }
        for (&seg_id, &pages) in seg_pages {
            if let Some(seg) = self.segments.get_mut(&(seg_id as usize))
                && seg.unordered
            {
                seg.durable_pages = seg.durable_pages.saturating_add(pages);
            }
        }
        self.segments.retain(|_, seg| {
            if !seg.finished {
                return true;
            }
            if seg.unordered {
                return seg.durable_pages < seg.final_pages_sent;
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
        for (&child_id, range) in &self.pending_children {
            if self.express_dir_tree && self.has_unretired_express_ancestor(child_id) {
                continue;
            }
            remaining.push(range.clone());
        }
        for (&seg_id, seg) in &self.segments {
            if seg.unordered {
                if self.has_unretired_express_ancestor(seg_id) {
                    continue;
                }
                remaining.push(ResumeRange {
                    start_after: String::new(),
                    end: None,
                    prefix: seg.prefix.clone(),
                    end_exclusive: false,
                });
                continue;
            }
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

// ── Unified Immutable Chunk Ledger Committer ───────────────

struct LedgerState {
    seq: u64,
    next_chunk_id: u64,
    /// Complete immutable chunk log (prior resumed chunks + chunks committed in this run).
    chunks: Vec<CommittedChunk>,
    /// Index into `chunks` where this run's newly appended chunks begin.
    base_chunk_count: usize,
    /// Local part files published during this run (for exact rollback on failure).
    published_this_run: Vec<PathBuf>,
    list_tracker: ListWalTracker,
    wal_file: Option<std::fs::File>,
    wal_len: u64,
    final_express_pages: std::collections::HashMap<u32, usize>,
    final_express_part_tainted: bool,
}

/// Coordinates crash-safe mid-run Parquet part rotation and immutable
/// [`CommittedChunk`] ledger commits for both local `-o DIR` and S3 `-o s3://`.
pub struct WalCommitter {
    dir: Option<PathBuf>,
    run_tag: String,
    identity: CheckpointIdentity,
    rotate_rows: usize,
    express_dir_tree: std::sync::atomic::AtomicBool,
    non_resumable: std::sync::atomic::AtomicBool,
    next_part_index: std::sync::atomic::AtomicUsize,
    initial_wal_len: Option<u64>,
    state: std::sync::Mutex<LedgerState>,
}

impl WalCommitter {
    /// Create a committer backed by local directory `dir` (`_checkpoint`).
    pub fn new(
        dir: PathBuf,
        run_tag: String,
        identity: CheckpointIdentity,
        first_part: usize,
        initial_seq: u64,
        existing_chunks: Vec<CommittedChunk>,
        rotate_rows: usize,
    ) -> Self {
        let wal_path = Checkpoint::path(&dir);
        let initial_wal_len = std::fs::read(&wal_path).ok().and_then(|bytes| {
            let valid_len = scan_valid_ledger_len(&bytes);
            if valid_len == 0 {
                return None;
            }
            let len = u32::from_le_bytes(
                bytes[LEDGER_MAGIC.len()..LEDGER_MAGIC.len() + 4]
                    .try_into()
                    .unwrap(),
            ) as usize;
            let header_payload = &bytes[LEDGER_MAGIC.len() + FRAME_HEADER_LEN
                ..LEDGER_MAGIC.len() + FRAME_HEADER_LEN + len];
            match serde_json::from_slice::<LedgerRecord>(header_payload) {
                Ok(LedgerRecord::Header {
                    identity: existing_id,
                    run_tag: existing_tag,
                    ..
                }) if existing_tag == run_tag && existing_id.differences(&identity).is_empty() => {
                    Some(valid_len)
                }
                _ => None,
            }
        });
        let start_len = initial_wal_len.unwrap_or(0);
        let next_chunk_id = existing_chunks
            .iter()
            .map(|c| c.chunk_id.saturating_add(1))
            .max()
            .unwrap_or(1);
        let base_chunk_count = existing_chunks.len();
        Self {
            dir: Some(dir),
            run_tag,
            identity,
            rotate_rows: rotate_rows.max(1),
            express_dir_tree: std::sync::atomic::AtomicBool::new(false),
            non_resumable: std::sync::atomic::AtomicBool::new(false),
            next_part_index: std::sync::atomic::AtomicUsize::new(first_part),
            initial_wal_len,
            state: std::sync::Mutex::new(LedgerState {
                seq: initial_seq,
                next_chunk_id,
                chunks: existing_chunks,
                base_chunk_count,
                published_this_run: Vec::new(),
                list_tracker: ListWalTracker::default(),
                wal_file: None,
                wal_len: start_len,
                final_express_pages: std::collections::HashMap::new(),
                final_express_part_tainted: false,
            }),
        }
    }

    /// Create an in-memory ledger committer for `-o s3://` runs (persistence is
    /// handled asynchronously by `S3Output` via `_checkpoint`).
    pub fn new_s3(
        run_tag: String,
        identity: CheckpointIdentity,
        first_part: usize,
        initial_seq: u64,
        existing_chunks: Vec<CommittedChunk>,
        rotate_rows: usize,
    ) -> Self {
        let next_chunk_id = existing_chunks
            .iter()
            .map(|c| c.chunk_id.saturating_add(1))
            .max()
            .unwrap_or(1);
        let base_chunk_count = existing_chunks.len();
        Self {
            dir: None,
            run_tag,
            identity,
            rotate_rows: rotate_rows.max(1),
            express_dir_tree: std::sync::atomic::AtomicBool::new(false),
            non_resumable: std::sync::atomic::AtomicBool::new(false),
            next_part_index: std::sync::atomic::AtomicUsize::new(first_part),
            initial_wal_len: None,
            state: std::sync::Mutex::new(LedgerState {
                seq: initial_seq,
                next_chunk_id,
                chunks: existing_chunks,
                base_chunk_count,
                published_this_run: Vec::new(),
                list_tracker: ListWalTracker::default(),
                wal_file: None,
                wal_len: 0,
                final_express_pages: std::collections::HashMap::new(),
                final_express_part_tainted: false,
            }),
        }
    }

    pub fn with_express_dir_tree(self, enabled: bool) -> Self {
        self.express_dir_tree.store(enabled, Ordering::Release);
        self.lock_state().list_tracker.set_express_dir_tree(enabled);
        self
    }

    pub fn is_express_dir_tree(&self) -> bool {
        self.express_dir_tree.load(Ordering::Acquire)
    }

    pub fn disable_for_flat_express(&self) {
        self.express_dir_tree.store(false, Ordering::Release);
        self.non_resumable.store(true, Ordering::Release);
        self.lock_state().list_tracker.set_express_dir_tree(false);
    }

    pub fn is_non_resumable(&self) -> bool {
        self.non_resumable.load(Ordering::Acquire)
    }

    pub fn committed_chunks_snapshot(&self) -> Vec<CommittedChunk> {
        self.lock_state().chunks.clone()
    }

    /// Names of part files committed during THIS run (for S3/local rollback
    /// without touching chunks inherited from an earlier resumed checkpoint).
    pub fn parts_committed_this_run(&self) -> Vec<String> {
        let state = self.lock_state();
        state.chunks[state.base_chunk_count..]
            .iter()
            .filter(|c| !c.part_name.is_empty())
            .map(|c| c.part_name.clone())
            .collect()
    }

    #[inline]
    fn lock_state(&self) -> std::sync::MutexGuard<'_, LedgerState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn rotate_rows(&self) -> usize {
        self.rotate_rows
    }

    pub fn alloc_part_index(&self) -> usize {
        self.next_part_index.fetch_add(1, Ordering::Relaxed)
    }

    pub fn next_seq(&self) -> u64 {
        let mut state = self.lock_state();
        state.seq = state.seq.saturating_add(1);
        state.seq
    }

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

    pub fn register_express_subdirs_and_finish(
        &self,
        parent_index: usize,
        children: &[(usize, String)],
        pages_sent: usize,
    ) {
        self.lock_state()
            .list_tracker
            .register_express_subdirs_and_finish(parent_index, children, pages_sent);
    }

    pub fn finish_list_segment(&self, index: usize, sent_cursor: Option<String>) {
        self.lock_state()
            .list_tracker
            .finish_segment(index, sent_cursor);
    }

    pub fn record_final_express_pages(&self, seg_pages: &std::collections::HashMap<u32, usize>) {
        let mut state = self.lock_state();
        for (&seg_id, &pages) in seg_pages {
            *state.final_express_pages.entry(seg_id).or_insert(0) += pages;
        }
    }

    pub fn mark_final_express_part_tainted(&self) {
        self.lock_state().final_express_part_tainted = true;
    }

    pub fn take_final_express_remaining(&self) -> Option<Vec<ResumeRange>> {
        let mut state = self.lock_state();
        if state.final_express_part_tainted {
            if state.chunks.len() == state.base_chunk_count {
                return None;
            }
            let remaining = state.list_tracker.advance_durable_and_remaining_with_pages(
                &std::collections::HashMap::new(),
                &std::collections::HashMap::new(),
            );
            return (!remaining.is_empty()).then_some(remaining);
        }
        let final_pages = std::mem::take(&mut state.final_express_pages);
        let remaining = state.list_tracker.advance_durable_and_remaining_with_pages(
            &std::collections::HashMap::new(),
            &final_pages,
        );
        (!remaining.is_empty()).then_some(remaining)
    }

    /// Record a committed S3 list chunk into the in-memory ledger and return a
    /// [`Checkpoint`] snapshot ready to upload to `<prefix>_checkpoint`.
    pub fn record_s3_list_chunk(
        &self,
        mut chunk: CommittedChunk,
        seg_max_keys: &std::collections::HashMap<u32, String>,
        seg_pages: &std::collections::HashMap<u32, usize>,
    ) -> Checkpoint {
        let mut state = self.lock_state();
        chunk.chunk_id = state.next_chunk_id;
        state.next_chunk_id = state.next_chunk_id.saturating_add(1);
        let chunk = chunk.seal();
        let remaining = state
            .list_tracker
            .advance_durable_and_remaining_with_pages(seg_max_keys, seg_pages);
        state.seq = state.seq.saturating_add(1);
        state.chunks.push(chunk);
        Checkpoint::new(
            self.run_tag.clone(),
            self.identity.clone(),
            state.chunks.clone(),
            remaining,
        )
        .with_seq(state.seq)
    }

    /// Record a committed S3 diff chunk (or zero-row progress advance) into the
    /// ledger and return a [`Checkpoint`] snapshot ready for `<prefix>_checkpoint`.
    pub fn record_s3_diff_chunk(
        &self,
        mut chunk: CommittedChunk,
        resume_after: &str,
    ) -> Checkpoint {
        let mut state = self.lock_state();
        chunk.chunk_id = state.next_chunk_id;
        state.next_chunk_id = state.next_chunk_id.saturating_add(1);
        let chunk = chunk.seal();
        let remaining = vec![ResumeRange {
            start_after: resume_after.to_string(),
            end: None,
            prefix: None,
            end_exclusive: false,
        }];
        state.seq = state.seq.saturating_add(1);
        state.chunks.push(chunk);
        Checkpoint::new(
            self.run_tag.clone(),
            self.identity.clone(),
            state.chunks.clone(),
            remaining,
        )
        .with_seq(state.seq)
    }

    /// Remove an uncommitted S3 chunk from the in-memory ledger when the
    /// remote `PUT _checkpoint` failed and the uploaded part was deleted.
    pub fn unrecord_s3_chunk(&self, chunk_id: u64) {
        let mut state = self.lock_state();
        if let Some(pos) = state.chunks.iter().rposition(|c| c.chunk_id == chunk_id)
            && pos >= state.base_chunk_count
        {
            state.chunks.remove(pos);
        }
    }

    /// Publish a closed local `list -o DIR` part file and append a synced
    /// [`CommittedChunk`] frame to `DIR/_checkpoint`.
    pub fn publish_list_part_and_commit(
        &self,
        mut chunk: CommittedChunk,
        seg_max_keys: &std::collections::HashMap<u32, String>,
        seg_pages: &std::collections::HashMap<u32, usize>,
    ) -> Result<(), String> {
        let dir = self
            .dir
            .as_ref()
            .ok_or_else(|| "local ledger commit called on S3 committer".to_string())?;
        let tmp = tmp_part_path(dir, &self.run_tag, chunk.part_index);
        let meta = std::fs::OpenOptions::new()
            .write(true)
            .open(&tmp)
            .and_then(|f| {
                f.sync_all()?;
                f.metadata()
            })
            .map_err(|e| format!("cannot sync {}: {}", tmp.display(), e))?;
        chunk.part_name = part_file_name(&self.run_tag, chunk.part_index);
        chunk.file_bytes = meta.len();

        let mut state = self.lock_state();
        let mut next_tracker = state.list_tracker.clone();
        let remaining =
            next_tracker.advance_durable_and_remaining_with_pages(seg_max_keys, seg_pages);
        self.publish_renamed_and_append_locked(dir, chunk, &mut state, remaining)?;
        state.list_tracker = next_tracker;
        Ok(())
    }

    /// Publish a closed local `diff -o DIR` part file and append a synced
    /// [`CommittedChunk`] frame to `DIR/_checkpoint`.
    pub fn publish_diff_part_and_commit(
        &self,
        mut chunk: CommittedChunk,
        resume_after: &str,
    ) -> Result<(), String> {
        let dir = self
            .dir
            .as_ref()
            .ok_or_else(|| "local ledger commit called on S3 committer".to_string())?;
        let tmp = tmp_part_path(dir, &self.run_tag, chunk.part_index);
        let meta = std::fs::OpenOptions::new()
            .write(true)
            .open(&tmp)
            .and_then(|f| {
                f.sync_all()?;
                f.metadata()
            })
            .map_err(|e| format!("cannot sync {}: {}", tmp.display(), e))?;
        chunk.part_name = part_file_name(&self.run_tag, chunk.part_index);
        chunk.file_bytes = meta.len();

        let mut state = self.lock_state();
        let remaining = vec![ResumeRange {
            start_after: resume_after.to_string(),
            end: None,
            prefix: None,
            end_exclusive: false,
        }];
        self.publish_renamed_and_append_locked(dir, chunk, &mut state, remaining)
    }

    /// Append a zero-row diff progress [`CommittedChunk`] (`part_name == ""`)
    /// so sparse/equal-only diffs survive `SIGKILL` without losing progress.
    pub fn commit_diff_progress(
        &self,
        mut chunk: CommittedChunk,
        resume_after: &str,
    ) -> Result<(), String> {
        let dir = self
            .dir
            .as_ref()
            .ok_or_else(|| "local ledger commit called on S3 committer".to_string())?;
        chunk.part_name.clear();
        chunk.rows = 0;
        chunk.file_bytes = 0;
        let mut state = self.lock_state();
        let remaining = vec![ResumeRange {
            start_after: resume_after.to_string(),
            end: None,
            prefix: None,
            end_exclusive: false,
        }];
        let next_seq = state.seq.saturating_add(1);
        chunk.chunk_id = state.next_chunk_id;
        let sealed = chunk.seal();
        let mut next_chunks = state.chunks.clone();
        next_chunks.push(sealed);
        self.append_commit_locked(dir, &mut state, next_seq, &next_chunks, &remaining)
            .map_err(|(e, _)| {
                format!(
                    "cannot append ledger commit {}: {}",
                    Checkpoint::path(dir).display(),
                    e
                )
            })?;
        state.seq = next_seq;
        state.next_chunk_id = state.next_chunk_id.saturating_add(1);
        state.chunks = next_chunks;
        Ok(())
    }

    fn append_commit_locked(
        &self,
        dir: &Path,
        state: &mut LedgerState,
        seq: u64,
        chunks: &[CommittedChunk],
        remaining: &[ResumeRange],
    ) -> Result<(), (std::io::Error, bool)> {
        let wal_path = Checkpoint::path(dir);
        let mut buf = Vec::new();
        if state.wal_len == 0 {
            buf.extend_from_slice(LEDGER_MAGIC);
            let header = LedgerRecord::Header {
                schema: CHECKPOINT_LEDGER_SCHEMA.to_string(),
                run_tag: self.run_tag.clone(),
                identity: self.identity.clone(),
                started_at: crate::time_util::format_rfc3339_now(),
            };
            buf.extend_from_slice(&encode_frame(&header).map_err(|e| (e, true))?);
        }
        let commit = LedgerRecord::Commit {
            seq,
            chunks: chunks.to_vec(),
            remaining: remaining.to_vec(),
            committed_at: crate::time_util::format_rfc3339_now(),
        };
        buf.extend_from_slice(&encode_frame(&commit).map_err(|e| (e, true))?);

        if state.wal_len == 0 {
            state.wal_file.take();
            let tmp_path = dir.join(format!(".{}.tmp", CHECKPOINT_FILE));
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
            state.wal_len = buf.len() as u64;
            if let Err(e) = crate::utils::sync_dir(dir) {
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
        dir: &Path,
        mut chunk: CommittedChunk,
        state: &mut LedgerState,
        remaining: Vec<ResumeRange>,
    ) -> Result<(), String> {
        let name = chunk.part_name.clone();
        let tmp = tmp_part_path(dir, &self.run_tag, chunk.part_index);
        let target = dir.join(&name);
        std::fs::rename(&tmp, &target)
            .map_err(|e| format!("cannot commit {}: {}", tmp.display(), e))?;
        if let Err(e) = crate::utils::sync_dir(dir) {
            let _ = std::fs::remove_file(&target);
            return Err(format!("cannot commit {}: {}", tmp.display(), e));
        }

        let next_seq = state.seq.saturating_add(1);
        chunk.chunk_id = state.next_chunk_id;
        let sealed = chunk.seal();
        let mut next_chunks = state.chunks.clone();
        next_chunks.push(sealed);

        if let Err((e, wal_clean)) =
            self.append_commit_locked(dir, state, next_seq, &next_chunks, &remaining)
        {
            if wal_clean {
                let _ = std::fs::remove_file(&target);
                let _ = crate::utils::sync_dir(dir);
            } else {
                state.seq = next_seq;
                state.next_chunk_id = state.next_chunk_id.saturating_add(1);
                state.chunks = next_chunks;
                state.published_this_run.push(target);
            }
            return Err(format!(
                "cannot append ledger commit {}: {}",
                Checkpoint::path(dir).display(),
                e
            ));
        }
        state.seq = next_seq;
        state.next_chunk_id = state.next_chunk_id.saturating_add(1);
        state.chunks = next_chunks;
        state.published_this_run.push(target);
        Ok(())
    }

    /// Undo all local ledger frames and parts published mid-run by THIS run.
    /// Truncates/removes `_checkpoint` BEFORE unlinking any part files.
    pub fn rollback(&self) -> RollbackOutcome {
        let Some(dir) = self.dir.as_ref() else {
            return RollbackOutcome::Reverted;
        };
        let mut state = self.lock_state();
        state.wal_file.take();
        let wal_path = Checkpoint::path(dir);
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
                        "ledger rollback could not remove {}: {} — preserving published parts",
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
                                "ledger rollback could not truncate {}: {} — preserving published parts",
                                wal_path.display(),
                                e
                            );
                            false
                        }
                    },
                    Err(e) => {
                        log::warn!(
                            "ledger rollback could not open {}: {} — preserving published parts",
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
                        "ledger rollback could not stat {}: {} — preserving published parts",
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
            && let Err(e) = crate::utils::sync_dir(dir)
            && removed_wal
        {
            log::warn!(
                "ledger rollback could not sync {} after removing {}: {}",
                dir.display(),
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
        let base_chunk_count = state.base_chunk_count;
        state.chunks.truncate(base_chunk_count);
        if removed_any {
            let _ = crate::utils::sync_dir(dir);
        }
        RollbackOutcome::Reverted
    }

    /// True when this run resumed from an existing checkpoint that already had
    /// committed chunks prior to this invocation.
    pub fn has_prior_parts(&self) -> bool {
        self.lock_state().base_chunk_count > 0
    }
}

/// Typed outcome of [`WalCommitter::rollback`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RollbackOutcome {
    Reverted,
    PreservedWal,
    Inconsistent,
}

#[cfg(test)]
#[path = "checkpoint_tests.rs"]
mod tests;
