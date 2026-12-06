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
    /// not yet exist) and sync the file to disk.
    pub fn append_commit(
        dir: &Path,
        identity: &CheckpointIdentity,
        parts: &[String],
        remaining: &[ResumeRange],
    ) -> std::io::Result<()> {
        use std::io::Write;
        let path = Self::path(dir);
        let existed = path.exists();
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        if !existed {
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
        let mut latest_commit: Option<(Vec<String>, Vec<ResumeRange>, String)> = None;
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
                    parts,
                    remaining,
                    committed_at,
                }) => {
                    if header_identity.is_none() {
                        return Err(CheckpointError::Unreadable(
                            "WAL commit record appeared before header".to_string(),
                        ));
                    }
                    latest_commit = Some((parts, remaining, committed_at));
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
        let Some((parts, remaining, updated_at)) = latest_commit else {
            return Err(CheckpointError::Missing);
        };
        Ok(Checkpoint {
            schema: CHECKPOINT_SCHEMA.to_string(),
            identity,
            remaining,
            updated_at,
            parts: Some(parts),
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
}

pub const CHECKPOINT_SCHEMA: &str = "s3tl.checkpoint/1";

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
        }
    }

    /// The checkpoint, accounting for the committed parts of `dir`.
    pub fn with_parts_of(mut self, dir: &Path) -> Self {
        self.parts = Some(part_files(dir).into_iter().map(|(_, name)| name).collect());
        self
    }

    /// Remove the committed parts of `dir` this checkpoint does not account
    /// for (see `parts`) and any orphaned `.part-*.parquet.tmp` files left
    /// behind by a hard crash; returns how many committed parts were removed.
    /// A checkpoint without the list (written before 1.13) removes no committed parts.
    pub fn remove_unaccounted_parts(&self, dir: &Path) -> usize {
        let mut touched = false;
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

    /// Load the checkpoint of `dir` and check it belongs to `identity`.
    /// Falls back to replaying `_manifest.jsonl` (`ManifestWal`) if
    /// `_checkpoint.json` is missing after an abrupt crash (`SIGKILL`/OOM).
    pub fn load(dir: &Path, identity: &CheckpointIdentity) -> Result<Self, CheckpointError> {
        let path = Self::path(dir);
        let content = match std::fs::read_to_string(&path) {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return ManifestWal::recover(dir, identity);
            }
            Err(e) => return Err(CheckpointError::Unreadable(e.to_string())),
        };
        let cp: Checkpoint = serde_json::from_str(&content)
            .map_err(|e| CheckpointError::Unreadable(e.to_string()))?;
        if cp.schema != CHECKPOINT_SCHEMA {
            return Err(CheckpointError::Unreadable(format!(
                "unsupported schema '{}'",
                cp.schema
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

    /// Write atomically and durably: append commit to `_manifest.jsonl` WAL,
    /// then write `_checkpoint.json` via temp file + fsync + rename + dir sync.
    /// A crash at any point leaves either the previous checkpoint or the WAL intact.
    pub fn save(&self, dir: &Path) -> Result<(), String> {
        if let Some(parts) = &self.parts {
            let _ = ManifestWal::append_commit(dir, &self.identity, parts, &self.remaining);
        }
        let path = Self::path(dir);
        let tmp = dir.join(format!("{}.tmp", CHECKPOINT_FILE));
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
            format!("could not write checkpoint {}: {}", path.display(), e)
        })
    }

    /// Remove the checkpoint and WAL of `dir` (a finished run). Missing is fine.
    pub fn remove(dir: &Path) -> Result<(), String> {
        let mut removed_any = false;
        match std::fs::remove_file(Self::path(dir)) {
            Ok(()) => removed_any = true,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.to_string()),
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
}
