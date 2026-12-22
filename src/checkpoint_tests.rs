use super::*;

trait WalCommitterTestExt {
    fn publish_list_part_and_commit(
        &self,
        part_index: usize,
        seg_max_keys: &std::collections::HashMap<u32, String>,
    ) -> Result<(), String>;
}

impl WalCommitterTestExt for WalCommitter {
    fn publish_list_part_and_commit(
        &self,
        part_index: usize,
        seg_max_keys: &std::collections::HashMap<u32, String>,
    ) -> Result<(), String> {
        self.publish_list_part_and_commit_with_totals(
            part_index,
            seg_max_keys,
            &std::collections::HashMap::new(),
            WalTotals::default(),
            &[],
        )
    }
}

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
        prefix_stats: Vec::new(),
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

#[test]
fn wal_prefix_stats_persists_across_resume_and_reads_legacy_wal_without_prefix_stats() {
    let dir = tempfile::tempdir().unwrap();
    let id = identity();
    let base_sketch = vec![crate::core::PrefixSketchEntry {
        prefix: "a/".to_string(),
        objects: 50,
        bytes: 5000,
        est_objects: 50,
    }];
    let wal = WalCommitter::new(dir.path().to_path_buf(), id.clone(), 0, 0, Vec::new(), 1)
        .with_base_prefix_stats(base_sketch);
    wal.init_list_hints([(0usize, String::new(), None, None, false)]);
    wal.start_list_segment(0, true, String::new(), None, None, false);
    std::fs::write(crate::data_map::tmp_part_path(dir.path(), 0), b"PAR1").unwrap();
    let run_sketch = vec![crate::core::PrefixSketchEntry {
        prefix: "b/".to_string(),
        objects: 30,
        bytes: 3000,
        est_objects: 30,
    }];
    wal.publish_list_part_and_commit_with_totals(
        0,
        &std::collections::HashMap::from([(0u32, "b/030".to_string())]),
        &std::collections::HashMap::new(),
        WalTotals {
            objects: 30,
            bytes: 3000,
            ..Default::default()
        },
        &run_sketch,
    )
    .unwrap();
    wal.close_wal_handle();

    let loaded = Checkpoint::load(dir.path(), &id).unwrap();
    assert_eq!(loaded.prefix_stats.len(), 2);
    assert!(
        loaded
            .prefix_stats
            .iter()
            .any(|e| e.prefix == "a/" && e.objects == 50)
    );
    assert!(
        loaded
            .prefix_stats
            .iter()
            .any(|e| e.prefix == "b/" && e.objects == 30)
    );

    // Legacy WAL JSON without `prefix_stats` deserializes cleanly with empty vec.
    let legacy_json = r#"{"type":"commit","seq":1,"committed_at":"2026-01-01T00:00:00Z","part":"part-00000.parquet","remaining":[]}"#;
    let rec: WalRecord = serde_json::from_str(legacy_json).unwrap();
    match rec {
        WalRecord::Commit { prefix_stats, .. } => assert!(prefix_stats.is_empty()),
        other => panic!("unexpected record: {other:?}"),
    }
}

#[test]
fn tainted_express_final_part_on_resume_with_zero_new_parts_returns_none() {
    let dir = tempfile::tempdir().unwrap();
    let wal = WalCommitter::new(
        dir.path().to_path_buf(),
        identity(),
        1,
        1,
        vec!["part-00000.parquet".to_string()],
        10_000,
    )
    .with_express_dir_tree(true);
    wal.init_list_hints([(0usize, String::new(), None, Some("dir/".to_string()), false)]);
    wal.start_list_segment(
        0,
        true,
        String::new(),
        None,
        Some("dir/".to_string()),
        false,
    );
    wal.mark_final_express_part_tainted();
    assert!(
        wal.take_final_express_remaining().is_none(),
        "tainted resumed Express run with 0 newly published parts must return None so rollback reverts to prior checkpoint"
    );
}
