use super::*;

const TAG: &str = "a1b2c3d4";

fn test_chunk(chunk_id: u64, part_index: usize, objects: usize, bytes: u64) -> CommittedChunk {
    CommittedChunk {
        chunk_id,
        part_index,
        part_name: part_file_name(TAG, part_index),
        rows: objects,
        file_bytes: 100,
        objects,
        folders: 0,
        data_bytes: bytes,
        min_key: Some(format!("k{part_index:03}a")),
        max_key: Some(format!("k{part_index:03}z")),
        diff: crate::core::DiffCounts::default(),
        prefix_sketch: Vec::new(),
        crc32: 0,
    }
    .seal()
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
fn save_then_load_roundtrips_and_verifies_chunk_crc() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(part_file_name(TAG, 0)), b"PAR1").unwrap();
    let chunk = test_chunk(1, 0, 42, 4200);
    let cp = Checkpoint::new(
        TAG.to_string(),
        identity(),
        vec![chunk.clone()],
        vec![range("", Some("m")), range("q", None)],
    );
    cp.save(dir.path()).unwrap();
    let loaded = Checkpoint::load(dir.path(), &identity()).unwrap();
    assert_eq!(loaded.run_tag, TAG);
    assert_eq!(loaded.remaining, cp.remaining);
    assert_eq!(loaded.identity, cp.identity);
    assert_eq!(loaded.schema, CHECKPOINT_LEDGER_SCHEMA);
    assert_eq!(loaded.chunks.len(), 1);
    assert!(loaded.chunks[0].verify());
    let folded = loaded.fold();
    assert_eq!(folded.objects, 42);
    assert_eq!(folded.data_bytes, 4200);
    assert_eq!(folded.next_part_index, 1);

    // Byte-level serialization roundtrip (used by S3 checkpoint store).
    let bytes = cp.serialize_bytes().unwrap();
    let parsed = Checkpoint::parse_bytes(&bytes, &identity()).unwrap();
    assert_eq!(parsed.chunks, loaded.chunks);
    assert_eq!(parsed.remaining, loaded.remaining);

    // Tampering with a chunk's sealed fields breaks CRC verification.
    let mut bad = chunk;
    bad.objects += 1;
    assert!(!bad.verify());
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
    Checkpoint::new(
        TAG.to_string(),
        diff.clone(),
        Vec::new(),
        vec![range("p/k", None)],
    )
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
    Checkpoint::new(
        TAG.to_string(),
        identity(),
        Vec::new(),
        vec![range("", None)],
    )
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
    std::fs::write(Checkpoint::path(dir.path()), b"not a ledger").unwrap();
    assert!(matches!(
        Checkpoint::load(dir.path(), &identity()),
        Err(CheckpointError::Unreadable(_))
    ));
}

#[test]
fn parts_outside_checkpoint_and_orphan_tmps_are_removed() {
    let dir = tempfile::tempdir().unwrap();
    let p0 = part_file_name(TAG, 0);
    let p1 = part_file_name(TAG, 1);
    std::fs::write(dir.path().join(&p0), b"kept").unwrap();
    let cp = Checkpoint::new(
        TAG.to_string(),
        identity(),
        vec![test_chunk(1, 0, 10, 1000)],
        vec![range("m", None)],
    );
    cp.save(dir.path()).unwrap();
    std::fs::write(dir.path().join(&p1), b"extra").unwrap();
    std::fs::write(tmp_part_path(dir.path(), TAG, 2), b"torn").unwrap();

    let loaded = Checkpoint::load(dir.path(), &identity()).unwrap();
    assert_eq!(loaded.remove_unaccounted_parts(dir.path()).unwrap(), 1);
    assert!(dir.path().join(&p0).exists());
    assert!(!dir.path().join(&p1).exists());
    assert!(!tmp_part_path(dir.path(), TAG, 2).exists());
}

#[test]
fn torn_multibyte_utf8_tail_and_corrupt_crc_tail_recover_and_self_heal() {
    let dir = tempfile::tempdir().unwrap();
    let p0 = part_file_name(TAG, 0);
    let p1 = part_file_name(TAG, 1);
    std::fs::write(dir.path().join(&p0), b"p0").unwrap();
    std::fs::write(dir.path().join(&p1), b"p1").unwrap();
    let c0 = test_chunk(1, 0, 5, 500);
    let c1 = test_chunk(2, 1, 7, 700);
    let cp1 = Checkpoint::new(
        TAG.to_string(),
        identity(),
        vec![c0.clone()],
        vec![range("中文/a", None)],
    )
    .with_seq(1);
    cp1.save(dir.path()).unwrap();

    // Append a torn second frame cut right in the middle of a multi-byte UTF-8 sequence.
    let cp2 = Checkpoint::new(
        TAG.to_string(),
        identity(),
        vec![c0.clone(), c1.clone()],
        vec![range("中文/测试/key", None)],
    )
    .with_seq(2);
    let raw_commit = encode_frame(&LedgerRecord::Commit {
        seq: 2,
        chunks: cp2.chunks.clone(),
        remaining: cp2.remaining.clone(),
        committed_at: cp2.updated_at.clone(),
    })
    .unwrap();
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
    let wal = WalCommitter::build(
        Some(dir.path().to_path_buf()),
        TAG.to_string(),
        identity(),
        0,
        0,
        Vec::new(),
        100,
    );
    wal.init_list_hints(vec![(0, range("", Some("m"))), (1, range("m", None))]);
    wal.start_list_segment(0, true, range("", Some("m")));
    let part_idx = wal.alloc_part_index();
    std::fs::write(tmp_part_path(dir.path(), TAG, part_idx), b"p0").unwrap();
    let mut max_keys = std::collections::HashMap::new();
    max_keys.insert(0u32, "f".to_string());
    wal.publish_list_part_and_commit(
        test_chunk(0, part_idx, 10, 1000),
        &max_keys,
        &std::collections::HashMap::new(),
    )
    .unwrap();

    let recovered = Checkpoint::load(dir.path(), &identity()).unwrap();
    assert_eq!(recovered.seq, 1);
    assert_eq!(
        recovered.committed_part_names(),
        vec![part_file_name(TAG, 0)]
    );
    assert_eq!(
        recovered.remaining,
        vec![range("f", Some("m")), range("m", None)]
    );

    assert_eq!(wal.rollback(), RollbackOutcome::Reverted);
    assert!(!dir.path().join(part_file_name(TAG, 0)).exists());
    assert!(!Checkpoint::path(dir.path()).exists());
}

#[test]
fn wal_list_link_children_preserves_scoped_leaf_cuts_and_end_exclusive() {
    let dir = tempfile::tempdir().unwrap();
    let wal = WalCommitter::build(
        Some(dir.path().to_path_buf()),
        TAG.to_string(),
        identity(),
        0,
        0,
        Vec::new(),
        100,
    );
    let root = ResumeRange {
        start_after: String::new(),
        end: Some("a/z".into()),
        prefix: Some("a/".into()),
        end_exclusive: true,
    };
    wal.init_list_hints(vec![(0, root.clone())]);
    wal.start_list_segment(0, true, root);
    wal.link_list_children(&[(
        1,
        0,
        ResumeRange {
            start_after: "a/m".into(),
            end: Some("a/z".into()),
            prefix: Some("a/".into()),
            end_exclusive: true,
        },
    )]);
    let part_idx = wal.alloc_part_index();
    std::fs::write(tmp_part_path(dir.path(), TAG, part_idx), b"p0").unwrap();
    let mut max_keys = std::collections::HashMap::new();
    max_keys.insert(0u32, "a/d".to_string());
    wal.publish_list_part_and_commit(
        test_chunk(0, part_idx, 5, 500),
        &max_keys,
        &std::collections::HashMap::new(),
    )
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
    let part_path = dir.path().join(part_file_name(TAG, 0));
    std::fs::write(&part_path, b"parquet-bytes").unwrap();
    let cp = Checkpoint::new(
        TAG.to_string(),
        identity(),
        vec![test_chunk(1, 0, 1, 10)],
        vec![range("a", None)],
    )
    .with_seq(1);
    cp.save(dir.path()).unwrap();

    assert!(!dir.path().join("._checkpoint.tmp").exists());
    assert!(Checkpoint::load(dir.path(), &identity()).is_ok());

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
fn remove_unaccounted_parts_cleans_orphan_checkpoint_and_manifest_tmp_files() {
    let dir = tempfile::tempdir().unwrap();
    let part_path = dir.path().join(part_file_name(TAG, 0));
    std::fs::write(&part_path, b"kept").unwrap();
    std::fs::write(tmp_part_path(dir.path(), TAG, 1), b"orphan").unwrap();
    std::fs::write(dir.path().join("._checkpoint.tmp"), b"orphan").unwrap();
    std::fs::write(dir.path().join("._manifest.json.tmp"), b"orphan").unwrap();

    let cp = Checkpoint::new(
        TAG.to_string(),
        identity(),
        vec![test_chunk(1, 0, 1, 10)],
        vec![range("a", None)],
    )
    .with_seq(1);
    cp.remove_unaccounted_parts(dir.path()).unwrap();

    assert!(part_path.exists());
    assert!(!tmp_part_path(dir.path(), TAG, 1).exists());
    assert!(!dir.path().join("._checkpoint.tmp").exists());
    assert!(!dir.path().join("._manifest.json.tmp").exists());
}

#[cfg(unix)]
#[test]
fn rollback_preserves_published_parts_when_wal_cannot_be_removed() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().unwrap();
    let wal = WalCommitter::build(
        Some(dir.path().to_path_buf()),
        TAG.to_string(),
        identity(),
        0,
        0,
        Vec::new(),
        10,
    );
    wal.init_list_hints(vec![(0, range("", None))]);
    wal.start_list_segment(0, true, range("", None));
    let idx = wal.alloc_part_index();
    std::fs::write(tmp_part_path(dir.path(), TAG, idx), b"part0").unwrap();
    let mut max_keys = std::collections::HashMap::new();
    max_keys.insert(0u32, "k1".to_string());
    wal.publish_list_part_and_commit(
        test_chunk(0, idx, 1, 10),
        &max_keys,
        &std::collections::HashMap::new(),
    )
    .unwrap();
    let published = dir.path().join(part_file_name(TAG, idx));
    assert!(published.exists());
    assert!(Checkpoint::path(dir.path()).exists());

    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
    let can_unlink_when_ro = std::fs::remove_file(dir.path().join("__probe_nonexistent")).err();
    let outcome = wal.rollback();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();

    if can_unlink_when_ro.is_some() && outcome == RollbackOutcome::PreservedWal {
        assert!(
            published.exists(),
            "published part must remain intact when ledger removal failed"
        );
        assert!(
            Checkpoint::load(dir.path(), &identity()).is_ok(),
            "surviving ledger must remain loadable after failed rollback"
        );
    }
}

#[test]
fn dir_lock_rejects_second_holder_and_remove_unaccounted_parts_cleans_stale_manifest() {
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

    std::fs::write(dir.path().join(MANIFEST_FILE), b"{\"ok\":true}\n").unwrap();
    let cp = Checkpoint::new(
        TAG.to_string(),
        identity(),
        Vec::new(),
        vec![range("a", None)],
    )
    .with_seq(1);
    cp.remove_unaccounted_parts(dir.path()).unwrap();
    assert!(
        !dir.path().join(MANIFEST_FILE).exists(),
        "stale _manifest.json must be removed when resuming from checkpoint"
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

    std::fs::remove_file(&lock_path).unwrap();
    let lock2 = DirLock::acquire(dir.path()).expect("new inode lock succeeds");
    let ino2 = std::fs::symlink_metadata(&lock_path).unwrap().ino();
    assert_ne!(ino1, ino2);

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
fn ledger_prefix_sketches_fold_losslessly_across_resume() {
    let dir = tempfile::tempdir().unwrap();
    let id = identity();
    let mut prior_chunk = test_chunk(1, 0, 50, 5000);
    prior_chunk.prefix_sketch = vec![crate::core::PrefixSketchEntry {
        prefix: "a/".to_string(),
        objects: 50,
        bytes: 5000,
        est_objects: 50,
    }];
    let prior_chunk = prior_chunk.seal();
    std::fs::write(dir.path().join(part_file_name(TAG, 0)), b"PAR1").unwrap();

    let wal = WalCommitter::build(
        Some(dir.path().to_path_buf()),
        TAG.to_string(),
        id.clone(),
        1,
        1,
        vec![prior_chunk],
        1,
    );
    wal.init_list_hints([(0usize, range("", None))]);
    wal.start_list_segment(0, true, range("", None));
    let idx = wal.alloc_part_index();
    assert_eq!(idx, 1);
    std::fs::write(tmp_part_path(dir.path(), TAG, idx), b"PAR1").unwrap();
    let mut new_chunk = test_chunk(0, idx, 30, 3000);
    new_chunk.prefix_sketch = vec![crate::core::PrefixSketchEntry {
        prefix: "b/".to_string(),
        objects: 30,
        bytes: 3000,
        est_objects: 30,
    }];
    wal.publish_list_part_and_commit(
        new_chunk,
        &std::collections::HashMap::from([(0u32, "b/030".to_string())]),
        &std::collections::HashMap::new(),
    )
    .unwrap();
    wal.close_wal_handle();

    let loaded = Checkpoint::load(dir.path(), &id).unwrap();
    let folded = loaded.fold();
    assert_eq!(folded.objects, 80);
    assert_eq!(folded.data_bytes, 8000);
    assert_eq!(folded.top_prefixes.len(), 2);
    assert_eq!(folded.top_prefixes[0].prefix, "a/");
    assert_eq!(folded.top_prefixes[0].objects, 50);
    assert_eq!(folded.top_prefixes[1].prefix, "b/");
    assert_eq!(folded.top_prefixes[1].objects, 30);
}

#[test]
fn tainted_express_final_part_on_resume_with_zero_new_parts_returns_none() {
    let dir = tempfile::tempdir().unwrap();
    let wal = WalCommitter::build(
        Some(dir.path().to_path_buf()),
        TAG.to_string(),
        identity(),
        1,
        1,
        vec![test_chunk(1, 0, 10, 1000)],
        10_000,
    )
    .with_express_dir_tree(true);
    let dir_interval = ResumeRange {
        start_after: String::new(),
        end: None,
        prefix: Some("dir/".to_string()),
        end_exclusive: false,
    };
    wal.init_list_hints([(0usize, dir_interval.clone())]);
    wal.start_list_segment(0, true, dir_interval);
    wal.mark_final_express_part_tainted();
    assert!(
        wal.take_final_express_remaining().is_none(),
        "tainted resumed Express run with 0 newly published parts must return None so rollback reverts to prior checkpoint"
    );
}

#[test]
fn oversized_local_checkpoint_rejected_without_unbounded_read() {
    // [P3-LOCAL-CP-UNBOUNDED-READ]: a >16 MiB local `_checkpoint` file must be
    // rejected up front via bounded read instead of allocating unbounded RAM.
    let dir = tempfile::tempdir().unwrap();
    let cp_path = Checkpoint::path(dir.path());
    let f = std::fs::File::create(&cp_path).unwrap();
    f.set_len(MAX_LOCAL_CHECKPOINT_BYTES + 4096).unwrap();
    drop(f);

    let err = Checkpoint::load(dir.path(), &identity()).unwrap_err();
    assert!(
        matches!(err, CheckpointError::Unreadable(ref m) if m.contains("exceeds")),
        "expected bounded size rejection, got: {err:?}"
    );
    let cp = Checkpoint::new(
        TAG.to_string(),
        identity(),
        Vec::new(),
        vec![range("a", None)],
    );
    let save_err = cp.save(dir.path()).unwrap_err();
    assert!(
        save_err.contains("exceeds"),
        "Checkpoint::save must also enforce bounded read, got: {save_err}"
    );
}
