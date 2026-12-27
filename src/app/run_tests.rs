use super::*;
use crate::checkpoint::{CommittedChunk, RollbackOutcome, WalRemoveOutcome};

const TAG: &str = "a1b2c3d4";

fn part(index: usize, rows: usize) -> core::OutputPart {
    core::OutputPart {
        index,
        rows,
        objects: rows,
        data_bytes: (rows as u64) * 10,
        min_key: (rows > 0).then(|| format!("k{index:03}a")),
        max_key: (rows > 0).then(|| format!("k{index:03}z")),
        ..Default::default()
    }
}

fn diff_chunk(
    chunk_id: u64,
    part_index: usize,
    rows: usize,
    objects: usize,
    bytes: u64,
    (equal, changed, unverified): (usize, usize, usize),
) -> CommittedChunk {
    CommittedChunk {
        chunk_id,
        part_index,
        part_name: data_map::part_file_name(TAG, part_index),
        rows,
        file_bytes: (rows as u64) * 10,
        objects,
        folders: 0,
        data_bytes: bytes,
        min_key: (rows > 0).then(|| format!("k{part_index:03}a")),
        max_key: (rows > 0).then(|| format!("k{part_index:03}z")),
        diff: core::DiffCounts {
            left_only: 0,
            right_only: 0,
            changed,
            equal,
            verified_equal: 0,
            unverified,
        },
        prefix_sketch: Vec::new(),
        crc32: 0,
    }
    .seal()
}

#[test]
fn commit_publishes_all_parts_or_none() {
    let dir = tempfile::tempdir().unwrap();
    for i in [0, 1] {
        std::fs::write(data_map::tmp_part_path(dir.path(), TAG, i), b"x").unwrap();
    }
    let empty_set = std::collections::HashSet::new();
    let err = commit_parts_as_chunks(
        dir.path(),
        TAG,
        &[part(0, 1), part(1, 1), part(2, 1)],
        &empty_set,
        true,
        1,
    )
    .unwrap_err();
    assert!(err.contains("cannot commit"), "{}", err);
    for i in [0, 1, 2] {
        assert!(!dir.path().join(data_map::part_file_name(TAG, i)).exists());
    }

    for i in [0, 1] {
        std::fs::write(data_map::tmp_part_path(dir.path(), TAG, i), b"x").unwrap();
    }
    let (published, chunks) = commit_parts_as_chunks(
        dir.path(),
        TAG,
        &[part(0, 1), part(1, 1)],
        &empty_set,
        true,
        1,
    )
    .unwrap();
    assert_eq!(published.len(), 2);
    assert_eq!(chunks.len(), 2);
    assert!(published.iter().all(|p| p.exists()));
    unpublish(dir.path(), &published);
    assert!(published.iter().all(|p| !p.exists()));
}

#[test]
fn empty_parts_are_dropped_unless_completed_dataset_would_be_empty() {
    let dir = tempfile::tempdir().unwrap();
    for i in [0, 1] {
        std::fs::write(data_map::tmp_part_path(dir.path(), TAG, i), b"x").unwrap();
    }
    let empty_set = std::collections::HashSet::new();
    let (published, chunks) = commit_parts_as_chunks(
        dir.path(),
        TAG,
        &[part(0, 0), part(1, 0)],
        &empty_set,
        true,
        1,
    )
    .unwrap();
    assert_eq!(
        published,
        vec![dir.path().join(data_map::part_file_name(TAG, 0))]
    );
    assert_eq!(chunks.len(), 1);
    assert!(!data_map::tmp_part_path(dir.path(), TAG, 1).exists());

    // Interrupted fresh run with 0 rows must NOT commit an empty part.
    let dir2 = tempfile::tempdir().unwrap();
    std::fs::write(data_map::tmp_part_path(dir2.path(), TAG, 0), b"x").unwrap();
    let (published2, chunks2) =
        commit_parts_as_chunks(dir2.path(), TAG, &[part(0, 0)], &empty_set, false, 1).unwrap();
    assert!(published2.is_empty());
    assert!(chunks2.is_empty());
    assert!(!dir2.path().join(data_map::part_file_name(TAG, 0)).exists());
    assert!(!data_map::tmp_part_path(dir2.path(), TAG, 0).exists());
}

// ── Deterministic Fault-Injection Matrix for Local Dataset Commit State Machine ──

struct FaultyCommitOps {
    commit_err: Option<String>,
    save_cp_err: Option<String>,
    write_manifest_err: Option<String>,
    remove_cp_outcome: Result<WalRemoveOutcome, String>,
    rollback_outcome: RollbackOutcome,
    surviving_cp: Option<Checkpoint>,
    new_chunks: Vec<CommittedChunk>,
    // Observable side effects
    published: Vec<PathBuf>,
    unpublished: Vec<PathBuf>,
    manifest_writes: usize,
    manifest_removed: bool,
    dir_cleaned: bool,
    temp_removed: bool,
    wal_closed: bool,
}

impl FaultyCommitOps {
    fn new(new_chunks: Vec<CommittedChunk>) -> Self {
        Self {
            commit_err: None,
            save_cp_err: None,
            write_manifest_err: None,
            remove_cp_outcome: Ok(WalRemoveOutcome::Removed),
            rollback_outcome: RollbackOutcome::Reverted,
            surviving_cp: None,
            new_chunks,
            published: Vec::new(),
            unpublished: Vec::new(),
            manifest_writes: 0,
            manifest_removed: false,
            dir_cleaned: false,
            temp_removed: false,
            wal_closed: false,
        }
    }
}

impl LocalCommitOps for FaultyCommitOps {
    fn commit_parts(
        &mut self,
        dir: &Path,
        run_tag: &str,
        parts: &[core::OutputPart],
        _already_committed: &std::collections::HashSet<usize>,
        _allow_empty_part: bool,
        _next_chunk_id: u64,
    ) -> Result<(Vec<PathBuf>, Vec<CommittedChunk>), String> {
        if let Some(e) = &self.commit_err {
            return Err(e.clone());
        }
        let paths: Vec<PathBuf> = parts
            .iter()
            .map(|p| dir.join(data_map::part_file_name(run_tag, p.index)))
            .collect();
        self.published = paths.clone();
        Ok((paths, self.new_chunks.clone()))
    }

    fn unpublish(&mut self, _dir: &Path, published: &[PathBuf]) {
        self.unpublished.extend(published.iter().cloned());
    }

    fn rollback_wal(&mut self) -> RollbackOutcome {
        self.rollback_outcome
    }

    fn close_wal_handle(&mut self) {
        self.wal_closed = true;
    }

    fn next_wal_seq(&self, fallback: u64) -> u64 {
        fallback
    }

    fn load_checkpoint(
        &self,
        _dir: &Path,
        _identity: &crate::checkpoint::CheckpointIdentity,
    ) -> Option<Checkpoint> {
        self.surviving_cp.clone()
    }

    fn save_checkpoint(
        &mut self,
        _dir: &Path,
        run_tag: String,
        identity: crate::checkpoint::CheckpointIdentity,
        chunks: Vec<CommittedChunk>,
        remaining: Vec<crate::checkpoint::ResumeRange>,
        seq: u64,
    ) -> Result<Checkpoint, String> {
        if let Some(e) = &self.save_cp_err {
            return Err(e.clone());
        }
        Ok(Checkpoint::new(run_tag, identity, chunks, remaining).with_seq(seq))
    }

    fn remove_checkpoint(&mut self, _dir: &Path) -> Result<WalRemoveOutcome, String> {
        self.remove_cp_outcome.clone()
    }

    fn write_manifest(
        &mut self,
        _dir: &Path,
        _result: &RunResult,
        _run_tag: &str,
        _identity: &crate::checkpoint::CheckpointIdentity,
    ) -> Result<(), String> {
        if let Some(e) = &self.write_manifest_err {
            return Err(e.clone());
        }
        self.manifest_writes += 1;
        Ok(())
    }

    fn remove_manifest_file(&mut self, _dir: &Path) {
        self.manifest_removed = true;
    }

    fn remove_temp_parts(&mut self, _dir: &Path, _run_tag: &str, _parts: &[core::OutputPart]) {
        self.temp_removed = true;
    }

    fn cleanup_empty_created_dir(&mut self, _dir: &Path) {
        self.dir_cleaned = true;
    }
}

fn test_identity() -> crate::checkpoint::CheckpointIdentity {
    crate::checkpoint::CheckpointIdentity {
        bucket: "b".into(),
        prefix: String::new(),
        endpoint_url: None,
        delimiter: String::new(),
        max_keys: None,
        versions: false,
        target: None,
        compare: None,
    }
}

fn make_cp(chunks: Vec<CommittedChunk>, ranges: usize) -> Checkpoint {
    Checkpoint::new(
        TAG.to_string(),
        test_identity(),
        chunks,
        (0..ranges)
            .map(|i| crate::checkpoint::ResumeRange {
                start_after: format!("k{i}"),
                end: None,
                prefix: None,
                end_exclusive: false,
            })
            .collect(),
    )
    .with_seq(2)
}

fn assert_result_invariants(res: &RunResult, expect_resumable: bool, expect_refused_warn: bool) {
    assert_eq!(res.ok, res.error.is_none());
    let resume = res
        .resume
        .as_ref()
        .expect("local dir always has resume info");
    assert_eq!(
        resume.checkpoint.is_some(),
        expect_resumable,
        "checkpoint presence mismatch: {:?}",
        res
    );
    if expect_resumable {
        assert!(resume.remaining_ranges > 0);
        assert!(res.resume_command.is_some());
        let hint = res
            .error
            .as_ref()
            .and_then(|e| e.hint.as_deref())
            .unwrap_or("");
        assert!(
            hint.contains("--resume"),
            "resumable failure must advertise --resume in hint: {hint:?}"
        );
    } else {
        assert_eq!(resume.remaining_ranges, 0);
        assert!(res.resume_command.is_none());
        if let Some(hint) = res.error.as_ref().and_then(|e| e.hint.as_deref()) {
            assert!(
                !hint.contains("--resume"),
                "non-resumable failure must NEVER advertise --resume in hint: {hint:?}"
            );
        }
    }
    let has_refused_warn = res
        .warnings
        .iter()
        .any(|w| w.contains("HeadObject was refused"));
    assert_eq!(
        has_refused_warn, expect_refused_warn,
        "refused HeadObject warning mismatch: warnings={:?}, error={:?}",
        res.warnings, res.error
    );
}

#[test]
fn fault_injection_matrix_enforces_local_commit_and_projection_invariants() {
    let dir = Path::new("/tmp/s3tl-fault-matrix");
    let base_result = RunResult::new("diff");
    let window = crate::window::WindowStats::default();
    let plain_data = core::DataSummary::default();

    let prior_chunk = diff_chunk(1, 0, 10, 100, 1000, (90, 0, 2));
    let new_chunk_1 = diff_chunk(2, 1, 5, 25, 250, (20, 3, 1));
    let new_chunk_2 = diff_chunk(3, 2, 7, 25, 250, (20, 2, 2));
    let mid_wal_chunks = vec![
        prior_chunk.clone(),
        diff_chunk(2, 1, 5, 20, 200, (15, 2, 2)),
    ];

    let run_case = |resumed: bool,
                    refused_heads: usize,
                    initial_failure: Option<Failure>,
                    ops: &mut FaultyCommitOps|
     -> RunResult {
        let prior_chunks = if resumed {
            vec![prior_chunk.clone()]
        } else {
            Vec::new()
        };
        let parts = if resumed {
            vec![part(1, 5), part(2, 7)]
        } else {
            vec![part(0, 5), part(1, 7)]
        };
        let proj = RunProjectionInput {
            base_result: &base_result,
            job_mode: RunMode::BiDir,
            output_info: OutputInfo {
                format: "parquet",
                path: Some(dir.display().to_string()),
                glob: Some(format!("{}/part-*.parquet", dir.display())),
                schema: None,
                files: Vec::new(),
                rows: 0,
            },
            dir: Some(dir),
            is_s3_output: false,
            resumed,
            resume_command: "s3tl diff s3://b s3://dst -o /tmp/s3tl-fault-matrix --resume".into(),
            plain_data: &plain_data,
            prior_unverified: if resumed { 2 } else { 0 },
            elapsed_secs: 1.0,
            throttled: 0,
            timeouts: 0,
            window: &window,
            segments_started: 2,
            refused_heads,
            read_amp: (0, 0),
        };
        let ctx = LocalFinalizeContext {
            dir,
            run_tag: TAG.to_string(),
            identity: test_identity(),
            job_mode: RunMode::BiDir,
            resumed,
            prior_seq: resumed.then_some(1),
            prior_chunks: prior_chunks.clone(),
            committed_chunks_so_far: prior_chunks,
            objects_plus_folders: 50,
            parts: &parts,
            progress: Some(ResumeProgress {
                remaining: vec![crate::checkpoint::ResumeRange {
                    start_after: "m".into(),
                    end: None,
                    prefix: None,
                    end_exclusive: false,
                }],
            }),
        };
        finalize_local(ops, ctx, &proj, initial_failure)
    };

    // 1) Happy path (fresh & resumed), including RemovedSyncFailed warning sync.
    for resumed in [false, true] {
        let mut ops = FaultyCommitOps::new(vec![new_chunk_1.clone(), new_chunk_2.clone()]);
        let res = run_case(resumed, 3, None, &mut ops);
        assert!(res.ok);
        assert_eq!(ops.manifest_writes, 1);
        assert!(ops.wal_closed);
        assert_eq!(
            res.output.as_ref().unwrap().rows,
            if resumed { 22 } else { 12 }
        );
        assert_result_invariants(&res, false, true);

        let mut sync_ops = FaultyCommitOps::new(vec![new_chunk_1.clone(), new_chunk_2.clone()]);
        sync_ops.remove_cp_outcome = Ok(WalRemoveOutcome::RemovedSyncFailed("EIO".to_string()));
        let res2 = run_case(resumed, 0, None, &mut sync_ops);
        assert!(res2.ok);
        assert_eq!(
            sync_ops.manifest_writes, 2,
            "must rewrite _manifest.json with sync warning"
        );
        assert!(res2.warnings.iter().any(|w| w.contains("EIO")));
        assert_result_invariants(&res2, false, false);
    }

    // 2) write_manifest failure across all 4 rollback outcomes × {fresh, resumed}.
    for resumed in [false, true] {
        for (rb, has_cp, expect_resumable, expect_refused_warn) in [
            (RollbackOutcome::Reverted, resumed, resumed, false),
            (RollbackOutcome::PreservedWal, true, true, true),
            (RollbackOutcome::PreservedWal, false, false, false),
            (RollbackOutcome::Inconsistent, false, false, false),
        ] {
            let mut ops = FaultyCommitOps::new(vec![new_chunk_1.clone(), new_chunk_2.clone()]);
            ops.write_manifest_err = Some("ENOSPC".into());
            ops.rollback_outcome = rb;
            if has_cp {
                ops.surviving_cp = Some(if rb == RollbackOutcome::PreservedWal {
                    if resumed {
                        make_cp(mid_wal_chunks.clone(), 2)
                    } else {
                        make_cp(vec![diff_chunk(1, 0, 5, 120, 1200, (105, 2, 4))], 2)
                    }
                } else {
                    make_cp(vec![prior_chunk.clone()], 1)
                });
            }
            let res = run_case(resumed, 3, None, &mut ops);
            assert!(!res.ok);
            assert_result_invariants(&res, expect_resumable, expect_refused_warn);
            if !expect_resumable {
                assert_eq!(res.output.as_ref().unwrap().rows, 0);
            }
            if !resumed && rb == RollbackOutcome::Reverted {
                assert!(
                    ops.dir_cleaned,
                    "fresh reverted run must clean empty created dir"
                );
            }
            if rb == RollbackOutcome::PreservedWal && has_cp {
                let extra_part = if resumed {
                    data_map::part_file_name(TAG, 2)
                } else {
                    data_map::part_file_name(TAG, 1)
                };
                assert!(
                    ops.unpublished.iter().any(|p| p.ends_with(&extra_part)),
                    "expected {extra_part} to be unpublished, got {:?}",
                    ops.unpublished
                );
                assert_eq!(res.stats.as_ref().unwrap().objects, 120);
            }
        }
    }

    // 3) Checkpoint::remove failure across all rollback outcomes × {fresh, resumed}.
    for resumed in [false, true] {
        for (rb, has_cp, expect_resumable) in [
            (RollbackOutcome::Reverted, resumed, resumed),
            (RollbackOutcome::PreservedWal, true, true),
            (RollbackOutcome::PreservedWal, false, false),
            (RollbackOutcome::Inconsistent, false, false),
        ] {
            let mut ops = FaultyCommitOps::new(vec![new_chunk_1.clone(), new_chunk_2.clone()]);
            ops.remove_cp_outcome = Err("EACCES".into());
            ops.rollback_outcome = rb;
            if has_cp {
                ops.surviving_cp = Some(if rb == RollbackOutcome::PreservedWal {
                    make_cp(mid_wal_chunks.clone(), 2)
                } else {
                    make_cp(vec![prior_chunk.clone()], 1)
                });
            }
            let expect_warn = rb == RollbackOutcome::PreservedWal && has_cp;
            let res = run_case(resumed, 3, None, &mut ops);
            assert!(!res.ok);
            assert!(
                ops.manifest_removed,
                "_manifest.json must be removed when checkpoint deletion fails"
            );
            assert_result_invariants(&res, expect_resumable, expect_warn);
        }
    }

    // 4) Interrupted run with Checkpoint::save failure & access_denied suppression of refused_warning.
    {
        let mut ops = FaultyCommitOps::new(vec![new_chunk_1.clone()]);
        ops.save_cp_err = Some("EIO".into());
        ops.rollback_outcome = RollbackOutcome::Inconsistent;
        let res = run_case(false, 4, Some(Failure::interrupted("ctrl-c")), &mut ops);
        assert!(!res.ok);
        assert_result_invariants(&res, false, false);
    }
    {
        let mut ops = FaultyCommitOps::new(vec![new_chunk_1.clone()]);
        let access_denied = Failure::from_error_kind(
            crate::error::ErrorKind::AccessDenied,
            "cannot HeadObject bucket",
        );
        let res = run_case(false, 5, Some(access_denied), &mut ops);
        assert!(!res.ok);
        assert_eq!(res.error.as_ref().unwrap().code, "auth.access_denied");
        assert_result_invariants(&res, true, false);
    }

    // 5) ExitCode::Output (e.g. ENOSPC disk full) on a fresh run with a surviving
    //    mid-run ledger must preserve the synced ledger and committed parts for `--resume`.
    {
        let mut ops = FaultyCommitOps::new(vec![]);
        ops.surviving_cp = Some(make_cp(
            vec![diff_chunk(1, 0, 5, 120, 1200, (105, 2, 4))],
            2,
        ));
        ops.rollback_outcome = RollbackOutcome::Reverted;
        let res = run_case(
            false,
            6,
            Some(Failure::output("No space left on device (os error 28)")),
            &mut ops,
        );
        assert!(!res.ok);
        assert_eq!(res.exit_code, ExitCode::Output.code());
        assert!(!ops.dir_cleaned);
        assert!(ops.unpublished.is_empty());
        assert_eq!(res.stats.as_ref().unwrap().objects, 120);
        assert_result_invariants(&res, true, true);
    }
    // Without any surviving ledger (failed before first commit), ExitCode::Output still cleans up.
    {
        let mut ops = FaultyCommitOps::new(vec![]);
        ops.surviving_cp = None;
        ops.rollback_outcome = RollbackOutcome::Reverted;
        let res = run_case(
            false,
            7,
            Some(Failure::output("No space left on device (os error 28)")),
            &mut ops,
        );
        assert!(!res.ok);
        assert!(ops.dir_cleaned);
        assert_result_invariants(&res, false, false);
    }
}
