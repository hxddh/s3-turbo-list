use super::*;

fn part(index: usize, rows: usize) -> core::OutputPart {
    core::OutputPart { index, rows }
}

#[test]
fn commit_publishes_all_parts_or_none() {
    let dir = tempfile::tempdir().unwrap();
    for i in [0, 1] {
        std::fs::write(data_map::tmp_part_path(dir.path(), i), b"x").unwrap();
    }
    // Part 2's temp file is missing: its commit fails after 0 and 1
    // were renamed, and both must be taken back.
    let err = commit_parts(dir.path(), &[part(0, 1), part(1, 1), part(2, 1)], true).unwrap_err();
    assert!(err.contains("cannot commit"), "{}", err);
    for i in [0, 1, 2] {
        assert!(!dir.path().join(data_map::part_file_name(i)).exists());
    }

    for i in [0, 1] {
        std::fs::write(data_map::tmp_part_path(dir.path(), i), b"x").unwrap();
    }
    let published = commit_parts(dir.path(), &[part(0, 1), part(1, 1)], true).unwrap();
    assert_eq!(published.len(), 2);
    assert!(published.iter().all(|p| p.exists()));
    unpublish(dir.path(), &published);
    assert!(published.iter().all(|p| !p.exists()));
}

#[test]
fn empty_parts_are_dropped_unless_completed_dataset_would_be_empty() {
    let dir = tempfile::tempdir().unwrap();
    for i in [0, 1] {
        std::fs::write(data_map::tmp_part_path(dir.path(), i), b"x").unwrap();
    }
    let published = commit_parts(dir.path(), &[part(0, 0), part(1, 0)], true).unwrap();
    assert_eq!(
        published,
        vec![dir.path().join(data_map::part_file_name(0))]
    );
    assert!(!data_map::tmp_part_path(dir.path(), 1).exists());

    // Interrupted fresh run with 0 rows must NOT commit an empty part-00000.parquet.
    let dir2 = tempfile::tempdir().unwrap();
    std::fs::write(data_map::tmp_part_path(dir2.path(), 0), b"x").unwrap();
    let published2 = commit_parts(dir2.path(), &[part(0, 0)], false).unwrap();
    assert!(published2.is_empty());
    assert!(!dir2.path().join(data_map::part_file_name(0)).exists());
    assert!(!data_map::tmp_part_path(dir2.path(), 0).exists());
}

// ── Deterministic Fault-Injection Matrix for Local Dataset Commit State Machine ──

struct FaultyCommitOps {
    commit_err: Option<String>,
    save_cp_err: Option<String>,
    write_result_err: Option<String>,
    remove_cp_outcome: Result<crate::checkpoint::WalRemoveOutcome, String>,
    rollback_outcome: crate::checkpoint::RollbackOutcome,
    surviving_cp: Option<Checkpoint>,
    prior_files: Vec<FileInfo>,
    new_files: Vec<FileInfo>,
    // Observable side effects
    published: Vec<PathBuf>,
    unpublished: Vec<PathBuf>,
    result_writes: usize,
    result_removed: bool,
    dir_cleaned: bool,
    temp_removed: bool,
    wal_closed: bool,
}

impl FaultyCommitOps {
    fn new(prior_files: Vec<FileInfo>, new_files: Vec<FileInfo>) -> Self {
        Self {
            commit_err: None,
            save_cp_err: None,
            write_result_err: None,
            remove_cp_outcome: Ok(crate::checkpoint::WalRemoveOutcome::Removed),
            rollback_outcome: crate::checkpoint::RollbackOutcome::Reverted,
            surviving_cp: None,
            prior_files,
            new_files,
            published: Vec::new(),
            unpublished: Vec::new(),
            result_writes: 0,
            result_removed: false,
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
        parts: &[core::OutputPart],
        _allow_empty_part: bool,
    ) -> Result<Vec<PathBuf>, String> {
        if let Some(e) = &self.commit_err {
            return Err(e.clone());
        }
        let paths: Vec<PathBuf> = parts
            .iter()
            .map(|p| dir.join(data_map::part_file_name(p.index)))
            .collect();
        self.published = paths.clone();
        Ok(paths)
    }

    fn unpublish(&mut self, _dir: &Path, published: &[PathBuf]) {
        self.unpublished.extend(published.iter().cloned());
    }

    fn rollback_wal(&mut self) -> crate::checkpoint::RollbackOutcome {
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
        identity: crate::checkpoint::CheckpointIdentity,
        remaining: Vec<crate::checkpoint::ResumeRange>,
        seq: u64,
        totals: crate::checkpoint::WalTotals,
        prefix_stats: Vec<crate::core::PrefixSketchEntry>,
    ) -> Result<Checkpoint, String> {
        if let Some(e) = &self.save_cp_err {
            return Err(e.clone());
        }
        let mut names: Vec<String> = self
            .prior_files
            .iter()
            .chain(&self.new_files)
            .filter_map(|f| {
                Path::new(&f.path)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .map(str::to_string)
            })
            .collect();
        names.sort();
        let mut cp = Checkpoint::new(identity, remaining)
            .with_seq(seq)
            .with_totals(totals)
            .with_prefix_stats(prefix_stats);
        cp.parts = Some(names);
        Ok(cp)
    }

    fn remove_checkpoint(
        &mut self,
        _dir: &Path,
    ) -> Result<crate::checkpoint::WalRemoveOutcome, String> {
        self.remove_cp_outcome.clone()
    }

    fn write_result(&mut self, _dir: &Path, _result: &RunResult) -> Result<(), String> {
        if let Some(e) = &self.write_result_err {
            return Err(e.clone());
        }
        self.result_writes += 1;
        Ok(())
    }

    fn remove_result_file(&mut self, _dir: &Path) {
        self.result_removed = true;
    }

    fn remove_temp_parts(&mut self, _dir: &Path, _parts: &[core::OutputPart]) {
        self.temp_removed = true;
    }

    fn cleanup_empty_created_dir(&mut self, _dir: &Path) {
        self.dir_cleaned = true;
    }

    fn committed_files(&self, _dir: &Path) -> Vec<FileInfo> {
        let unpub: std::collections::HashSet<&Path> =
            self.unpublished.iter().map(PathBuf::as_path).collect();
        self.prior_files
            .iter()
            .chain(if self.published.is_empty() {
                &[][..]
            } else {
                &self.new_files[..]
            })
            .filter(|f| !unpub.contains(Path::new(&f.path)))
            .cloned()
            .collect()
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

fn make_cp(parts: &[&str], totals: crate::checkpoint::WalTotals, ranges: usize) -> Checkpoint {
    let mut cp = Checkpoint::new(
        test_identity(),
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
    .with_totals(totals);
    cp.parts = Some(parts.iter().map(|s| (*s).to_string()).collect());
    cp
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
    use crate::checkpoint::{RollbackOutcome, WalRemoveOutcome, WalTotals};

    let dir = Path::new("/tmp/s3tl-fault-matrix");
    let base_result = RunResult::new("diff");
    let window = crate::window::WindowStats::default();
    let prior_totals = WalTotals {
        objects: 100,
        bytes: 1000,
        equal: 90,
        unverified: 2,
        ..Default::default()
    };
    let run_totals = WalTotals {
        objects: 50,
        bytes: 500,
        equal: 40,
        changed: 5,
        unverified: 3,
        ..Default::default()
    };
    let mid_wal_totals = WalTotals {
        objects: 120,
        bytes: 1200,
        equal: 105,
        changed: 2,
        unverified: 4,
        ..Default::default()
    };
    let prior_file = FileInfo {
        path: dir.join("part-00000.parquet").display().to_string(),
        rows: 10,
        bytes: 100,
    };
    let new_file_1 = FileInfo {
        path: dir.join("part-00001.parquet").display().to_string(),
        rows: 5,
        bytes: 50,
    };
    let new_file_2 = FileInfo {
        path: dir.join("part-00002.parquet").display().to_string(),
        rows: 7,
        bytes: 70,
    };

    let run_case = |resumed: bool,
                    refused_heads: usize,
                    initial_failure: Option<Failure>,
                    ops: &mut FaultyCommitOps|
     -> (RunResult, bool) {
        let p_totals = if resumed {
            prior_totals
        } else {
            WalTotals::default()
        };
        let first_part = if resumed { 1 } else { 0 };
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
                files: Vec::new(),
                rows: 0,
            },
            dir: Some(dir),
            is_s3_output: false,
            resumed,
            prior_totals: p_totals,
            run_totals,
            prior_prefix_stats: &[],
            rows_written: 12,
            first_part,
            has_diff_data: true,
            elapsed_secs: 1.0,
            throttled: 0,
            timeouts: 0,
            top_prefixes: &[],
            window: &window,
            segments_started: 2,
            refused_heads,
        };
        let ctx = LocalFinalizeContext {
            dir,
            identity: test_identity(),
            job_mode: RunMode::BiDir,
            resumed,
            prior_seq: resumed.then_some(1),
            cumulative_totals: p_totals.saturating_add(run_totals),
            cumulative_prefix_stats: &[],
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
        let mut ops = FaultyCommitOps::new(
            if resumed {
                vec![prior_file.clone()]
            } else {
                vec![]
            },
            vec![new_file_1.clone(), new_file_2.clone()],
        );
        let (res, write_on_emit) = run_case(resumed, 3, None, &mut ops);
        assert!(res.ok);
        assert!(!write_on_emit);
        assert_eq!(ops.result_writes, 1);
        assert!(ops.wal_closed);
        assert_eq!(res.output.as_ref().unwrap().rows, 12);
        assert_result_invariants(&res, false, true);

        let mut sync_ops = FaultyCommitOps::new(
            if resumed {
                vec![prior_file.clone()]
            } else {
                vec![]
            },
            vec![new_file_1.clone(), new_file_2.clone()],
        );
        sync_ops.remove_cp_outcome = Ok(WalRemoveOutcome::RemovedSyncFailed("EIO".to_string()));
        let (res2, write_on_emit2) = run_case(resumed, 0, None, &mut sync_ops);
        assert!(res2.ok);
        assert!(!write_on_emit2);
        assert_eq!(
            sync_ops.result_writes, 2,
            "must rewrite _result.json with sync warning"
        );
        assert!(res2.warnings.iter().any(|w| w.contains("EIO")));
        assert_result_invariants(&res2, false, false);
    }

    // 2) write_result_file failure across all 4 rollback outcomes × {fresh, resumed}.
    for resumed in [false, true] {
        for (rb, has_cp, expect_resumable, expect_refused_warn) in [
            (RollbackOutcome::Reverted, resumed, resumed, false),
            (RollbackOutcome::PreservedWal, true, true, true),
            (RollbackOutcome::PreservedWal, false, false, false),
            (RollbackOutcome::Inconsistent, false, false, false),
        ] {
            let mut ops = FaultyCommitOps::new(
                if resumed {
                    vec![prior_file.clone()]
                } else {
                    vec![]
                },
                vec![new_file_1.clone(), new_file_2.clone()],
            );
            ops.write_result_err = Some("ENOSPC".into());
            ops.rollback_outcome = rb;
            if has_cp {
                ops.surviving_cp = Some(if rb == RollbackOutcome::PreservedWal {
                    let kept_parts: &[&str] = if resumed {
                        &["part-00000.parquet", "part-00001.parquet"]
                    } else {
                        &["part-00000.parquet"]
                    };
                    make_cp(kept_parts, mid_wal_totals, 2)
                } else {
                    make_cp(&["part-00000.parquet"], prior_totals, 1)
                });
            }
            let (res, write_on_emit) = run_case(resumed, 3, None, &mut ops);
            assert!(!res.ok);
            assert!(
                !write_on_emit,
                "must not retry _result.json right after write failure"
            );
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
                // The final part outside the surviving WAL must be unpublished.
                let extra_part = if resumed {
                    "part-00002.parquet"
                } else {
                    "part-00001.parquet"
                };
                assert!(
                    ops.unpublished.iter().any(|p| p.ends_with(extra_part)),
                    "expected {extra_part} to be unpublished, got {:?}",
                    ops.unpublished
                );
                assert_eq!(res.stats.as_ref().unwrap().objects, mid_wal_totals.objects);
            }
        }
    }

    // 3) Checkpoint::remove failure across all rollback outcomes × {fresh, resumed}.
    for resumed in [false, true] {
        for (rb, has_cp, expect_resumable, expect_result_removed) in [
            (RollbackOutcome::Reverted, resumed, resumed, !resumed),
            (RollbackOutcome::PreservedWal, true, true, false),
            (RollbackOutcome::PreservedWal, false, false, true),
            (RollbackOutcome::Inconsistent, false, false, true),
        ] {
            let mut ops = FaultyCommitOps::new(
                if resumed {
                    vec![prior_file.clone()]
                } else {
                    vec![]
                },
                vec![new_file_1.clone(), new_file_2.clone()],
            );
            ops.remove_cp_outcome = Err("EACCES".into());
            ops.rollback_outcome = rb;
            if has_cp {
                ops.surviving_cp = Some(if rb == RollbackOutcome::PreservedWal {
                    make_cp(
                        &["part-00000.parquet", "part-00001.parquet"],
                        mid_wal_totals,
                        2,
                    )
                } else {
                    make_cp(&["part-00000.parquet"], prior_totals, 1)
                });
            }
            let expect_warn = rb == RollbackOutcome::PreservedWal && has_cp;
            let (res, write_on_emit) = run_case(resumed, 3, None, &mut ops);
            assert!(!res.ok);
            assert_eq!(write_on_emit, expect_resumable);
            assert_eq!(ops.result_removed, expect_result_removed);
            assert_result_invariants(&res, expect_resumable, expect_warn);
        }
    }

    // 4) Interrupted run with Checkpoint::save failure & access_denied suppression of refused_warning.
    {
        let mut ops = FaultyCommitOps::new(vec![], vec![new_file_1.clone()]);
        ops.save_cp_err = Some("EIO".into());
        ops.rollback_outcome = RollbackOutcome::Inconsistent;
        let (res, write_on_emit) =
            run_case(false, 4, Some(Failure::interrupted("ctrl-c")), &mut ops);
        assert!(!res.ok);
        assert!(!write_on_emit);
        assert_result_invariants(&res, false, false);
    }
    {
        let mut ops = FaultyCommitOps::new(vec![], vec![new_file_1.clone()]);
        let access_denied = Failure::from_error_kind(
            crate::error::ErrorKind::AccessDenied,
            "cannot HeadObject bucket",
        );
        let (res, _) = run_case(false, 5, Some(access_denied), &mut ops);
        assert!(!res.ok);
        assert_eq!(res.error.as_ref().unwrap().code, "auth.access_denied");
        // Even with refused_heads > 0 and checkpoint kept, auth.access_denied must suppress warning.
        assert_result_invariants(&res, true, false);
    }

    // 5) ExitCode::Output (e.g. ENOSPC disk full) on a fresh run with a surviving
    //    mid-run WAL must preserve the synced WAL and committed parts for `--resume`
    //    instead of calling `rollback_wal` and wiping hours of progress.
    {
        let mut ops = FaultyCommitOps::new(vec![prior_file.clone()], vec![]);
        ops.surviving_cp = Some(make_cp(&["part-00000.parquet"], mid_wal_totals, 2));
        ops.rollback_outcome = RollbackOutcome::Reverted;
        let (res, write_on_emit) = run_case(
            false,
            6,
            Some(Failure::output("No space left on device (os error 28)")),
            &mut ops,
        );
        assert!(!res.ok);
        assert_eq!(res.exit_code, ExitCode::Output.code());
        assert!(
            !write_on_emit,
            "must not attempt to write _result.json into a full/failing output dir"
        );
        assert!(
            !ops.dir_cleaned,
            "must not wipe output directory when a surviving WAL exists"
        );
        assert!(ops.unpublished.is_empty());
        assert_eq!(res.stats.as_ref().unwrap().objects, mid_wal_totals.objects);
        assert_result_invariants(&res, true, true);
    }
    // Without any surviving WAL (failed before first commit), ExitCode::Output still cleans up.
    {
        let mut ops = FaultyCommitOps::new(vec![], vec![]);
        ops.surviving_cp = None;
        ops.rollback_outcome = RollbackOutcome::Reverted;
        let (res, write_on_emit) = run_case(
            false,
            7,
            Some(Failure::output("No space left on device (os error 28)")),
            &mut ops,
        );
        assert!(!res.ok);
        assert!(!write_on_emit);
        assert!(ops.dir_cleaned);
        assert_result_invariants(&res, false, false);
    }
}
