#[cfg(test)]
mod progress_tests {
    use super::super::*;

    #[test]
    fn progress_counts_only_what_the_writer_finished() {
        let p = DiffProgress::new("p/", "");
        assert_eq!(p.resume_snapshot().0, "", "nothing yet");
        p.record_start(1, "p/m");
        p.moved_to_with_equal(p.range_start(1).unwrap(), false, 0);
        assert_eq!(p.resume_snapshot().0, "p/m");
        p.sending(Some("q".to_string()), 10);
        p.record_start(2, "p/t");
        p.moved_to_with_equal(p.range_start(2).unwrap(), true, 0);
        assert_eq!(
            p.resume_snapshot(),
            ("p/m".to_string(), 0),
            "not written yet"
        );
        p.finished_batch();
        assert_eq!(p.resume_snapshot(), ("p/q".to_string(), 10));
        p.sending(Some("u".to_string()), 5);
        p.finished_batch();
        assert_eq!(p.resume_snapshot(), ("p/u".to_string(), 15));
    }

    #[test]
    fn progress_of_a_resume_starts_at_its_checkpoint() {
        let p = DiffProgress::new("p/", "p/k");
        assert_eq!(p.resume_snapshot().0, "p/k");
        let q = DiffProgress::new("p/", "");
        q.sending(Some(String::new()), 0);
        q.finished_batch();
        assert_eq!(q.resume_snapshot().0, "p/");
    }

    #[test]
    fn progress_ignores_the_order_of_send_and_finish() {
        let p = DiffProgress::new("", "");
        p.finished_batch();
        p.sending(Some("b".to_string()), 3);
        assert_eq!(p.resume_snapshot(), ("b".to_string(), 3));
    }
}

#[cfg(test)]
mod verify_tests {
    use super::super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn push_md5(page: &mut ObjectPage, key: &str, size: u64, md5: [u8; 16], rf: u8) {
        page.push_columns_with_md5(key, size, 0, md5, 0, true, 0, rf, None, None);
    }

    fn changed_batch(keys: &[&str]) -> DiffWriteBatch {
        let mut lp = ObjectPage::new();
        let mut rp = ObjectPage::new();
        let mut batch = DiffColumnBatch::new();
        for (i, &k) in keys.iter().enumerate() {
            push_md5(&mut lp, k, 7, [1; 16], 0);
            push_md5(&mut rp, k, 7, [2; 16], 0);
            batch.push_changed(&lp, i, &rp, i, k);
        }
        batch
    }

    fn counting_verifier(calls: Arc<AtomicUsize>) -> ChecksumVerifier {
        Arc::new(move |_key: String| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Some(true) })
        })
    }

    async fn verify(
        batch: DiffWriteBatch,
        verifier: &ChecksumVerifier,
        aborted: &(dyn Fn() -> bool + Send + Sync),
    ) -> (DiffWriteBatch, usize, usize) {
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        VerifyingBatch::start(
            batch,
            verifier,
            &slots,
            aborted,
            None,
            std::future::pending(),
        )
        .await
        .settle()
        .await
    }

    #[tokio::test]
    async fn verify_batch_proves_equal_pairs() {
        let calls = Arc::new(AtomicUsize::new(0));
        let verifier = counting_verifier(Arc::clone(&calls));
        let (kept, proven, unverified) =
            verify(changed_batch(&["a", "b"]), &verifier, &|| false).await;
        assert!(kept.is_empty());
        assert_eq!((proven, unverified), (2, 0));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_verification_does_not_hold_back_the_next_ones() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let verifier: ChecksumVerifier = Arc::new(move |key: String| {
            counted.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if key == "a" {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                Some(true)
            })
        });
        let slots = Arc::new(tokio::sync::Semaphore::new(2));
        let keys = ["a", "b", "c", "d", "e"];
        let started = tokio::time::timeout(
            Duration::from_secs(1),
            VerifyingBatch::start(
                changed_batch(&keys),
                &verifier,
                &slots,
                &|| false,
                None,
                std::future::pending(),
            ),
        )
        .await
        .expect("the late pair holds one slot, not the batch");
        assert_eq!(calls.load(Ordering::SeqCst), keys.len());
        let (kept, proven, unverified) = started.settle().await;
        assert!(kept.is_empty());
        assert_eq!((proven, unverified), (keys.len(), 0));
    }

    #[tokio::test]
    async fn verify_batch_starts_nothing_once_aborted() {
        let calls = Arc::new(AtomicUsize::new(0));
        let verifier = counting_verifier(Arc::clone(&calls));
        let (kept, proven, _) = verify(changed_batch(&["a", "b"]), &verifier, &|| true).await;
        assert_eq!(kept.len(), 2);
        assert_eq!(proven, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn verify_batch_skips_disjoint_checksum_algorithms() {
        let mut lp = ObjectPage::new();
        let mut rp = ObjectPage::new();
        let mut batch = DiffColumnBatch::new();
        let specs = [
            ("disjoint", "CRC32", "SHA256"),
            ("shared", "SHA256", "SHA256"),
            ("omitted", "CRC64NVME", ""),
        ];
        for (i, (key, l_alg, r_alg)) in specs.iter().enumerate() {
            push_md5(
                &mut lp,
                key,
                7,
                [1; 16],
                crate::core::checksum_algorithm_bit(l_alg),
            );
            push_md5(
                &mut rp,
                key,
                7,
                [2; 16],
                crate::core::checksum_algorithm_bit(r_alg),
            );
            batch.push_changed(&lp, i, &rp, i, key);
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let verifier = counting_verifier(Arc::clone(&calls));
        let (kept, proven, unverified) = verify(batch, &verifier, &|| false).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!((proven, unverified), (2, 1));
        assert_eq!(kept.len(), 1);
        assert_eq!(kept.key(0), "disjoint");
    }

    #[tokio::test]
    async fn merge_diff_streams_enforces_2mib_key_byte_cap_on_long_keys() {
        // Test both (a) identical-key metadata diff (SoA fast path) and
        // (b) general interleaved merge with 1 KiB keys (6,000 differing rows =
        // ~6 MiB). Without amortized key-byte enforcement, batches could exceed
        // DIFF_SINK_MAX_KEY_BYTES (2 MiB).
        for identical_keys in [true, false] {
            let (ltx, lrx) = tokio::sync::mpsc::channel::<ObjectPage>(16);
            let (rtx, rrx) = tokio::sync::mpsc::channel::<ObjectPage>(16);
            let pad = "x".repeat(1000);
            let total_rows = 6_000usize;
            for chunk in 0..6usize {
                let mut lp = ObjectPage::with_capacity(1000, 1000 * 1024);
                let mut rp = ObjectPage::with_capacity(1000, 1000 * 1024);
                for j in 0..1000usize {
                    let idx = chunk * 1000 + j;
                    let k = format!("{pad}/{idx:08}");
                    push_md5(&mut lp, &k, 10, [1u8; 16], 0);
                    if identical_keys {
                        push_md5(&mut rp, &k, 20, [2u8; 16], 0);
                    } else {
                        let rk = format!("{pad}/{idx:08}-r");
                        push_md5(&mut rp, &rk, 20, [2u8; 16], 0);
                    }
                }
                ltx.send(lp).await.unwrap();
                rtx.send(rp).await.unwrap();
            }
            drop(ltx);
            drop(rtx);

            let mut left = DiffSideStream::of_range(lrx, "left", None);
            let mut right = DiffSideStream::of_range(rrx, "right", None);
            let mut sink = DiffRowSink::for_range(crate::core::CompareMode::Etag);
            let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<DiffWriteBatch>(64);
            let mut out_tx_mut = out_tx;

            merge_diff_streams(
                &mut left,
                &mut right,
                DiffMergeConfig {
                    strip: (0, 0),
                    same_prefix: true,
                    compare: crate::core::CompareMode::Etag,
                },
                &mut out_tx_mut,
                &mut sink,
                &|| false,
            )
            .await
            .unwrap();
            sink.flush_all(&mut out_tx_mut).await.unwrap();
            drop(out_tx_mut);

            let mut batches = Vec::new();
            while let Some(b) = out_rx.recv().await {
                batches.push(b);
            }
            assert!(
                batches.len() >= 3,
                "identical_keys={identical_keys}: expected >= 3 flushed batches for >= 6 MiB of 1 KiB keys, got {}",
                batches.len()
            );
            let max_batch_bytes = batches
                .iter()
                .map(DiffColumnBatch::key_bytes_len)
                .max()
                .unwrap();
            // Amortized check flushes cleanly right around DIFF_SINK_MAX_KEY_BYTES (2 MiB),
            // never accumulating anywhere near 8 MiB.
            assert!(
                max_batch_bytes <= DIFF_SINK_MAX_KEY_BYTES + 256 * 1024,
                "identical_keys={identical_keys}: max batch key bytes {max_batch_bytes} exceeded bound"
            );
            let emitted_rows: usize = batches.iter().map(DiffColumnBatch::len).sum();
            let expected_rows = if identical_keys {
                total_rows
            } else {
                total_rows * 2
            };
            assert_eq!(emitted_rows, expected_rows);
        }
    }

    #[test]
    fn bracket_lcp_stripped_handles_deep_prefixes_utf8_and_strip_guards() {
        let mut left = ObjectPage::with_capacity(4, 256);
        let mut right = ObjectPage::with_capacity(4, 256);
        let base = "warehouse/prod/events/dt=2026-12-16/hr=00/中文前缀/";
        for i in 0..4 {
            push_md5(
                &mut left,
                &format!("src/{base}part-{i:04}.parquet"),
                100,
                [0u8; 16],
                0,
            );
            push_md5(
                &mut right,
                &format!("dst_bk/{base}part-{i:04}.parquet"),
                100,
                [0u8; 16],
                0,
            );
        }
        let slice = |page, start, end, strip| PageSlice {
            page,
            start,
            end,
            strip,
        };
        let lcp = bracket_lcp_stripped(slice(&left, 0, 4, 4), slice(&right, 0, 4, 7));
        assert_eq!(
            lcp,
            base.len() + "part-000".len(),
            "LCP must span full shared ASCII + multi-byte UTF-8 prefix"
        );
        // If strip length is larger than a key (fallback edge case), guard returns 0 safely.
        assert_eq!(
            bracket_lcp_stripped(slice(&left, 0, 4, 999), slice(&right, 0, 4, 7)),
            0
        );
        // Short random keys with no shared prefix return 0.
        let mut r1 = ObjectPage::with_capacity(2, 16);
        let mut r2 = ObjectPage::with_capacity(2, 16);
        push_md5(&mut r1, "aaa", 0, [0; 16], 0);
        push_md5(&mut r1, "zzz", 0, [0; 16], 0);
        push_md5(&mut r2, "bbb", 0, [0; 16], 0);
        push_md5(&mut r2, "yyy", 0, [0; 16], 0);
        assert_eq!(
            bracket_lcp_stripped(slice(&r1, 0, 2, 0), slice(&r2, 0, 2, 0)),
            0
        );
    }

    #[tokio::test]
    async fn unaligned_deep_prefix_and_utf8_diff_matches_naive_oracle() {
        // Test both same_prefix=true (page LCP + 64-row subblock LCP across boundary)
        // and same_prefix=false (cross-prefix stripped LCP with multi-byte UTF-8).
        for same_prefix in [true, false] {
            let (l_pfx, r_pfx) = if same_prefix {
                ("data/".to_string(), "data/".to_string())
            } else {
                ("src_a/".to_string(), "dst_bucket_b/".to_string())
            };
            let mut left_items: Vec<(String, u64)> = Vec::new();
            let mut right_items: Vec<(String, u64)> = Vec::new();
            let deep_a = "warehouse/analytics/prod/region=us-east-1/dt=2026-12-16/hr=00/日志/";
            let deep_b = "warehouse/analytics/prod/region=us-east-1/dt=2026-12-17/hr=01/数据/";
            // Insert 1 extra key on right at index 0 to break page alignment permanently.
            right_items.push((format!("{deep_a}0000-extra-inserted"), 7));
            for i in 0..300usize {
                let dir = if i < 150 { deep_a } else { deep_b };
                let rel = format!("{dir}part-{i:06}.parquet");
                if i % 37 == 5 {
                    left_items.push((rel, 100 + i as u64));
                } else if i % 41 == 9 {
                    right_items.push((rel, 200 + i as u64));
                } else if i % 53 == 11 {
                    left_items.push((rel.clone(), 100 + i as u64));
                    right_items.push((rel, 999 + i as u64));
                } else {
                    left_items.push((rel.clone(), 100 + i as u64));
                    right_items.push((rel, 100 + i as u64));
                }
            }
            left_items.sort_by(|a, b| a.0.cmp(&b.0));
            right_items.sort_by(|a, b| a.0.cmp(&b.0));

            let build_pages = |items: &[(String, u64)], pfx: &str| -> Vec<ObjectPage> {
                items
                    .chunks(100)
                    .map(|ch| {
                        let mut p = ObjectPage::with_capacity(ch.len(), ch.len() * 96);
                        for (rel, sz) in ch {
                            let mut md5 = [0u8; 16];
                            md5[..8].copy_from_slice(&sz.to_le_bytes());
                            push_md5(&mut p, &format!("{pfx}{rel}"), *sz, md5, 0);
                        }
                        p.page_hints |= crate::core::PAGE_HINT_SORTED;
                        p
                    })
                    .collect()
            };

            let (ltx, lrx) = tokio::sync::mpsc::channel(16);
            let (rtx, rrx) = tokio::sync::mpsc::channel(16);
            for p in build_pages(&left_items, &l_pfx) {
                ltx.send(p).await.unwrap();
            }
            drop(ltx);
            for p in build_pages(&right_items, &r_pfx) {
                rtx.send(p).await.unwrap();
            }
            drop(rtx);

            let mut left = DiffSideStream::of_range(lrx, "left", None);
            let mut right = DiffSideStream::of_range(rrx, "right", None);
            let mut sink = DiffRowSink::for_range(crate::core::CompareMode::Etag);
            let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<DiffWriteBatch>(64);
            let mut out_tx_mut = out_tx;

            merge_diff_streams(
                &mut left,
                &mut right,
                DiffMergeConfig {
                    strip: (l_pfx.len(), r_pfx.len()),
                    same_prefix,
                    compare: crate::core::CompareMode::Etag,
                },
                &mut out_tx_mut,
                &mut sink,
                &|| false,
            )
            .await
            .unwrap();
            sink.flush_all(&mut out_tx_mut).await.unwrap();
            drop(out_tx_mut);

            let mut got: Vec<(String, u8)> = Vec::new();
            while let Some(b) = out_rx.recv().await {
                for i in 0..b.len() {
                    got.push((b.key(i).to_string(), b.status[i]));
                }
            }

            // Naive reference oracle.
            let mut expected: Vec<(String, u8)> = Vec::new();
            let (mut i, mut j) = (0, 0);
            while i < left_items.len() && j < right_items.len() {
                match left_items[i].0.cmp(&right_items[j].0) {
                    std::cmp::Ordering::Less => {
                        expected.push((left_items[i].0.clone(), 0));
                        i += 1;
                    }
                    std::cmp::Ordering::Greater => {
                        expected.push((right_items[j].0.clone(), 1));
                        j += 1;
                    }
                    std::cmp::Ordering::Equal => {
                        if left_items[i].1 != right_items[j].1 {
                            expected.push((left_items[i].0.clone(), 2));
                        }
                        i += 1;
                        j += 1;
                    }
                }
            }
            while i < left_items.len() {
                expected.push((left_items[i].0.clone(), 0));
                i += 1;
            }
            while j < right_items.len() {
                expected.push((right_items[j].0.clone(), 1));
                j += 1;
            }

            assert_eq!(got, expected, "same_prefix={same_prefix} LCP diff mismatch");
        }
    }
}
