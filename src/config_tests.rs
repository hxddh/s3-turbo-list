use super::*;

#[test]
fn defaults_are_sane() {
    let cfg = EngineConfig::default();
    assert_eq!(cfg.s3.max_attempts, 10);
    assert_eq!(cfg.runtime.max_concurrency, 100);
    assert!(cfg.runtime.worker_threads >= 1);
    assert_eq!(cfg.output.compression, "zstd");
    assert!(!cfg.s3.force_path_style);
}
