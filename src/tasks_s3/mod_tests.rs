use super::*;

#[test]
fn test_panicked_segment_is_a_lost_segment() {
    // A panic is never benign: the segment stopped mid-range and the keys
    // it owned are absent from the output, which nothing downstream can
    // distinguish from an empty range.
    assert_eq!(
        classify_join_failure(false, false),
        JoinFailure::LostSegment
    );
}

#[test]
fn test_panicked_segment_stays_fatal_even_while_quitting() {
    // `is_quit()` alone must not excuse a join failure — the run may be
    // quitting *because* of this very panic, and the segment's keys are
    // missing either way.
    assert_eq!(classify_join_failure(false, true), JoinFailure::LostSegment);
}

#[test]
fn test_cancellation_during_shutdown_is_benign() {
    // `abort_all` reaping siblings after some other failure already quit
    // the run: counting these would inflate fatal_errors on a clean stop.
    assert_eq!(
        classify_join_failure(true, true),
        JoinFailure::ShutdownCancel
    );
}

#[test]
fn test_cancellation_without_shutdown_is_a_lost_segment() {
    // Nothing should cancel a segment while the run is healthy; if it
    // happens, the range is still missing and the run must not claim
    // success.
    assert_eq!(classify_join_failure(true, false), JoinFailure::LostSegment);
}
