//! Diff: each side runs the reactor with an ordered output
//! (`reactor::diff_side_task`); see `segment_order` for how the merge reads
//! a side in key order while its segments list, and split, in parallel.

/// Per-segment channel capacity (batches). The side's page budget bounds
/// what its segments buffer together (`DIFF_SIDE_PAGE_BUDGET`); this bounds
/// the segment the merge reads, which takes pages past the budget. A segment
/// whose buffer is full waits, handing the rest of its range to a child.
pub const DIFF_SEGMENT_CHANNEL_CAP: usize = 64;
