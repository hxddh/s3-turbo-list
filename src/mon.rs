use crate::core::{DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS, MonContext};
use log::info;
use std::time::{Duration, Instant};

/// How often the monitor re-checks the run's exit conditions.  The heartbeat
/// itself still prints every `DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS`, but
/// sleeping that long between checks held the process open for up to a full
/// heartbeat after the listing had finished — a fixed tail that dwarfed the
/// run itself on anything small.
const MON_POLL_INTERVAL: Duration = Duration::from_millis(100);

pub async fn mon_task(ctx: MonContext) {
    ctx.start();

    info!("Mon Task — started");
    let mut last_heartbeat: Option<Instant> = None;

    loop {
        if ctx.is_quit() {
            ctx.complete();
            info!("Mon Task — quit");
            return;
        }

        // Exit when all worker tasks (list + data_map) have finished.
        if !ctx.g_state.all_list_tasks_is_running() {
            ctx.complete();
            info!("Mon Task — all list tasks completed, exiting");
            return;
        }

        if !log::log_enabled!(log::Level::Info) {
            wait_for_state_change_quiet(&ctx).await;
            continue;
        }

        // Poll fast, report on the heartbeat interval.
        if last_heartbeat.is_some_and(|at| {
            at.elapsed() < Duration::from_secs(DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS)
        }) {
            wait_for_state_change(&ctx).await;
            continue;
        }
        last_heartbeat = Some(Instant::now());

        let tracker_stats = format!("{}", *ctx.get_tracker());
        if !tracker_stats.is_empty() {
            info!("Mon Task — http status: {}", tracker_stats);
        } else {
            info!("Mon Task — heartbeat (no HTTP errors)");
        }

        let stream_timeout = ctx.g_state.read_task_next_stream_timeout();
        let client_timeout = ctx.g_state.read_s3_client_timeout();
        let generic_error = ctx.g_state.read_s3_client_generic_error();
        if stream_timeout > 0 || client_timeout > 0 || generic_error > 0 {
            info!(
                "Mon Task — stream timeout: {}, client timeout: {}, generic error: {}",
                stream_timeout, client_timeout, generic_error
            );
        }

        wait_for_state_change(&ctx).await;
    }
}

/// Event-driven wait when Info logging is disabled (no periodic 100ms wakeup).
async fn wait_for_state_change_quiet(ctx: &MonContext) {
    tokio::select! {
        _ = ctx.g_state.state_notify.notified() => {}
        _ = ctx.g_state.quit_signalled() => {}
    }
}

/// Sleep one poll interval, or less when a task completes or the run quits.
/// The interval stays as the fallback for state changes that do not notify
/// (e.g. the Ctrl-C handler setting the quit flag directly).
async fn wait_for_state_change(ctx: &MonContext) {
    tokio::select! {
        _ = tokio::time::sleep(MON_POLL_INTERVAL) => {}
        _ = ctx.g_state.state_notify.notified() => {}
        _ = ctx.g_state.quit_signalled() => {}
    }
}
