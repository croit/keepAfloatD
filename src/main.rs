//! keepAfloatD - VIP failover daemon (OpenRaft + script-based health checks).
//!
//! Process lifecycle
//! -----------------
//! 1. Parse CLI / load + validate the YAML configuration.
//! 2. Reclaim any VIPs left on the configured interfaces by a previous instance
//!    ([`vip::LocalVip::startup_cleanup`]).
//!    With `--cleanup-only`, exit here without starting the daemon or health checks.
//! 3. Build the Raft runtime, start the peer transport and submit listener.
//! 4. Spawn the health-publishing task and the VIP reconciliation loop.
//! 5. Observe stable local YAML changes and process signals. A local update runs the cleanup
//!    path before starting a new runtime in the same process. On `SIGINT`, `SIGTERM`, `SIGHUP`
//!    or `SIGQUIT`: stop the reconcile loop, run
//!    [`vip::LocalVip::unbind_all`] to remove every VIP this process bound, publish a bounded
//!    ownership handoff, then shut down submit and Raft. `SIGHUP` and `SIGQUIT` request
//!    a restart by returning a failure status after cleanup, and so does a VIP command that
//!    missed its deadline.
//!
//! See module `bind_policy`, `vip` and `README.md` for the binding rules and failure-handling
//! semantics.
mod admission;
mod auth;
mod bind_policy;
mod config;
mod config_reload;
mod connection_admission;
mod consensus_freshness;
mod frame;
mod handoff;
mod health;
mod health_publication;
mod listener;
mod process;
mod process_runtime;
mod raft;
mod runtime_permission;
#[cfg(not(test))]
mod shutdown;
mod stop_budget;
mod submit;
mod systemd_status;
mod vip;
mod warning_limit;

#[cfg(test)]
mod cluster_test;

use crate::config::{Config, VipAddr};
use crate::health::LocalHealth;
use crate::raft::{FatalReason, start_raft};
// `WatchReceiver` provides `borrow_watched()`/`changed()` on the 0.10 metrics watch handle.
use openraft::async_runtime::WatchReceiver;
use std::future::Future;
use std::sync::Arc;

use anyhow::Context;
#[cfg(not(test))]
use clap::Parser;

enum StopReason {
    Complete(Option<FatalReason>),
    /// Stop gracefully, then exit unsuccessfully so the supervisor starts a fresh process.
    Restart(anyhow::Error),
    Failed(anyhow::Error),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FinishedTask {
    None,
    Submit,
    Health,
    Vip,
    LeaderWatch,
}

fn unexpected_task_failure(
    name: &str,
    result: Result<(), tokio::task::JoinError>,
) -> anyhow::Error {
    match result {
        Ok(()) => anyhow::anyhow!("{name} exited unexpectedly"),
        Err(error) => anyhow::anyhow!("{name} task failed: {error}"),
    }
}

fn submit_task_failure(
    result: Result<anyhow::Result<()>, tokio::task::JoinError>,
) -> anyhow::Error {
    match result {
        Ok(Ok(())) => anyhow::anyhow!("submit server exited unexpectedly"),
        Ok(Err(error)) => error.context("submit server"),
        Err(error) => anyhow::anyhow!("submit server task failed: {error}"),
    }
}

fn supervision_channel_failure(name: &str, failure: Option<String>) -> anyhow::Error {
    failure.map_or_else(
        || anyhow::anyhow!("{name} supervision channel closed unexpectedly"),
        anyhow::Error::msg,
    )
}

fn record_optional_failure(failures: &mut Vec<String>, failure: Option<String>) {
    if let Some(failure) = failure {
        failures.push(failure);
    }
}

fn record_lifecycle_result<E: std::fmt::Display>(
    failures: &mut Vec<String>,
    name: &str,
    result: Result<(), E>,
) {
    if let Err(error) = result {
        failures.push(format!("{name}: {error}"));
    }
}

async fn stop_daemon_task<T>(
    name: &str,
    handle: &mut tokio::task::JoinHandle<T>,
) -> Option<String> {
    handle.abort();
    match handle.await {
        Ok(_) => Some(format!("{name} exited before cancellation")),
        Err(error) if error.is_cancelled() => None,
        Err(error) => Some(format!("{name} task failed: {error}")),
    }
}

/// Remove every local VIP and report whether releases may be acknowledged. Writers killed with
/// reconciliation are waited for first: one reaped only after the cleanup may have re-added an
/// address the cleanup already removed (#46).
async fn release_local_vips(
    vip_local: &vip::LocalVip,
    vip_table: &[(VipAddr, String)],
    notify: Option<&str>,
    dry_run: bool,
    shutdown_state: vip::VipState,
) -> (anyhow::Result<()>, bool) {
    let settled_before_cleanup = vip_local
        .wait_commands_settled(crate::process::PROCESS_REAP_TIMEOUT)
        .await;
    let cleanup = vip_local
        .unbind_all_with_progress(vip_table, notify, dry_run, shutdown_state, || {
            stop_budget::checkpoint(vip::SHUTDOWN_VIP_BUDGET)
        })
        .await;
    (
        cleanup,
        settled_before_cleanup && vip_local.commands_settled(),
    )
}

fn finish_daemon_run(
    stop_reason: StopReason,
    lifecycle_failures: Vec<String>,
) -> anyhow::Result<Option<FatalReason>> {
    match stop_reason {
        StopReason::Complete(reason) if lifecycle_failures.is_empty() => Ok(reason),
        StopReason::Complete(_) => {
            anyhow::bail!("daemon shutdown failed: {}", lifecycle_failures.join("; "))
        }
        StopReason::Restart(error) | StopReason::Failed(error) if lifecycle_failures.is_empty() => {
            Err(error)
        }
        StopReason::Restart(error) | StopReason::Failed(error) => Err(error.context(format!(
            "additional daemon shutdown failures: {}",
            lifecycle_failures.join("; ")
        ))),
    }
}

fn finish_runtime_run(
    stop_reason: StopReason,
    lifecycle_failures: Vec<String>,
    late_fatal: Option<FatalReason>,
) -> anyhow::Result<Option<FatalReason>> {
    let stop_reason = match stop_reason {
        StopReason::Complete(None) => StopReason::Complete(late_fatal),
        reason => reason,
    };
    finish_daemon_run(stop_reason, lifecycle_failures)
}

#[cfg(not(test))]
#[derive(Parser, Debug)]
#[command(name = "keepafloatd", version)]
struct Cli {
    /// Path to the YAML configuration file.
    #[arg(short, long, default_value = "config.yaml")]
    config: String,
    /// Reclaim configured VIPs and this instance's marked orphans, then exit.
    ///
    /// Run only after the instance has stopped. Honors dry_run and starts no
    /// Raft, listeners, health checks or notify hooks.
    #[arg(long)]
    cleanup_only: bool,
}

#[cfg(not(test))]
fn main() -> anyhow::Result<()> {
    process_runtime::run(run_main(), std::time::Duration::from_secs(2))
}

#[cfg(not(test))]
async fn run_main() -> anyhow::Result<()> {
    // Plain output: the daemon's home is systemd, whose journal already timestamps every
    // line and is not a TTY. ANSI colour codes and an RFC3339 timestamp would both be
    // captured verbatim into the journal as noise, so disable them unconditionally.
    tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let signals = if cli.cleanup_only {
        None
    } else {
        Some(shutdown::Signals::install().context("install shutdown signals")?)
    };
    let shutdown = async move {
        match signals {
            Some(signals) => signals.wait().await,
            None => std::future::pending::<anyhow::Result<()>>().await,
        }
    };
    tokio::pin!(shutdown);
    let Some(cfg) = config::startup::load(cli.config.clone().into(), &mut shutdown)
        .await
        .context("load config")?
    else {
        return Ok(());
    };
    if cli.cleanup_only {
        let vip_table = cfg.sorted_vips();
        let vip_local = vip::LocalVip::new_with_address_protocol(cfg.dry_run, cfg.address_protocol);
        vip::warn_ipv4_secondary_removal(&vip_table, cfg.dry_run).await;
        vip_local
            .startup_cleanup(&vip_table)
            .await
            .context("cleanup-only VIP cleanup")?;
        tracing::info!("cleanup-only VIP cleanup complete");
        return Ok(());
    };

    let fatal_reason = config_reload::supervise(
        cfg,
        config_reload::FileSource::from_path(cli.config.into()),
        ConfiguredRunner,
        shutdown,
    )
    .await?;
    if let Some(reason) = fatal_reason {
        // Every task has stopped and every locally tracked VIP has been removed at this point.
        std::process::exit(reason.exit_code());
    }
    Ok(())
}

#[cfg(not(test))]
struct ConfiguredRunner;

#[cfg(not(test))]
impl config_reload::Runner for ConfiguredRunner {
    type Outcome = FatalReason;

    async fn run(
        &mut self,
        config: Arc<Config>,
        shutdown: impl Future<Output = config_reload::RuntimeStop>,
    ) -> anyhow::Result<Option<FatalReason>> {
        tracing::info!(
            state = "applied",
            "starting runtime with validated configuration"
        );
        let table = Arc::new(config.sorted_vips());
        let local =
            vip::LocalVip::new_with_address_protocol(config.dry_run, config.address_protocol);
        run(config, table, local, shutdown).await
    }
}

/// Wire up the full daemon - orphan VIP cleanup, Raft transport + auto-formation, the submit
/// server, health publishing and VIP reconciliation - then run until `shutdown` resolves and tear
/// everything down (stop reconciling, unbind every VIP this process holds, stop the remaining
/// tasks, and shut down the Raft network and Raft itself).
///
/// Extracted from `main` so the whole lifecycle can be driven from an integration test with an
/// injected shutdown trigger instead of a real `SIGINT`/`SIGTERM`.
async fn run(
    cfg: Arc<Config>,
    vip_table: Arc<Vec<(VipAddr, String)>>,
    vip_local: Arc<vip::LocalVip>,
    shutdown: impl Future<Output = impl Into<config_reload::RuntimeStop>>,
) -> anyhow::Result<Option<FatalReason>> {
    run_with_listeners(
        cfg,
        vip_table,
        vip_local,
        shutdown,
        listener::ListenerSource::Configured,
        listener::ListenerSource::Configured,
    )
    .await
}

async fn run_with_listeners(
    cfg: Arc<Config>,
    vip_table: Arc<Vec<(VipAddr, String)>>,
    vip_local: Arc<vip::LocalVip>,
    shutdown: impl Future<Output = impl Into<config_reload::RuntimeStop>>,
    raft_listener: listener::ListenerSource,
    submit_listener: listener::ListenerSource,
) -> anyhow::Result<Option<FatalReason>> {
    let probe = health_publication::CommandProbe::new(cfg.health.clone());
    run_with_probe(
        cfg,
        vip_table,
        vip_local,
        shutdown,
        raft_listener,
        submit_listener,
        probe,
    )
    .await
}

async fn run_with_probe(
    cfg: Arc<Config>,
    vip_table: Arc<Vec<(VipAddr, String)>>,
    vip_local: Arc<vip::LocalVip>,
    shutdown: impl Future<Output = impl Into<config_reload::RuntimeStop>>,
    raft_listener: listener::ListenerSource,
    submit_listener: listener::ListenerSource,
    probe: impl health_publication::Probe,
) -> anyhow::Result<Option<FatalReason>> {
    let node_id = cfg.node_id;

    vip::warn_ipv4_secondary_removal(vip_table.as_ref(), cfg.dry_run).await;

    // Reclaim any orphan VIPs from a previous instance before joining Raft. Doing this before
    // start_raft ensures peers cannot observe us as a holder while we still have a stale address
    // bound.
    vip_local
        .startup_cleanup(vip_table.as_ref())
        .await
        .context("startup vip cleanup")?;

    let (raft, net, sm, mut fatal_rx, mut network_failure_rx, mut control_tasks) =
        start_raft(cfg.clone(), vip_table.clone(), raft_listener)
            .await
            .context("start raft")?;

    let mut leader_watch_task = {
        let raft = raft.clone();
        // Watch Raft metrics until shutdown so E2E and operators can see leader changes.
        tokio::spawn(async move {
            let mut metrics = raft.metrics();
            let mut last_leader = None;
            loop {
                let current_leader = metrics.borrow_watched().current_leader;
                if current_leader != last_leader {
                    tracing::info!("raft current leader is now {:?}", current_leader);
                    last_leader = current_leader;
                }
                if metrics.changed().await.is_err() {
                    break;
                }
            }
        })
    };

    let mut submit_task = {
        let cfg = cfg.clone();
        let raft = raft.clone();
        tokio::spawn(async move { submit::run_submit_server(cfg, raft, submit_listener).await })
    };

    let local_healthy = Arc::new(LocalHealth::new(false));
    let consensus_fresh = Arc::new(consensus_freshness::ConsensusFreshness::for_probe_cadence(
        cfg.health.interval_ms,
        cfg.health.effective_stale_missed_probes(),
    ));

    let mut health_task = tokio::spawn(health_publication::run_with_probe(
        cfg.clone(),
        local_healthy.clone(),
        consensus_fresh.clone(),
        health_publication::RuntimePublisher::new(control_tasks.runtime(), net.clone()),
        probe,
    ));

    let mut vip_task = tokio::spawn(vip::run_reconcile_loop(
        cfg.clone(),
        raft.clone(),
        sm.clone(),
        vip_local.clone(),
        vip_table.clone(),
        local_healthy.clone(),
        consensus_fresh.clone(),
        node_id,
    ));

    tokio::pin!(shutdown);
    let mut process_stopping = true;
    let (stop_reason, finished_task) = tokio::select! {
        intent = &mut shutdown => {
            process_stopping = intent.into() == config_reload::RuntimeStop::Process;
            (StopReason::Complete(None), FinishedTask::None)
        },
        reason = fatal_rx.recv() => match reason {
            Some(reason) => (StopReason::Complete(Some(reason)), FinishedTask::None),
            None => (
                StopReason::Failed(anyhow::anyhow!("fatal control channel closed unexpectedly")),
                FinishedTask::None,
            ),
        },
        () = vip_local.wait_lost_command() => (
            StopReason::Restart(anyhow::anyhow!(
                "a killed VIP command could not be reaped; a supervised restart must prove the VIP release"
            )),
            FinishedTask::None,
        ),
        requested = local_healthy.wait_for_restart_request() => (
            match requested {
                Ok(()) => StopReason::Restart(anyhow::anyhow!(
                    "VIP command timed out; a supervised restart must prove the VIP release"
                )),
                Err(_) => StopReason::Failed(anyhow::anyhow!(
                    "local health watch closed unexpectedly"
                )),
            },
            FinishedTask::None,
        ),
        result = &mut submit_task => (
            StopReason::Failed(submit_task_failure(result)),
            FinishedTask::Submit,
        ),
        failure = network_failure_rx.recv() => (
            StopReason::Failed(supervision_channel_failure("network task", failure)),
            FinishedTask::None,
        ),
        failure = control_tasks.recv_failure() => (
            StopReason::Failed(supervision_channel_failure("Raft control task", failure)),
            FinishedTask::None,
        ),
        failure = vip_local.notification_failure() => (
            StopReason::Failed(anyhow::anyhow!(failure)),
            FinishedTask::None,
        ),
        result = &mut health_task => (
            StopReason::Failed(unexpected_task_failure("health", result)),
            FinishedTask::Health,
        ),
        result = &mut vip_task => (
            StopReason::Failed(unexpected_task_failure("VIP reconciliation", result)),
            FinishedTask::Vip,
        ),
        result = &mut leader_watch_task => (
            StopReason::Failed(unexpected_task_failure("leader watcher", result)),
            FinishedTask::LeaderWatch,
        ),
    };

    // #51: a runtime replacement must not announce that the live process is stopping.
    if process_stopping {
        stop_budget::stopping();
    }
    let mut lifecycle_failures = Vec::new();
    if !process_stopping && !control_tasks.runtime().withdraw_admission_status() {
        lifecycle_failures.push("could not withdraw old-runtime admission status".into());
    }
    if finished_task != FinishedTask::Vip {
        let result = stop_daemon_task("VIP reconciliation", &mut vip_task).await;
        record_optional_failure(&mut lifecycle_failures, result);
    }
    if finished_task != FinishedTask::Health {
        let result = stop_daemon_task("health", &mut health_task).await;
        record_optional_failure(&mut lifecycle_failures, result);
    }
    let shutdown_state = crate::vip::release_notify_state(local_healthy.is_healthy());
    let (vip_cleanup, acknowledge_releases) = release_local_vips(
        &vip_local,
        vip_table.as_ref(),
        cfg.notify.as_deref(),
        cfg.dry_run,
        shutdown_state,
    )
    .await;
    if vip_cleanup.is_ok()
        && lifecycle_failures.is_empty()
        && matches!(
            stop_reason,
            StopReason::Complete(None) | StopReason::Restart(_)
        )
    {
        stop_budget::checkpoint(std::time::Duration::from_millis(cfg.submit_timeout_ms));
        if let Err(error) = handoff::publish(
            &cfg,
            &raft,
            &sm,
            &control_tasks.runtime(),
            &net,
            acknowledge_releases,
        )
        .await
        {
            tracing::warn!(%error, "graceful handoff incomplete; peers retain the stale-holder fallback");
        }
    }
    record_lifecycle_result(&mut lifecycle_failures, "graceful VIP cleanup", vip_cleanup);
    stop_budget::checkpoint(std::time::Duration::ZERO);
    record_lifecycle_result(
        &mut lifecycle_failures,
        "notification shutdown",
        vip_local.shutdown_notifications().await,
    );

    if finished_task != FinishedTask::Submit {
        let result = stop_daemon_task("submit server", &mut submit_task).await;
        record_optional_failure(&mut lifecycle_failures, result);
    }
    if finished_task != FinishedTask::LeaderWatch {
        let result = stop_daemon_task("leader watcher", &mut leader_watch_task).await;
        record_optional_failure(&mut lifecycle_failures, result);
    }
    stop_budget::checkpoint(std::time::Duration::ZERO);
    record_lifecycle_result(
        &mut lifecycle_failures,
        "Raft control task shutdown",
        control_tasks.shutdown().await,
    );
    stop_budget::checkpoint(std::time::Duration::ZERO);
    record_lifecycle_result(
        &mut lifecycle_failures,
        "network shutdown",
        net.shutdown().await,
    );
    stop_budget::checkpoint(std::time::Duration::ZERO);
    if let Err(error) = raft.shutdown().await {
        lifecycle_failures.push(format!("Raft shutdown: {error:?}"));
    }

    // #51: the guard can finish while the old runtime is being cleaned up.
    let late_fatal = if process_stopping {
        None
    } else {
        fatal_rx.try_recv().ok()
    };
    finish_runtime_run(stop_reason, lifecycle_failures, late_fatal)
}
