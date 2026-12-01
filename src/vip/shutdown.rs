//! Bounded shutdown cleanup for the local VIP set.

use super::{LocalVip, RECONCILE_TICK, VipAddr, VipState, effects};
use std::time::Duration;

pub(crate) const CLEANUP_CONCURRENCY: usize = 4;

/// Immediate retries recover from interrupted commands without an unbounded shutdown loop.
pub(super) const SHUTDOWN_UNBIND_ATTEMPTS: usize = 3;

/// Address and marker deletion, each with verification, for every permitted attempt.
pub(crate) const SHUTDOWN_VIP_BUDGET: Duration =
    effects::DELETE_BUDGET.saturating_mul(2 * SHUTDOWN_UNBIND_ATTEMPTS as u32);

/// Admission and takeover reserve the same finite cleanup work as shutdown.
pub(crate) fn cleanup_budget(vip_count: usize) -> Option<Duration> {
    let count = u32::try_from(vip_count).ok()?;
    SHUTDOWN_VIP_BUDGET
        .checked_mul(count.div_ceil(CLEANUP_CONCURRENCY as u32))?
        .checked_add(RECONCILE_TICK)?
        .checked_add(crate::process::PROCESS_REAP_TIMEOUT)
}

impl LocalVip {
    /// Remove every address this instance currently has bound.
    ///
    /// Enqueue release hooks without delaying cleanup. At daemon stop, call
    /// shutdown_notifications after cleanup and ownership handoff to drain the worker.
    pub async fn unbind_all(
        &self,
        vips: &[(VipAddr, String)],
        notify: Option<&str>,
        dry_run: bool,
        shutdown_state: VipState,
    ) -> anyhow::Result<()> {
        self.unbind_all_with_progress(vips, notify, dry_run, shutdown_state, || {})
            .await
    }

    pub(crate) async fn unbind_all_with_progress(
        &self,
        vips: &[(VipAddr, String)],
        notify: Option<&str>,
        dry_run: bool,
        shutdown_state: VipState,
        mut progress: impl FnMut(),
    ) -> anyhow::Result<()> {
        let mut failures = Vec::new();
        tracing::debug!(
            vip_count = vips.len(),
            batch_size = CLEANUP_CONCURRENCY,
            "cleaning local VIPs in bounded batches"
        );
        for batch in vips.chunks(CLEANUP_CONCURRENCY) {
            let work = batch.iter().map(|(vip, iface)| {
                progress();
                async move {
                    let was_bound = notify.is_some() && self.is_confirmed_bound(vip.addr).await;
                    self.unbind_with_retries(vip, iface).await?;
                    Ok::<bool, anyhow::Error>(was_bound)
                }
            });
            let results = futures::future::join_all(work).await;
            // #52: retain input order for hooks and errors without serializing address removal.
            for ((vip, iface), result) in batch.iter().zip(results) {
                match result {
                    Ok(true) => {
                        if let Some(script) = notify {
                            self.notify_transition(
                                script,
                                &vip.addr.to_string(),
                                shutdown_state,
                                dry_run,
                            )
                            .await;
                        }
                    }
                    Ok(false) => {}
                    Err(error) => {
                        failures.push(format!("{}/{} on {iface}: {error:#}", vip.addr, vip.prefix))
                    }
                }
            }
        }
        anyhow::ensure!(
            failures.is_empty(),
            "shutdown left VIP cleanup failures: {}",
            failures.join("; ")
        );
        Ok(())
    }

    async fn unbind_with_retries(&self, vip: &VipAddr, iface: &str) -> anyhow::Result<()> {
        let mut attempt = 1;
        loop {
            match self.unbind(iface, vip.addr, vip.prefix).await {
                Ok(()) => return Ok(()),
                Err(error) if attempt < SHUTDOWN_UNBIND_ATTEMPTS => {
                    tracing::warn!(
                        target: "keepafloatd::vip",
                        "unbind_all: {}/{} on {iface}: {error:#}; retrying ({attempt}/{SHUTDOWN_UNBIND_ATTEMPTS})",
                        vip.addr, vip.prefix
                    );
                    attempt += 1;
                }
                Err(error) => {
                    tracing::warn!(
                        target: "keepafloatd::vip",
                        "unbind_all: {}/{} on {iface}: {error:#}; exhausted {SHUTDOWN_UNBIND_ATTEMPTS} attempts",
                        vip.addr, vip.prefix
                    );
                    return Err(error);
                }
            }
        }
    }
}
