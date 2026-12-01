use super::*;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};

async fn tracked(count: usize, dry_run: bool) -> (Arc<LocalVip>, Vec<(VipAddr, String)>) {
    let local = LocalVip::new(dry_run);
    let table: Vec<_> = (0..count)
        .map(|index| {
            (
                VipAddr::host(format!("192.0.2.{}", 10 + index).parse().unwrap()),
                "test0".to_owned(),
            )
        })
        .collect();
    for (vip, _) in &table {
        local.bound.write().await.insert(vip.addr);
    }
    (local, table)
}

#[tokio::test]
async fn characterization_empty_cleanup_has_no_progress() {
    let (local, table) = tracked(0, true).await;
    let progress = AtomicUsize::new(0);
    local
        .unbind_all_with_progress(&table, None, true, VipState::Backup, || {
            progress.fetch_add(1, Ordering::SeqCst);
        })
        .await
        .unwrap();
    assert_eq!(progress.load(Ordering::SeqCst), 0);
    assert!(local.bound_addrs().await.is_empty());
}

#[tokio::test]
async fn characterization_cleanup_preserves_unsettled_writer_obligation() {
    let (local, table) = tracked(3, true).await;
    let writer = local.hold_unreaped_command();
    local
        .unbind_all(&table, None, true, VipState::Backup)
        .await
        .unwrap();
    assert!(!local.commands_settled());
    for (vip, _) in &table {
        assert!(local.needs_another_delete(vip.addr).await);
    }
    drop(writer);
    local
        .unbind_all(&table, None, true, VipState::Backup)
        .await
        .unwrap();
    assert!(local.commands_settled());
    for (vip, _) in &table {
        assert!(!local.needs_another_delete(vip.addr).await);
    }
}

#[tokio::test]
async fn characterization_attempts_every_vip_after_a_delete_failure() {
    let (local, table) = tracked(2, false).await;
    local
        .force_unbind_results(
            ("test0", table[0].0.addr, 32),
            (0..3)
                .map(|_| Err(io::Error::other("injected delete failure")))
                .collect(),
        )
        .await;
    local
        .force_unbind_results(
            ("test0", table[1].0.addr, 32),
            vec![Ok(std::process::ExitStatus::from_raw(0))],
        )
        .await;
    local
        .force_marker_delete_results(
            table[1].0.addr,
            vec![Ok(std::process::ExitStatus::from_raw(0))],
        )
        .await;
    let progress = AtomicUsize::new(0);
    let error = local
        .unbind_all_with_progress(&table, None, false, VipState::Fault, || {
            progress.fetch_add(1, Ordering::SeqCst);
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains(&table[0].0.addr.to_string()));
    assert_eq!(progress.load(Ordering::SeqCst), 2);
    assert_eq!(local.bound_addrs().await, vec![table[0].0.addr]);
    assert_eq!(local.remaining_forced_unbind_results().await, 0);
}

async fn pause_cleanup(local: &LocalVip, address: IpAddr) -> tokio::sync::oneshot::Sender<()> {
    let (release, wait) = tokio::sync::oneshot::channel();
    local.next_unbind.lock().await.insert(address, wait);
    release
}

#[tokio::test]
async fn blocked_cleanup_does_not_delay_an_independent_vip() {
    let (local, table) = tracked(2, true).await;
    let release = pause_cleanup(&local, table[0].0.addr).await;
    let cleanup = local.unbind_all(&table, None, true, VipState::Backup);
    tokio::pin!(cleanup);
    assert!(futures::poll!(cleanup.as_mut()).is_pending());
    assert!(
        !local.bound_addrs().await.contains(&table[1].0.addr),
        "one blocked VIP must not delay removal of its independent sibling"
    );
    release.send(()).unwrap();
    cleanup.await.unwrap();
    assert!(local.bound_addrs().await.is_empty());
}

#[tokio::test]
async fn cleanup_limits_each_batch_to_four_vips_and_then_makes_progress() {
    let (local, table) = tracked(5, true).await;
    let mut releases = Vec::new();
    for (vip, _) in &table {
        releases.push(pause_cleanup(&local, vip.addr).await);
    }
    let cleanup = local.unbind_all(&table, None, true, VipState::Backup);
    tokio::pin!(cleanup);
    assert!(futures::poll!(cleanup.as_mut()).is_pending());
    assert_eq!(
        local.next_unbind.lock().await.len(),
        1,
        "only four VIP jobs may start"
    );
    for release in releases.drain(..4) {
        release.send(()).unwrap();
    }
    assert!(futures::poll!(cleanup.as_mut()).is_pending());
    assert_eq!(local.bound_addrs().await, vec![table[4].0.addr]);
    assert!(local.next_unbind.lock().await.is_empty());
    releases.pop().unwrap().send(()).unwrap();
    cleanup.await.unwrap();
    assert!(local.bound_addrs().await.is_empty());
}

#[tokio::test]
async fn cancelling_a_cleanup_batch_leaves_every_pending_vip_recoverable() {
    let (local, table) = tracked(2, true).await;
    let mut gates = Vec::new();
    for (vip, _) in &table {
        gates.push(pause_cleanup(&local, vip.addr).await);
    }
    let mut cleanup = Box::pin(local.unbind_all(&table, None, true, VipState::Backup));
    assert!(futures::poll!(cleanup.as_mut()).is_pending());
    drop(cleanup);
    assert_eq!(local.bound_addrs().await.len(), 2);
    assert!(gates.iter().all(tokio::sync::oneshot::Sender::is_closed));
    local
        .unbind_all(&table, None, true, VipState::Backup)
        .await
        .unwrap();
    assert!(local.bound_addrs().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn ten_delayed_deletes_complete_in_three_bounded_batches() {
    let (local, table) = tracked(10, false).await;
    for (vip, _) in &table {
        let command = delete_command(vip.addr, 32, "test0");
        local
            .commands
            .expect_status_future(&command, IP_COMMAND_TIMEOUT, async {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                Ok(std::process::ExitStatus::from_raw(0))
            });
        local
            .force_marker_delete_results(vip.addr, vec![Ok(std::process::ExitStatus::from_raw(0))])
            .await;
    }
    let started = tokio::time::Instant::now();
    local
        .unbind_all(&table, None, false, VipState::Backup)
        .await
        .unwrap();
    assert_eq!(
        started.elapsed(),
        std::time::Duration::from_millis(600),
        "ten independent 200-ms deletes need three four-slot batches"
    );
    assert!(local.bound_addrs().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn admission_fences_cover_independent_clock_rates_and_kernel_expiry() {
    let cfg: crate::config::Config =
        serde_yaml::from_str(include_str!("../../config.example.yaml")).unwrap();
    let cleanup = super::expiry_budget(10).unwrap().as_nanos();
    let timing = crate::runtime_permission::LeaseTiming::for_config(&cfg, 10).unwrap();
    let permission = timing.consumer_use().as_nanos();
    let reservation = timing.issuer_reservation().as_nanos();
    let quarantine = timing.restart_quarantine().as_nanos();
    let admitted = tokio::time::Instant::now();
    let activation = (timing.vip_activation_deadline(admitted).unwrap() - admitted).as_nanos();
    for old_issuer_rate in [80_u128, 90, 95, 100] {
        for new_issuer_rate in [80_u128, 90, 95, 100] {
            for consumer_rate in [80_u128, 90, 95, 100] {
                for replacement_rate in [80_u128, 90, 95, 100] {
                    assert!(reservation * consumer_rate >= permission * old_issuer_rate);
                    assert!(quarantine * old_issuer_rate >= reservation * new_issuer_rate);
                    assert!(
                        activation * consumer_rate >= (permission + cleanup) * replacement_rate
                    );
                }
            }
        }
    }
}

#[test]
fn cleanup_policy_includes_reaping_before_batched_deletion() {
    for (count, delete_seconds) in [(0, 0), (1, 12), (10, 36)] {
        let required = crate::process::PROCESS_REAP_TIMEOUT
            + super::RECONCILE_TICK
            + std::time::Duration::from_secs(delete_seconds);
        assert!(
            super::cleanup_budget(count).unwrap() >= required,
            "shutdown waits for writers before it starts its deletion batches"
        );
    }
}
