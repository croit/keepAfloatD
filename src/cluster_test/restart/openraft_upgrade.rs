use super::*;
use openraft::EntryPayload;

async fn assert_joint_replacement(count: usize) {
    let mut fixture = ClusterFixture::bind_for_restart(count).await;
    // #58: exercise admission without kernel VIP effects using the established
    // compact lease fixture; production timing is unchanged.
    let timing = crate::runtime_permission::LeaseTiming::new(
        Duration::from_secs(10),
        crate::vip::RECONCILE_TICK,
    )
    .unwrap();
    let mut nodes = Vec::new();
    for index in 0..count {
        nodes.push(
            Node::start_with_timing(fixture.config(index, &[]), fixture.take_raft(index), timing)
                .await,
        );
    }
    let result = std::panic::AssertUnwindSafe(async {
        eprintln!("replacement {count}: waiting for initial membership");
        let genesis = wait_stable(&mut nodes, None).await;
        eprintln!("replacement {count}: initial membership ready");
        let leader = nodes[0].raft.current_leader().await.unwrap();
        let follower = nodes
            .iter()
            .position(|node| node.replica() != leader)
            .unwrap();
        let writer = nodes
            .iter()
            .position(|node| node.replica() == leader)
            .unwrap();
        let history = publish_history(&nodes[writer]).await;
        let old_boot = nodes[follower].replica();
        let cfg = nodes[follower].cfg.clone();
        nodes[follower].stop().await;
        eprintln!("replacement {count}: follower stopped");
        let listener = released_source(&cfg.raft_listen).await;
        nodes[follower] = Node::start_with_timing(cfg, listener, timing).await;
        let new_boot = nodes[follower].replica();
        assert_ne!(new_boot, old_boot);
        eprintln!("replacement {count}: waiting for fresh boot promotion");
        assert!(
            advance_until(nodes[writer].startup_budget(), async || {
                let state = nodes[writer].state.read().await;
                let proposed = state.log.values().find_map(|entry| {
                    if let EntryPayload::Membership(membership) = &entry.payload
                        && membership.voter_ids().any(|id| id == new_boot)
                    {
                        Some(membership)
                    } else {
                        None
                    }
                });
                if let Some(proposed) = proposed {
                    assert_eq!(
                        proposed.get_joint_config().len(),
                        2,
                        "replacement must propose joint consensus before the final membership"
                    );
                    true
                } else {
                    false
                }
            })
            .await,
            "replacement must propose a membership"
        );
        wait_stable(&mut nodes, Some(&genesis)).await;
        eprintln!("replacement {count}: fresh boot promoted");
        for node in &nodes {
            let state = node.state.read().await;
            let completed = state.completed_joins.get(&new_boot.physical_id).unwrap();
            let prepared = &completed.prepared;
            let ack = prepared.learner_applied.unwrap();
            assert!(prepared.prepared.index < ack.index);
            assert!(ack.index < completed.promoted.index);
            let joint = state.log.values().find(|entry| {
                matches!(&entry.payload, EntryPayload::Membership(membership)
                if membership.get_joint_config() == &vec![
                    prepared.plan.previous_voters.clone(),
                    prepared.plan.next_voters.clone(),
                ]) && entry.log_id.index > ack.index
                    && entry.log_id.index < completed.promoted.index
            });
            assert!(
                joint.is_some(),
                "{count}-node replacement skipped its committed joint barrier"
            );
            let voters: BTreeSet<_> = state.last_membership.membership().voter_ids().collect();
            assert!(!voters.contains(&old_boot));
            assert!(voters.contains(&new_boot));
            assert!(state.last_applied_log.unwrap().index >= history.index);
        }
        eprintln!("replacement {count}: checking renewal");
        survive_renewal(&mut nodes, &genesis).await;
        eprintln!("replacement {count}: renewed");
    })
    .catch_unwind()
    .await;
    for node in &mut nodes {
        node.stop().await;
    }
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
async fn three_voter_replacement_preserves_committed_joint_barrier() {
    if isolated_restart(
        "openraft_upgrade::three_voter_replacement_preserves_committed_joint_barrier",
    )
    .await
    {
        return;
    }
    assert_joint_replacement(3).await;
}

#[tokio::test]
async fn four_voter_replacement_preserves_committed_joint_barrier() {
    if isolated_restart(
        "openraft_upgrade::four_voter_replacement_preserves_committed_joint_barrier",
    )
    .await
    {
        return;
    }
    assert_joint_replacement(4).await;
}

#[tokio::test]
async fn five_voter_replacement_preserves_committed_joint_barrier() {
    if isolated_restart(
        "openraft_upgrade::five_voter_replacement_preserves_committed_joint_barrier",
    )
    .await
    {
        return;
    }
    assert_joint_replacement(5).await;
}
