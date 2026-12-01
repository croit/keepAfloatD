use super::*;
use crate::config::Config;

pub(super) fn config() -> Arc<Config> {
    let cfg: Config = serde_yaml::from_str(
        r#"
node_id: 1
raft_listen: "127.0.0.1:7100"
client_submit_listen: "127.0.0.1:7101"
peers:
  - id: 1
    raft_address: "127.0.0.1:7100"
    client_submit_address: "127.0.0.1:7101"
  - id: 2
    raft_address: "127.0.0.2:7100"
    client_submit_address: "127.0.0.2:7101"
vips:
  - address: 192.0.2.100
    interface: eno1
health:
  command: ["/bin/true"]
  interval_ms: 1000
  timeout_ms: 500
  stale_secs: 5
cluster_secret: "reload-test-secret-0123456789abcdef"
dry_run: true
"#,
    )
    .unwrap();
    normalized(cfg)
}

pub(super) fn changed(edit: impl FnOnce(&mut Config)) -> Arc<Config> {
    let mut cfg = (*config()).clone();
    edit(&mut cfg);
    normalized(cfg)
}

#[test]
fn identical_and_effectively_equivalent_writes_leave_the_runtime_active() {
    let active = config();
    let mut policy = Policy::new(active.clone()).unwrap();
    for raw in [b"first".as_slice(), b"formatting changed"] {
        assert!(matches!(
            policy.observe(raw, Ok(active.clone())),
            Observation::Active
        ));
    }
    let local_vlan = changed(|c| c.vips[0].interface = "eno1.100".into());
    let mut policy = Policy::new(local_vlan).unwrap();
    let explicit_vlan = changed(|c| c.vips[0].vlan = Some(100));
    assert!(matches!(
        policy.observe(b"vlan spelling", Ok(explicit_vlan)),
        Observation::Active
    ));
    let nopreempt = changed(|c| c.failback = false);
    let ignored_delay = changed(|c| {
        c.failback = false;
        c.failback_delay_secs = 99;
    });
    assert!(matches!(
        Policy::new(nopreempt)
            .unwrap()
            .observe(b"ignored delay", Ok(ignored_delay)),
        Observation::Active
    ));
}

#[test]
fn each_supported_local_change_requires_two_identical_snapshots() {
    let variants = [
        changed(|c| c.health.command = vec!["/bin/false".into()]),
        changed(|c| c.health.timeout_ms = 700),
        changed(|c| c.vips[0].interface = "bond0".into()),
        changed(|c| c.vips[0].vlan = Some(200)),
        changed(|c| c.submit_timeout_ms += 100),
        changed(|c| c.notify = Some("/bin/notify".into())),
    ];
    for candidate in variants {
        let mut policy = Policy::new(config()).unwrap();
        assert!(matches!(
            policy.observe(b"candidate", Ok(candidate.clone())),
            Observation::Pending
        ));
        let Observation::Apply(selected) = policy.observe(b"candidate", Ok(candidate.clone()))
        else {
            panic!("stable local update was not selected");
        };
        assert_eq!(
            serde_json::to_value(selected.as_ref()).unwrap(),
            serde_json::to_value(candidate.as_ref()).unwrap()
        );
        assert!(matches!(
            Policy::new(selected)
                .unwrap()
                .observe(b"same write again", Ok(candidate)),
            Observation::Active
        ));
    }
}

#[test]
fn shared_settings_secret_identity_and_marker_changes_are_rejected() {
    let variants = [
        (
            changed(|c| c.health.interval_ms = 1100),
            Rejection::SharedPolicy,
        ),
        (
            changed(|c| c.vips[0].address = "192.0.2.101".parse().unwrap()),
            Rejection::SharedPolicy,
        ),
        (
            changed(|c| c.raft.heartbeat_interval_ms = 200),
            Rejection::SharedPolicy,
        ),
        (
            changed(|c| c.cluster_secret = Some("another-secret-0123456789abcdef0123".into())),
            Rejection::Secret,
        ),
        (
            changed(|c| {
                c.node_id = 2;
                c.raft_listen = "127.0.0.2:7100".into();
                c.client_submit_listen = "127.0.0.2:7101".into();
            }),
            Rejection::NodeIdentity,
        ),
        (
            changed(|c| c.address_protocol += 1),
            Rejection::AddressProtocol,
        ),
    ];
    for (candidate, reason) in variants {
        let mut policy = Policy::new(config()).unwrap();
        for _ in 0..2 {
            assert!(matches!(
                policy.observe(b"candidate", Ok(candidate.clone())),
                Observation::Rejected(actual) if actual == reason
            ));
        }
    }
}

#[test]
fn changing_or_invalid_input_resets_stability_and_correction_is_retried() {
    let mut policy = Policy::new(config()).unwrap();
    let candidate = changed(|c| c.health.command = vec!["/bin/false".into()]);
    assert!(matches!(
        policy.observe(b"first", Ok(candidate.clone())),
        Observation::Pending
    ));
    assert!(matches!(
        policy.observe(b"second", Ok(candidate.clone())),
        Observation::Pending
    ));
    assert!(matches!(
        policy.observe(b"", Err(Rejection::Invalid)),
        Observation::Rejected(Rejection::Invalid)
    ));
    assert!(matches!(
        policy.observe(b"second", Ok(candidate.clone())),
        Observation::Pending
    ));
    assert!(matches!(
        policy.observe(b"second", Ok(config())),
        Observation::Active
    ));
    assert!(matches!(
        policy.observe(b"second", Ok(candidate.clone())),
        Observation::Pending
    ));
    assert!(matches!(
        policy.observe(b"second", Ok(candidate)),
        Observation::Apply(_)
    ));
}

#[test]
fn same_yaml_with_changed_effective_input_is_not_stable() {
    let mut policy = Policy::new(config()).unwrap();
    let candidate = changed(|c| c.health.command = vec!["/bin/false".into()]);
    let other = changed(|c| c.health.command = vec!["/bin/echo".into()]);
    assert!(matches!(
        policy.observe(b"same", Ok(candidate)),
        Observation::Pending
    ));
    assert!(matches!(
        policy.observe(b"same", Ok(other.clone())),
        Observation::Pending
    ));
    assert!(matches!(
        policy.observe(b"same", Ok(other)),
        Observation::Apply(_)
    ));
}

#[test]
fn malformed_internal_config_cannot_replace_a_valid_runtime() {
    let mut cfg = (*config()).clone();
    cfg.peers[0].raft_address = "invalid endpoint".into();
    assert!(Policy::new(Arc::new(cfg.clone())).is_err());
    assert!(matches!(
        Policy::new(config())
            .unwrap()
            .observe(b"bad", Ok(Arc::new(cfg))),
        Observation::Rejected(Rejection::Invalid)
    ));
}

fn normalized(cfg: Config) -> Arc<Config> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "keepafloatd-reload-policy-{}-{}.yaml",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(&path, serde_yaml::to_string(&cfg).unwrap()).unwrap();
    let result = Config::load_path(&path);
    std::fs::remove_file(path).unwrap();
    result.unwrap()
}

#[test]
fn dry_run_changes_require_verified_manual_cleanup() {
    for (active, candidate) in [
        (config(), changed(|c| c.dry_run = false)),
        (changed(|c| c.dry_run = false), config()),
    ] {
        let mut policy = Policy::new(active).unwrap();
        assert!(matches!(
            policy.observe(b"mode change", Ok(candidate)),
            Observation::Rejected(Rejection::DryRun)
        ));
    }
}

#[test]
fn rejection_reasons_are_distinct_and_do_not_contain_input() {
    let reasons = [
        Rejection::Unreadable,
        Rejection::TooLarge,
        Rejection::Invalid,
        Rejection::SharedPolicy,
        Rejection::Secret,
        Rejection::NodeIdentity,
        Rejection::AddressProtocol,
        Rejection::DryRun,
    ];
    let descriptions: std::collections::BTreeSet<_> = reasons.iter().map(|r| r.reason()).collect();
    assert_eq!(descriptions.len(), reasons.len());
    for description in descriptions {
        assert!(!description.is_empty());
        assert!(!description.contains(config().cluster_secret.as_deref().unwrap()));
    }
}
