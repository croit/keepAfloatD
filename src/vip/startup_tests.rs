use super::*;
use std::io;
use std::os::unix::process::ExitStatusExt;
use std::process::{ExitStatus, Output};

fn success(stdout: &[u8]) -> Output {
    Output {
        status: ExitStatus::from_raw(0),
        stdout: stdout.to_vec(),
        stderr: Vec::new(),
    }
}

async fn fixture(prefixes: &[u8]) -> std::sync::Arc<LocalVip> {
    let vip = LocalVip::new(false);
    let addresses = serde_json::to_vec(&serde_json::json!([{
        "ifname": "eth0",
        "addr_info": prefixes.iter().map(|prefix| serde_json::json!({
            "family": "inet", "local": "192.0.2.30", "prefixlen": prefix
        })).collect::<Vec<_>>()
    }]))
    .unwrap();
    vip.force_startup_discovery_result(Ok(success(&addresses)))
        .await;
    vip.force_startup_marker_discovery_results(
        Ok(success(
            br#"[{"type":"throw","dst":"192.0.2.30","table":10246,"protocol":246}]"#,
        )),
        Ok(success(b"[]")),
    )
    .await;
    for prefix in prefixes {
        vip.force_next_startup_cleanup_results(
            ("eth0", "192.0.2.30".parse().unwrap(), *prefix),
            Ok(ExitStatus::from_raw(0)),
            None,
        )
        .await;
    }
    vip.force_marker_delete_results(
        "192.0.2.30".parse().unwrap(),
        vec![Ok(ExitStatus::from_raw(0))],
    )
    .await;
    vip
}

#[tokio::test]
async fn startup_cleanup_reclaims_both_prefixes_before_removing_marker() {
    for prefixes in [[24, 32], [32, 24]] {
        let vip = fixture(&prefixes).await;
        vip.force_unbind_probe_results("192.0.2.30".parse().unwrap(), vec![Ok(success(b""))])
            .await;
        vip.startup_cleanup(&[("192.0.2.30/28".parse().unwrap(), "eth0".into())])
            .await
            .unwrap();
        assert_eq!(
            vip.remaining_forced_unbind_results().await,
            0,
            "every discovered prefix must be deleted"
        );
        assert_eq!(vip.remaining_marker_delete_results().await, 0);
    }
}

#[tokio::test]
async fn startup_cleanup_retains_marker_if_final_address_absence_is_unproven() {
    for prefixes in [vec![], vec![32]] {
        let outcomes = [
            Ok(success(b"2: eth0 inet 192.0.2.30/24")),
            Ok(Output {
                status: ExitStatus::from_raw(2 << 8),
                ..success(b"")
            }),
            Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "query denied",
            )),
        ];
        for outcome in outcomes {
            let vip = fixture(&prefixes).await;
            vip.force_unbind_probe_results("192.0.2.30".parse().unwrap(), vec![outcome])
                .await;
            assert!(
                vip.startup_cleanup(&[]).await.is_err(),
                "successful deletes or an empty inventory are insufficient to remove the marker"
            );
            assert_eq!(vip.remaining_marker_delete_results().await, 1);
        }
    }
}
