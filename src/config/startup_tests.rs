use super::*;
use std::io;

#[tokio::test]
async fn initial_loader_resolves_relative_secrets_and_preserves_errors() {
    let dir = std::env::temp_dir().join(format!("kaf-initial-load-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let source = include_str!("../../config.example.yaml").replace(
        "cluster_secret: \"replace-me-with-a-random-32-byte-string\"",
        "cluster_secret_file: \"secret\"",
    );
    std::fs::write(dir.join("config.yaml"), source).unwrap();
    std::fs::write(dir.join("secret"), "initial-load-test-secret-0123456789").unwrap();
    let config = load(dir.join("config.yaml"), std::future::pending())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(config.node_id, 1);
    assert_eq!(
        config.cluster_secret.as_deref(),
        Some("initial-load-test-secret-0123456789")
    );
    let error = load(dir.join("missing.yaml"), std::future::pending())
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::NotFound
    );
    std::fs::write(dir.join("config.yaml"), b"\xff").unwrap();
    let error = load(dir.join("config.yaml"), std::future::pending())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("UTF-8"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn initial_loader_reports_worker_panics() {
    let error = load_with::<u8>(|| panic!("reader panic fixture"), std::future::pending())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("reader failed"));
    assert!(
        error
            .downcast_ref::<tokio::task::JoinError>()
            .unwrap()
            .is_panic()
    );
}

#[tokio::test]
async fn initial_loader_bounds_a_blocked_reader_without_blocking_the_executor() {
    let (started, ready) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let task = tokio::spawn(load_with(
        move || {
            started.send(()).unwrap();
            blocked.recv().unwrap();
            Ok(7_u8)
        },
        std::future::pending(),
    ));
    ready.await.unwrap();
    tokio::time::pause();
    tokio::time::advance(READ_BUDGET + std::time::Duration::from_millis(1)).await;
    let result = task.await.unwrap();
    release.send(()).unwrap();
    assert!(result.unwrap_err().to_string().contains("read timed out"));
}

#[tokio::test]
async fn initial_loader_observes_stop_and_restart_during_a_blocked_read() {
    for restart in [false, true] {
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(load_with(
            move || {
                started.send(()).unwrap();
                blocked.recv().unwrap();
                Ok(7_u8)
            },
            async move { stopped.await.unwrap() },
        ));
        ready.await.unwrap();
        stop.send(if restart {
            Err(anyhow::anyhow!("restart requested"))
        } else {
            Ok(())
        })
        .unwrap();
        let result = task.await.unwrap();
        release.send(()).unwrap();
        if restart {
            assert_eq!(result.unwrap_err().to_string(), "restart requested");
        } else {
            assert!(result.unwrap().is_none());
        }
    }
}
