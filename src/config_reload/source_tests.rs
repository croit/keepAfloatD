use super::*;
use crate::config_reload::tests::{changed, config};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "keepafloatd-reload-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    fn yaml(&self) -> PathBuf {
        let path = self.0.join("config.yaml");
        std::fs::write(&path, serde_yaml::to_string(config().as_ref()).unwrap()).unwrap();
        path
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn snapshot_loads_and_validates_the_exact_bounded_file() {
    let fixture = Fixture::new();
    let path = fixture.yaml();
    let (raw, cfg) = read_snapshot(&path).unwrap();
    assert_eq!(raw, std::fs::read(&path).unwrap());
    assert_eq!(
        cfg.cluster_config_fingerprint().unwrap(),
        config().cluster_config_fingerprint().unwrap()
    );
    assert_eq!(read_snapshot(&fixture.0).err(), Some(Rejection::Unreadable));
    assert_eq!(
        read_snapshot(&fixture.0.join("missing")).err(),
        Some(Rejection::Unreadable)
    );
    std::fs::write(&path, b"\xff").unwrap();
    assert_eq!(read_snapshot(&path).err(), Some(Rejection::Invalid));
    std::fs::write(&path, "health: [partial").unwrap();
    assert_eq!(read_snapshot(&path).err(), Some(Rejection::Invalid));
    let file = std::fs::File::create(&path).unwrap();
    file.set_len(MAX_CONFIG_BYTES + 1).unwrap();
    assert_eq!(read_snapshot(&path).err(), Some(Rejection::TooLarge));
}

#[test]
fn snapshots_recheck_relative_secret_files_even_when_yaml_is_unchanged() {
    let fixture = Fixture::new();
    let path = fixture.yaml();
    let mut value = serde_json::to_value(config().as_ref()).unwrap();
    value.as_object_mut().unwrap().remove("cluster_secret");
    value["cluster_secret_file"] = "secret".into();
    std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
    let secret = fixture.0.join("secret");
    std::fs::write(&secret, "first-secret-0123456789abcdef01234").unwrap();
    let (first, before) = read_snapshot(&path).unwrap();
    std::fs::write(&secret, "second-secret-0123456789abcdef0123").unwrap();
    let (second, after) = read_snapshot(&path).unwrap();
    assert_eq!(first, second);
    assert_ne!(before.cluster_secret, after.cluster_secret);
    let mut policy = Policy::new(before).unwrap();
    assert!(matches!(
        policy.observe(&second, Ok(after)),
        Observation::Rejected(Rejection::Secret)
    ));
    std::fs::write(&secret, "invalid").unwrap();
    assert_eq!(read_snapshot(&path).err(), Some(Rejection::Invalid));
}

struct ScriptedReader(VecDeque<Result<Snapshot, Rejection>>);

impl Reader for ScriptedReader {
    async fn read(&mut self) -> Result<Snapshot, Rejection> {
        self.0.pop_front().expect("unexpected extra snapshot read")
    }
}

#[tokio::test(start_paused = true)]
async fn polling_waits_between_stable_samples_and_recovers_after_invalid_input() {
    let candidate = changed(|c| c.health.command = vec!["/bin/false".into()]);
    let reader = ScriptedReader(
        [
            Err(Rejection::Invalid),
            Ok((b"first".to_vec(), candidate.clone())),
            Ok((b"second".to_vec(), candidate.clone())),
            Ok((b"second".to_vec(), candidate)),
        ]
        .into(),
    );
    let mut source = PollingSource::new(reader);
    let start = tokio::time::Instant::now();
    let selected = source.next(config()).await.unwrap();
    assert_eq!(selected.health.command, ["/bin/false"]);
    assert_eq!(start.elapsed(), POLL_INTERVAL * 4);
}

#[tokio::test]
async fn a_file_reader_delivers_a_snapshot_and_clears_the_completed_read() {
    let fixture = Fixture::new();
    let mut source = FileSource::from_path(fixture.yaml());
    assert!(source.reader.read().await.is_ok());
    assert!(source.reader.in_flight.is_none());
}

#[tokio::test(start_paused = true)]
async fn slow_reads_reuse_one_task_and_can_deliver_its_later_result() {
    let (send, receive) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move { receive.await.unwrap() });
    let task_id = task.id();
    let mut reader = FileReader {
        path: PathBuf::new(),
        in_flight: Some(task),
    };
    assert_eq!(reader.read().await.err(), Some(Rejection::Unreadable));
    assert_eq!(reader.in_flight.as_ref().unwrap().id(), task_id);
    assert_eq!(reader.read().await.err(), Some(Rejection::Unreadable));
    assert_eq!(reader.in_flight.as_ref().unwrap().id(), task_id);
    send.send(Ok((b"content".to_vec(), config()))).unwrap();
    assert!(reader.read().await.is_ok());
    assert!(reader.in_flight.is_none());
}

#[tokio::test]
async fn a_failed_read_task_is_reported_without_panicking_the_runtime() {
    let task = tokio::spawn(async { panic!("read task failed") });
    let mut reader = FileReader {
        path: PathBuf::new(),
        in_flight: Some(task),
    };
    assert_eq!(reader.read().await.err(), Some(Rejection::Unreadable));
    assert!(reader.in_flight.is_none());
}

#[tokio::test(start_paused = true)]
async fn applied_and_repeated_rejected_snapshots_do_not_request_a_restart() {
    let local = changed(|c| c.health.command = vec!["/bin/false".into()]);
    let shared = changed(|c| c.health.interval_ms = 1100);
    let reader = ScriptedReader(
        [
            Ok((b"active".to_vec(), config())),
            Ok((b"same active".to_vec(), config())),
            Ok((b"shared".to_vec(), shared.clone())),
            Ok((b"shared".to_vec(), shared)),
            Ok((b"local".to_vec(), local.clone())),
            Ok((b"local".to_vec(), local)),
        ]
        .into(),
    );
    let mut source = PollingSource::new(reader);
    assert_eq!(
        source.next(config()).await.unwrap().health.command,
        ["/bin/false"]
    );
}

#[test]
fn a_blocked_snapshot_does_not_hold_process_exit_after_daemon_cleanup() {
    let (release, blocked) = std::sync::mpsc::channel();
    let (finished, reader_finished) = std::sync::mpsc::channel();
    let (completed, runtime_completed) = std::sync::mpsc::channel();
    let owner = std::thread::spawn(move || {
        let result = crate::process_runtime::run(
            async {
                let (started, reader_started) = tokio::sync::oneshot::channel();
                let task = tokio::task::spawn_blocking(move || {
                    let _ = started.send(());
                    let _ = blocked.recv();
                    let _ = finished.send(());
                    Err(Rejection::Unreadable)
                });
                reader_started.await?;
                drop(FileReader {
                    path: PathBuf::new(),
                    in_flight: Some(task),
                });
                Ok(())
            },
            Duration::ZERO,
        );
        let _ = completed.send(result);
    });

    let outcome = runtime_completed.recv_timeout(Duration::from_secs(2));
    let _ = release.send(());
    let reader_stopped = reader_finished.recv_timeout(Duration::from_secs(2));
    owner.join().unwrap();
    assert!(reader_stopped.is_ok(), "blocked reader did not clean up");
    assert!(
        outcome.is_ok(),
        "process exit waited for the blocked snapshot after daemon cleanup"
    );
    outcome.unwrap().unwrap();
}
