use super::*;
use crate::config_reload::tests::{changed, config};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

struct ScriptedUpdates(VecDeque<anyhow::Result<Arc<Config>>>);

impl Updates for ScriptedUpdates {
    async fn next(&mut self, _active: Arc<Config>) -> anyhow::Result<Arc<Config>> {
        match self.0.pop_front() {
            Some(result) => result,
            None => std::future::pending().await,
        }
    }
}

#[derive(Default)]
struct FakeRunner {
    events: Arc<Mutex<Vec<String>>>,
    starts: usize,
    intents: Arc<Mutex<Vec<RuntimeStop>>>,
    stop_at: Option<(usize, oneshot::Sender<()>)>,
    cleanup_started: Option<oneshot::Sender<()>>,
    cleanup_gate: Option<oneshot::Receiver<()>>,
    fail_cleanup: bool,
    fatal: Option<u8>,
    early_exit: bool,
}

impl Runner for FakeRunner {
    type Outcome = u8;

    async fn run(
        &mut self,
        config: Arc<Config>,
        shutdown: impl std::future::Future<Output = RuntimeStop>,
    ) -> anyhow::Result<Option<u8>> {
        self.starts += 1;
        self.events.lock().unwrap().push(format!(
            "start:{}:{}",
            self.starts, config.health.command[0]
        ));
        if self.early_exit {
            return Ok(None);
        }
        if self
            .stop_at
            .as_ref()
            .is_some_and(|(count, _)| *count == self.starts)
        {
            self.stop_at.take().unwrap().1.send(()).unwrap();
        }
        let intent = shutdown.await;
        self.intents.lock().unwrap().push(intent);
        self.events
            .lock()
            .unwrap()
            .push(format!("cleanup:{}", self.starts));
        if let Some(started) = self.cleanup_started.take() {
            started.send(()).unwrap();
        }
        if let Some(gate) = self.cleanup_gate.take() {
            gate.await.unwrap();
        }
        anyhow::ensure!(!self.fail_cleanup, "old VIP cleanup failed");
        self.events
            .lock()
            .unwrap()
            .push(format!("released:{}", self.starts));
        Ok(self.fatal.take())
    }
}

fn updates() -> ScriptedUpdates {
    ScriptedUpdates(
        [Ok(changed(|c| {
            c.health.command = vec!["/bin/false".into()]
        }))]
        .into(),
    )
}

#[tokio::test]
async fn replacement_uses_new_config_only_after_old_cleanup_completes() {
    let (stop, stopped) = oneshot::channel();
    let runner = FakeRunner {
        stop_at: Some((2, stop)),
        ..Default::default()
    };
    let events = runner.events.clone();
    let intents = runner.intents.clone();
    let result = supervise(config(), updates(), runner, async {
        stopped.await.unwrap();
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(result, None);
    assert_eq!(
        *intents.lock().unwrap(),
        [RuntimeStop::Reconfigure, RuntimeStop::Process]
    );
    assert_eq!(
        *events.lock().unwrap(),
        [
            "start:1:/bin/true",
            "cleanup:1",
            "released:1",
            "start:2:/bin/false",
            "cleanup:2",
            "released:2",
        ]
    );
}

#[tokio::test]
async fn cleanup_failure_prevents_replacement() {
    let runner = FakeRunner {
        fail_cleanup: true,
        ..Default::default()
    };
    let events = runner.events.clone();
    let error = supervise(config(), updates(), runner, std::future::pending())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("old VIP cleanup failed"));
    assert_eq!(*events.lock().unwrap(), ["start:1:/bin/true", "cleanup:1"]);
}

#[tokio::test]
async fn a_stop_during_cleanup_prevents_the_next_runtime() {
    let (stop, stopped) = oneshot::channel();
    let (entered, cleanup_started) = oneshot::channel();
    let (release, cleanup_gate) = oneshot::channel();
    let runner = FakeRunner {
        cleanup_started: Some(entered),
        cleanup_gate: Some(cleanup_gate),
        ..Default::default()
    };
    let events = runner.events.clone();
    let task = tokio::spawn(supervise(config(), updates(), runner, async {
        stopped.await.unwrap();
        Ok(())
    }));
    cleanup_started.await.unwrap();
    stop.send(()).unwrap();
    release.send(()).unwrap();
    assert_eq!(task.await.unwrap().unwrap(), None);
    assert_eq!(
        *events.lock().unwrap(),
        ["start:1:/bin/true", "cleanup:1", "released:1"]
    );
}

#[tokio::test]
async fn fatal_outcome_prevents_replacement_even_after_an_update_request() {
    let runner = FakeRunner {
        fatal: Some(7),
        ..Default::default()
    };
    let events = runner.events.clone();
    assert_eq!(
        supervise(config(), updates(), runner, std::future::pending())
            .await
            .unwrap(),
        Some(7)
    );
    assert_eq!(
        *events.lock().unwrap(),
        ["start:1:/bin/true", "cleanup:1", "released:1"]
    );
}

#[tokio::test]
async fn update_source_failure_cleans_the_runtime_then_propagates() {
    let runner = FakeRunner::default();
    let events = runner.events.clone();
    let source = ScriptedUpdates([Err(anyhow::anyhow!("source failed"))].into());
    let error = supervise(config(), source, runner, std::future::pending())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("source failed"));
    assert_eq!(
        *events.lock().unwrap(),
        ["start:1:/bin/true", "cleanup:1", "released:1"]
    );
}

#[tokio::test]
async fn stop_before_start_produces_no_runtime_effects() {
    let runner = FakeRunner::default();
    let events = runner.events.clone();
    let error = supervise(config(), updates(), runner, async {
        anyhow::bail!("restart signal")
    })
    .await
    .unwrap_err();
    assert!(error.to_string().contains("restart signal"));
    assert!(events.lock().unwrap().is_empty());
}

#[tokio::test]
async fn unexpected_runtime_completion_is_an_error() {
    let runner = FakeRunner {
        early_exit: true,
        ..Default::default()
    };
    assert!(
        supervise(config(), updates(), runner, std::future::pending())
            .await
            .is_err()
    );
}
