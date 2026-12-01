//! Bounded snapshots and stable-content polling for an already running daemon.

use super::lifecycle::Updates;
use super::{Observation, Policy, Rejection};
use crate::config::Config;
#[cfg(test)]
use crate::config::file::MAX_CONFIG_BYTES;
use crate::config::file::{self, READ_BUDGET};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const POLL_INTERVAL: Duration = Duration::from_secs(1);
type Snapshot = (Vec<u8>, Arc<Config>);

pub(crate) trait Reader {
    async fn read(&mut self) -> Result<Snapshot, Rejection>;
}

pub(crate) struct FileReader {
    path: PathBuf,
    in_flight: Option<tokio::task::JoinHandle<Result<Snapshot, Rejection>>>,
}

impl FileReader {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            in_flight: None,
        }
    }
}

impl Reader for FileReader {
    async fn read(&mut self) -> Result<Snapshot, Rejection> {
        let task = self.in_flight.get_or_insert_with(|| {
            let path = self.path.clone();
            // Lifetime: one read-only task at a time; slow filesystem retries reuse it.
            tokio::task::spawn_blocking(move || read_snapshot(&path))
        });
        match tokio::time::timeout(READ_BUDGET, task).await {
            Err(_) => Err(Rejection::Unreadable),
            Ok(result) => {
                self.in_flight.take();
                result.unwrap_or(Err(Rejection::Unreadable))
            }
        }
    }
}

impl Drop for FileReader {
    fn drop(&mut self) {
        if let Some(task) = self.in_flight.take() {
            task.abort();
        }
    }
}

fn read_snapshot(path: &Path) -> Result<Snapshot, Rejection> {
    let raw = file::read_snapshot(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::FileTooLarge {
            Rejection::TooLarge
        } else {
            Rejection::Unreadable
        }
    })?;
    let text = std::str::from_utf8(&raw).map_err(|_| Rejection::Invalid)?;
    let config = Config::parse_snapshot(text, path, false).map_err(|_| Rejection::Invalid)?;
    Ok((raw, config))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Applied,
    Pending,
    Rejected(Rejection),
}

pub(crate) struct PollingSource<R> {
    reader: R,
}

pub(crate) type FileSource = PollingSource<FileReader>;

impl FileSource {
    pub(crate) fn from_path(path: PathBuf) -> Self {
        Self::new(FileReader::new(path))
    }
}

impl<R: Reader> PollingSource<R> {
    fn new(reader: R) -> Self {
        Self { reader }
    }
}

impl<R: Reader> Updates for PollingSource<R> {
    async fn next(&mut self, active: Arc<Config>) -> anyhow::Result<Arc<Config>> {
        let mut policy = Policy::new(active)?;
        let mut last_state = Some(State::Applied);
        loop {
            tokio::time::sleep(POLL_INTERVAL).await;
            let observation = match self.reader.read().await {
                Ok((raw, cfg)) => policy.observe(&raw, Ok(cfg)),
                Err(reason) => policy.observe(&[], Err(reason)),
            };
            let state = match observation {
                Observation::Apply(cfg) => return Ok(cfg),
                Observation::Active => State::Applied,
                Observation::Pending => State::Pending,
                Observation::Rejected(reason) => State::Rejected(reason),
            };
            if last_state == Some(state) {
                continue;
            }
            match state {
                State::Applied => {
                    tracing::info!(state = "applied", "configuration matches active runtime")
                }
                State::Pending => tracing::info!(
                    state = "pending",
                    "waiting for a stable local configuration"
                ),
                State::Rejected(reason) => tracing::warn!(
                    state = "rejected",
                    reason = reason.reason(),
                    "configuration candidate rejected"
                ),
            }
            last_state = Some(state);
        }
    }
}

#[cfg(test)]
#[path = "source_tests.rs"]
mod tests;
