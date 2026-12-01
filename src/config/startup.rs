//! Initial loading must not block the executor or shutdown signals (#56).

use super::{Config, file::READ_BUDGET};
use anyhow::Context;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;

pub(crate) async fn load(
    path: PathBuf,
    shutdown: impl Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<Option<Arc<Config>>> {
    load_with(move || Config::load_path(path), shutdown).await
}

async fn load_with<T: Send + 'static>(
    read: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
    shutdown: impl Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<Option<T>> {
    // Owned by this startup attempt; abort queued work on completion/cancellation. A running
    // blocking read cannot be interrupted, so process_runtime also bounds executor shutdown.
    let mut task = tokio::task::spawn_blocking(read);
    let result = tokio::select! {
        biased;
        result = shutdown => result.map(|()| None),
        result = tokio::time::timeout(READ_BUDGET, &mut task) => {
            match result {
                Ok(result) => result.context("initial configuration reader failed").and_then(|result| result).map(Some),
                Err(error) => Err(anyhow::Error::new(error).context("initial configuration read timed out")),
            }
        }
    };
    task.abort();
    result
}

#[cfg(test)]
#[path = "startup_tests.rs"]
mod tests;
