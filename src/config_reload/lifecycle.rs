//! Replace a runtime only after its complete graceful teardown.

use crate::config::Config;
use std::future::Future;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RuntimeStop {
    Process,
    Reconfigure,
}

impl From<()> for RuntimeStop {
    fn from((): ()) -> Self {
        Self::Process
    }
}

pub(crate) trait Updates {
    async fn next(&mut self, active: Arc<Config>) -> anyhow::Result<Arc<Config>>;
}

pub(crate) trait Runner {
    type Outcome;

    async fn run(
        &mut self,
        config: Arc<Config>,
        shutdown: impl Future<Output = RuntimeStop>,
    ) -> anyhow::Result<Option<Self::Outcome>>;
}

enum Request {
    Stop(anyhow::Result<()>),
    Replace(anyhow::Result<Arc<Config>>),
}

pub(crate) async fn supervise<R: Runner, S: Updates>(
    mut active: Arc<Config>,
    mut updates: S,
    mut runner: R,
    shutdown: impl Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<Option<R::Outcome>> {
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            result = &mut shutdown => return result.map(|()| None),
            () = std::future::ready(()) => {}
        }
        let mut request = None;
        let outcome = runner
            .run(active.clone(), async {
                let selected = tokio::select! {
                    biased;
                    result = &mut shutdown => Request::Stop(result),
                    result = updates.next(active.clone()) => Request::Replace(result),
                };
                let intent = match &selected {
                    Request::Replace(Ok(_)) => RuntimeStop::Reconfigure,
                    _ => RuntimeStop::Process,
                };
                request = Some(selected);
                intent
            })
            .await?;
        if outcome.is_some() {
            return Ok(outcome);
        }
        match request {
            Some(Request::Stop(result)) => return result.map(|()| None),
            Some(Request::Replace(candidate)) => {
                active = candidate?;
            }
            None => anyhow::bail!("runtime stopped without a lifecycle request"),
        }
    }
}

#[cfg(test)]
#[path = "lifecycle_tests.rs"]
mod tests;
