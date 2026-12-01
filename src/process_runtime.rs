//! Own the process executor after the daemon finishes its ordered teardown.

use std::future::Future;
use std::time::Duration;

pub(crate) fn run(
    work: impl Future<Output = anyhow::Result<()>>,
    shutdown_budget: Duration,
) -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(work);
    // #51: read-only filesystem work must not hold process exit after daemon cleanup.
    runtime.shutdown_timeout(shutdown_budget);
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    #[test]
    fn runs_the_daemon_future_before_returning_success() {
        let completed = AtomicBool::new(false);
        run(
            async {
                completed.store(true, Ordering::SeqCst);
                Ok(())
            },
            Duration::ZERO,
        )
        .unwrap();
        assert!(completed.load(Ordering::SeqCst));
    }

    #[test]
    fn preserves_the_daemon_error_after_runtime_shutdown() {
        let result = run(
            async { Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied).into()) },
            Duration::ZERO,
        );
        assert_eq!(
            result
                .unwrap_err()
                .downcast::<std::io::Error>()
                .unwrap()
                .kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }
}
