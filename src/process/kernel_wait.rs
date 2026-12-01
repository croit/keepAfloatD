//! What a child that outlived its deadline was doing in the kernel (#36).
//!
//! A child that survives SIGKILL past the reap bound is blocked inside the kernel, and the
//! timeout alone cannot say where. These reads are taken on the failure path only.

use std::fmt;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// Stack frames kept: the wait and the few callers that say what it waits for.
const MAX_FRAMES: usize = 12;
/// Readers that may still be stuck at once; past this, diagnostics are skipped rather than
/// piling up threads on a node whose commands keep timing out.
const MAX_OUTSTANDING: usize = 4;
static OUTSTANDING: AtomicUsize = AtomicUsize::new(0);

/// One child's kernel state as `/proc` reported it at one moment.
#[derive(Debug)]
pub(super) struct KernelWait {
    state: String,
    wchan: String,
    stack: String,
}

/// Reads `pid`'s state from `proc_root`, describing each file it could not read instead of
/// failing: the snapshot only adds to an error that is reported either way.
pub(super) fn snapshot(proc_root: &Path, pid: i32) -> KernelWait {
    let dir = proc_root.join(pid.to_string());
    let read = |name: &str, parse: fn(&str) -> String| {
        fs::read_to_string(dir.join(name))
            .map_or_else(|error| format!("unreadable: {error}"), |text| parse(&text))
    };
    KernelWait {
        state: read("status", state_of),
        wchan: read("wchan", |text| text.trim().to_owned()),
        stack: read("stack", frames_of),
    }
}

/// `read` on a thread of its own, waited for at most `budget`.
///
/// Reading `/proc/<pid>/stack` can wait on a lock the child itself holds, so the read must
/// never delay the kill and reap it describes. A detached thread rather than `spawn_blocking`,
/// whose stuck task would also hold up runtime shutdown.
pub(super) async fn within(
    budget: Duration,
    read: impl FnOnce() -> KernelWait + Send + 'static,
) -> String {
    within_limited(&OUTSTANDING, MAX_OUTSTANDING, budget, read).await
}

async fn within_limited(
    outstanding: &'static AtomicUsize,
    limit: usize,
    budget: Duration,
    read: impl FnOnce() -> KernelWait + Send + 'static,
) -> String {
    let Some(slot) = Slot::take(outstanding, limit) else {
        return format!("{{unavailable: earlier reads still stuck, limit {limit}}}");
    };
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let spawned = std::thread::Builder::new()
        .name("kernel-wait".into())
        .spawn(move || {
            // Held until the read returns, however long after the caller gave up on it.
            let _slot = slot;
            let _ = sender.send(read());
        });
    if let Err(error) = spawned {
        return format!("{{unavailable: {error}}}");
    }
    match tokio::time::timeout(budget, receiver).await {
        Ok(Ok(wait)) => wait.to_string(),
        Ok(Err(_)) => "{unavailable: reader stopped}".to_owned(),
        Err(_) => format!("{{unavailable: not read within {}ms}}", budget.as_millis()),
    }
}

/// One reader's share of `outstanding`, given back when the reader is dropped.
struct Slot(&'static AtomicUsize);

impl Slot {
    fn take(outstanding: &'static AtomicUsize, limit: usize) -> Option<Self> {
        outstanding
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |taken| {
                (taken < limit).then_some(taken + 1)
            })
            .ok()
            .map(|_| Self(outstanding))
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn state_of(status: &str) -> String {
    status
        .lines()
        .find_map(|line| line.strip_prefix("State:"))
        .map_or_else(|| "absent".to_owned(), |state| state.trim().to_owned())
}

/// `[<0>] rtnl_lock+0x15/0x20` lines as `rtnl_lock`, innermost first.
fn frames_of(stack: &str) -> String {
    stack
        .lines()
        .filter_map(|line| {
            let frame = line.rsplit_once("] ").map_or(line, |(_, frame)| frame);
            let function = frame
                .split_once('+')
                .map_or(frame, |(function, _)| function);
            let function = function.trim();
            (!function.is_empty()).then_some(function)
        })
        .take(MAX_FRAMES)
        .collect::<Vec<_>>()
        .join(" < ")
}

impl fmt::Display for KernelWait {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{{state={} wchan={} stack=[{}]}}",
            self.state, self.wchan, self.stack
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    /// A `/proc` stand-in removed when the test ends.
    struct FakeProc(PathBuf);

    impl FakeProc {
        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for FakeProc {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn empty_proc() -> FakeProc {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = std::env::temp_dir().join(format!(
            "keepafloatd-kernel-wait-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        FakeProc(root)
    }

    fn fake_proc(files: &[(&str, &str)]) -> FakeProc {
        let root = empty_proc();
        let dir = root.path().join("42");
        fs::create_dir(&dir).unwrap();
        for (name, content) in files {
            fs::write(dir.join(name), content).unwrap();
        }
        root
    }

    #[test]
    fn a_blocked_child_reports_its_state_wait_channel_and_stack() {
        let root = fake_proc(&[
            (
                "status",
                "Name:\tip\nUmask:\t0022\nState:\tD (disk sleep)\nTgid:\t42\n",
            ),
            ("wchan", "rtnl_lock"),
            (
                "stack",
                "[<0>] __mutex_lock.constprop.0+0x2c5/0x6a0\n[<0>] rtnl_lock+0x15/0x20\n\
                 [<0>] rtnetlink_rcv_msg+0x12d/0x3a0\n",
            ),
        ]);

        let wait = snapshot(root.path(), 42).to_string();

        assert_eq!(
            wait,
            "{state=D (disk sleep) wchan=rtnl_lock \
             stack=[__mutex_lock.constprop.0 < rtnl_lock < rtnetlink_rcv_msg]}"
        );
    }

    #[test]
    fn an_unreadable_file_is_described_rather_than_dropped() {
        let root = fake_proc(&[("status", "State:\tS (sleeping)\n"), ("wchan", "0")]);

        let wait = snapshot(root.path(), 42).to_string();

        assert!(
            wait.starts_with("{state=S (sleeping) wchan=0 stack=[unreadable: "),
            "{wait}"
        );
    }

    #[test]
    fn a_vanished_child_reports_every_file_unreadable() {
        let root = empty_proc();

        let wait = snapshot(root.path(), 42).to_string();

        assert_eq!(wait.matches("unreadable: ").count(), 3, "{wait}");
    }

    #[test]
    fn a_deep_stack_keeps_only_its_innermost_frames() {
        let stack: String = (0..20)
            .map(|frame| format!("[<0>] frame{frame}+0x1/0x2\n"))
            .collect();
        let root = fake_proc(&[("status", "State:\tD\n"), ("wchan", "x"), ("stack", &stack)]);

        let wait = snapshot(root.path(), 42).to_string();

        assert!(wait.contains("frame0 < frame1"), "{wait}");
        assert!(wait.contains("frame11]"), "{wait}");
        assert!(!wait.contains("frame12"), "{wait}");
    }

    fn sample() -> KernelWait {
        KernelWait {
            state: "D".into(),
            wchan: "rtnl_lock".into(),
            stack: String::new(),
        }
    }

    #[tokio::test]
    async fn a_read_within_its_budget_is_reported() {
        let wait = within(Duration::from_secs(5), sample).await;

        assert_eq!(wait, "{state=D wchan=rtnl_lock stack=[]}");
    }

    #[tokio::test]
    async fn a_stalled_read_gives_up_at_its_budget() {
        let started = std::time::Instant::now();

        let wait = within(Duration::from_millis(20), || {
            std::thread::sleep(Duration::from_secs(2));
            sample()
        })
        .await;

        assert_eq!(wait, "{unavailable: not read within 20ms}");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "a stalled /proc read must not hold the caller: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn stalled_readers_are_capped_until_they_exit() {
        static OUTSTANDING: AtomicUsize = AtomicUsize::new(0);
        let stalled = || {
            std::thread::sleep(Duration::from_millis(300));
            sample()
        };

        let first = within_limited(&OUTSTANDING, 1, Duration::from_millis(10), stalled).await;
        let second = within_limited(&OUTSTANDING, 1, Duration::from_secs(5), sample).await;

        assert_eq!(first, "{unavailable: not read within 10ms}");
        assert_eq!(second, "{unavailable: earlier reads still stuck, limit 1}");

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while OUTSTANDING.load(Ordering::SeqCst) > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the stalled reader never gave its slot back"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let third = within_limited(&OUTSTANDING, 1, Duration::from_secs(5), sample).await;
        assert_eq!(third, "{state=D wchan=rtnl_lock stack=[]}");
    }
}
