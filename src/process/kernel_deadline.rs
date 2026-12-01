//! Kernel-enforced expiry for a pending VIP writer (#57).

use std::io;
use std::time::{Duration, Instant};

/// A pending writer must not survive the authority under which it was started.
/// #57: this timer is enforced by Linux even while every userspace thread is stopped.
/// Keep it in the child-reaping task, not in the cancellable caller. Disarm only after
/// the writer is reaped; otherwise leave it armed so expiry also kills orphan writers.
pub(crate) struct KernelDeadline {
    timer: libc::timer_t,
}

#[allow(unsafe_code)]
// SAFETY: the POSIX timer identifier is process-wide, not a dereferenced Rust pointer.
// Ownership is unique and all operations consume or exclusively drop that ownership.
unsafe impl Send for KernelDeadline {}

impl KernelDeadline {
    pub(crate) fn arm(deadline: Instant) -> io::Result<Self> {
        #[allow(unsafe_code)]
        // SAFETY: libc timespec is a C struct of integers; clock_gettime fills it synchronously.
        let mut clock: libc::timespec = unsafe { std::mem::zeroed() };
        #[allow(unsafe_code)]
        // SAFETY: clock points to a live correctly aligned timespec. BOOTTIME also counts host
        // suspend; sampling it before Instant makes an interrupted conversion conservative.
        if unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut clock) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|duration| !duration.is_zero())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::TimedOut, "VIP writer authority expired")
            })?;
        let expires = absolute_expiry(clock, remaining)?;
        #[allow(unsafe_code)]
        // SAFETY: sigevent is a C struct/union; zero is valid initialization for its unused fields.
        let mut event: libc::sigevent = unsafe { std::mem::zeroed() };
        event.sigev_notify = libc::SIGEV_SIGNAL;
        event.sigev_signo = libc::SIGKILL;
        let mut timer = std::ptr::null_mut();
        #[allow(unsafe_code)]
        // SAFETY: event and timer are live output/input objects; SIGKILL requires no userspace
        // handler and cannot be masked by a stopped owner.
        if unsafe { libc::timer_create(libc::CLOCK_BOOTTIME, &mut event, &mut timer) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let guard = Self { timer };
        let setting = libc::itimerspec {
            it_interval: libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            },
            it_value: expires,
        };
        #[allow(unsafe_code)]
        // SAFETY: the uniquely owned timer is live. Absolute expiry prevents a suspension before
        // this syscall from starting a fresh relative timeout after the authority has expired.
        if unsafe {
            libc::timer_settime(timer, libc::TIMER_ABSTIME, &setting, std::ptr::null_mut())
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(guard)
    }

    pub(crate) fn leave_armed(self) {
        // #57: failed reap is not permission to cancel the writer fence. Linux releases this
        // timer with the process; until then its already-armed deadline remains load-bearing.
        std::mem::forget(self);
    }
}

fn absolute_expiry(clock: libc::timespec, remaining: Duration) -> io::Result<libc::timespec> {
    let overflow = || io::Error::new(io::ErrorKind::InvalidInput, "VIP writer deadline overflow");
    // #59: infer the timespec field's ABI type instead of musl's deprecated time_t alias.
    let seconds = remaining.as_secs().try_into().map_err(|_| overflow())?;
    let nanos = clock
        .tv_nsec
        .checked_add(remaining.subsec_nanos().into())
        .ok_or_else(overflow)?;
    let seconds = clock
        .tv_sec
        .checked_add(seconds)
        .and_then(|seconds| seconds.checked_add((nanos / 1_000_000_000) as _))
        .ok_or_else(overflow)?;
    Ok(libc::timespec {
        tv_sec: seconds,
        tv_nsec: nanos % 1_000_000_000,
    })
}

/// #57: a writer may not outlive the owner whose kernel deadline authorizes it.
/// The supported writer is the ordinary non-setuid, non-file-capability system binary;
/// privileged exec and arbitrary forked helpers are not this execution boundary.
pub(crate) fn kill_with_parent(command: &mut std::process::Command) -> io::Result<()> {
    use std::os::unix::process::CommandExt;
    let expected = libc::pid_t::try_from(std::process::id())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "owner PID out of range"))?;
    #[allow(unsafe_code)]
    // SAFETY: the child hook only invokes async-signal-safe syscalls and constructs errno-based
    // errors. Parent identity is checked after installing the signal to close the fork/death race.
    unsafe {
        command.pre_exec(move || {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) != 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::getppid() != expected {
                return Err(io::Error::from_raw_os_error(libc::ECHILD));
            }
            Ok(())
        });
    }
    Ok(())
}

/// Cancellation/panic must not disarm a timer before the child is proven reaped.
pub(crate) struct PendingDeadline(Option<KernelDeadline>);

impl PendingDeadline {
    pub(crate) fn new(deadline: KernelDeadline) -> Self {
        Self(Some(deadline))
    }

    pub(crate) fn finish(mut self, reaped: bool) {
        if reaped {
            drop(self.0.take());
        }
    }
}

impl Drop for PendingDeadline {
    fn drop(&mut self) {
        if let Some(deadline) = self.0.take() {
            deadline.leave_armed();
        }
    }
}

impl Drop for KernelDeadline {
    fn drop(&mut self) {
        #[allow(unsafe_code)]
        // SAFETY: this is the sole owner of a successfully created POSIX timer. No task can
        // delete or rearm this identifier concurrently.
        if unsafe { libc::timer_delete(self.timer) } != 0 {
            eprintln!(
                "cannot disarm VIP writer deadline: {}",
                io::Error::last_os_error()
            );
            std::process::abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;
    use std::os::unix::process::ExitStatusExt;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    const MODE: &str = "KEEPAFLOATD_KERNEL_DEADLINE_TEST";

    fn fixture(mode: &str) -> Command {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                &format!(
                    "{}::deadline_fixture",
                    module_path!().split_once("::").unwrap().1
                ),
                "--nocapture",
            ])
            .env(MODE, mode)
            .stdin(Stdio::null())
            .stdout(Stdio::null());
        command
    }

    fn outcome(mode: &str) -> std::process::ExitStatus {
        let mut child = fixture(mode).spawn().unwrap();
        let end = Instant::now() + Duration::from_secs(2);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                return status;
            }
            if Instant::now() >= end {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("kernel deadline fixture {mode} exceeded its bound");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn rejects_expired_authority_without_arming_a_signal() {
        let error = KernelDeadline::arm(Instant::now() - Duration::from_secs(1))
            .err()
            .expect("expired authority must fail");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn stopped_writer_owner_cannot_resume_after_its_deadline() {
        assert_eq!(outcome("stopped").signal(), Some(libc::SIGKILL));
    }

    #[test]
    fn an_armed_deadline_expires_without_an_async_runtime() {
        assert_eq!(outcome("running").signal(), Some(libc::SIGKILL));
    }

    #[test]
    fn reaped_writer_disarms_its_deadline() {
        assert!(outcome("disarmed").success());
    }

    #[test]
    fn an_unsettled_writer_keeps_the_kernel_deadline_armed() {
        assert_eq!(outcome("unsettled").signal(), Some(libc::SIGKILL));
    }

    #[test]
    fn an_exiting_owner_does_not_wait_for_an_unsettled_writer_timer() {
        assert!(outcome("exiting").success());
    }

    #[test]
    fn the_writer_is_parent_bound_before_exec() {
        use std::os::unix::process::CommandExt;
        let mut command = Command::new("/bin/true");
        kill_with_parent(&mut command).unwrap();
        // SAFETY: this additional child hook checks the actual spawning thread's signal before
        // exec. A Rust test fixture would query a different libtest worker thread's setting.
        #[allow(unsafe_code)]
        unsafe {
            command.pre_exec(|| {
                let mut signal: libc::c_int = 0;
                if libc::prctl(libc::PR_GET_PDEATHSIG, &mut signal, 0, 0, 0) != 0 {
                    return Err(io::Error::last_os_error());
                }
                if signal != libc::SIGKILL {
                    return Err(io::Error::from_raw_os_error(libc::EINVAL));
                }
                Ok(())
            });
        }
        assert!(command.status().unwrap().success());
    }

    #[test]
    fn absolute_deadline_carries_nanoseconds_and_rejects_overflow() {
        let clock = libc::timespec {
            tv_sec: 12,
            tv_nsec: 900_000_000,
        };
        let result = absolute_expiry(clock, Duration::from_millis(250)).unwrap();
        assert_eq!((result.tv_sec, result.tv_nsec), (13, 150_000_000));
        assert!(
            absolute_expiry(
                libc::timespec {
                    tv_sec: 1,
                    tv_nsec: 0
                },
                Duration::from_secs(i64::MAX as u64)
            )
            .is_err()
        );
        assert!(absolute_expiry(clock, Duration::MAX).is_err());
    }

    #[test]
    fn nanosecond_carry_cannot_overflow_absolute_deadline() {
        let error = absolute_expiry(
            libc::timespec {
                tv_sec: 1,
                tv_nsec: 999_999_999,
            },
            Duration::new(i64::MAX as u64 - 1, 1),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn a_cancelled_waiter_cannot_drop_the_writer_fence() {
        assert_eq!(outcome("abandoned").signal(), Some(libc::SIGKILL));
    }

    #[test]
    fn deadline_fixture() {
        let Ok(mode) = std::env::var(MODE) else {
            return;
        };
        let guard = KernelDeadline::arm(Instant::now() + Duration::from_millis(150)).unwrap();
        match mode.as_str() {
            "stopped" => {
                // SAFETY: the disposable fixture stops only itself; its parent bounds and reaps it.
                #[allow(unsafe_code)]
                unsafe {
                    libc::raise(libc::SIGSTOP);
                }
                panic!("expired writer resumed");
            }
            "running" => {
                std::thread::sleep(Duration::from_millis(400));
                panic!("deadline was not enforced");
            }
            "disarmed" => {
                PendingDeadline::new(guard).finish(true);
                std::thread::sleep(Duration::from_millis(300));
            }
            "abandoned" => {
                drop(PendingDeadline::new(guard));
                std::thread::sleep(Duration::from_millis(400));
                panic!("abandoned writer lost its deadline");
            }
            "exiting" => {
                // Process exit removes its POSIX timers; dropping the guard must not block exit.
                PendingDeadline::new(guard).finish(false);
            }
            "unsettled" => {
                PendingDeadline::new(guard).finish(false);
                std::thread::sleep(Duration::from_millis(400));
                panic!("unsettled writer lost its deadline");
            }
            _ => panic!("unknown fixture mode"),
        }
    }
}
