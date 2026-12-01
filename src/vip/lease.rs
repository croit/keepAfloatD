//! Authority-bound finite address lifetimes and short writer deadlines (#57).

use super::effects::{IP_COMMAND_TIMEOUT, bind_command_arguments};
use std::io;
use std::net::IpAddr;
use std::num::NonZeroU32;
use std::time::Duration;
use tokio::time::Instant;

/// #57: supported kernel completion and expiry scheduling bounds, not Linux RT guarantees.
/// See docs/vip-expiry-design.md. The one-second ceiling is imposed by ip's lifetime units.
const KERNEL_WRITE_COMPLETION: Duration = Duration::from_secs(1);
const ADDRESS_EXPIRY_DELAY: Duration = Duration::from_secs(2);
const LIFETIME_ROUNDING: Duration = Duration::from_secs(1);
const EFFECT_EXPIRY: Duration = Duration::from_millis(
    IP_COMMAND_TIMEOUT.as_millis() as u64
        + crate::process::PROCESS_REAP_TIMEOUT.as_millis() as u64
        + KERNEL_WRITE_COMPLETION.as_millis() as u64
        + ADDRESS_EXPIRY_DELAY.as_millis() as u64
        + LIFETIME_ROUNDING.as_millis() as u64,
);

/// Keep count validation and the empty-group bound; nonempty groups expire in parallel.
pub(crate) fn expiry_budget(vip_count: usize) -> Option<Duration> {
    super::cleanup_budget(vip_count).map(|cleanup| cleanup.min(EFFECT_EXPIRY))
}

#[derive(Clone, Copy, Debug)]
pub(super) struct AddressLease {
    seconds: NonZeroU32,
    writer_deadline: Instant,
}

impl AddressLease {
    pub(super) fn prepare(proof_deadline: Instant) -> io::Result<Self> {
        let prepared = Instant::now();
        let remaining = proof_deadline
            .checked_duration_since(prepared)
            .filter(|remaining| !remaining.is_zero())
            .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "VIP authority expired"))?;
        let seconds = remaining
            .as_secs()
            .checked_add(u64::from(remaining.subsec_nanos() != 0))
            .and_then(|seconds| u32::try_from(seconds).ok())
            .filter(|seconds| *seconds < u32::MAX)
            .and_then(NonZeroU32::new)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "VIP lifetime is not finite")
            })?;
        let writer_deadline = prepared
            .checked_add(IP_COMMAND_TIMEOUT)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "VIP writer deadline overflow")
            })?
            .min(proof_deadline);
        Ok(Self {
            seconds,
            writer_deadline,
        })
    }

    pub(super) fn seconds(self) -> u32 {
        self.seconds.get()
    }

    pub(super) fn writer_deadline(self) -> Instant {
        self.writer_deadline
    }

    pub(super) fn arguments(self, address: IpAddr, prefix: u8, interface: &str) -> Vec<String> {
        let mut arguments = bind_command_arguments(address, prefix, interface);
        arguments.extend(["valid_lft".to_owned(), self.seconds().to_string()]);
        if address.is_ipv4() {
            arguments.extend(["preferred_lft".to_owned(), self.seconds().to_string()]);
        }
        arguments
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::Instant;

    #[tokio::test(start_paused = true)]
    async fn finite_lifetime_rounds_up_to_preserve_the_accepted_proof() {
        let now = Instant::now();
        for (remaining, seconds) in [
            (Duration::from_nanos(1), 1),
            (Duration::from_millis(999), 1),
            (Duration::from_secs(1), 1),
            (Duration::from_millis(1_050), 2),
        ] {
            let lease = AddressLease::prepare(now + remaining).unwrap();
            assert_eq!(lease.seconds(), seconds);
            assert_eq!(
                lease.writer_deadline(),
                (now + remaining).min(now + super::super::effects::IP_COMMAND_TIMEOUT)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn expiry_and_the_kernel_infinity_sentinel_are_rejected() {
        let now = Instant::now();
        assert!(AddressLease::prepare(now).is_err());
        assert!(AddressLease::prepare(now - Duration::from_secs(1)).is_err());
        assert!(AddressLease::prepare(now + Duration::from_secs(u64::from(u32::MAX))).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn suspending_a_prepared_command_does_not_restart_its_writer_budget() {
        let now = Instant::now();
        let proof_end = now + Duration::from_secs(11);
        let lease = AddressLease::prepare(proof_end).unwrap();
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(lease.writer_deadline() < Instant::now());
        assert_eq!(
            lease.writer_deadline(),
            now + super::super::effects::IP_COMMAND_TIMEOUT
        );
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_last_write_and_rounding_fit_the_effect_tail_for_independent_clocks() {
        let prepared = Instant::now();
        for remaining in [
            Duration::from_nanos(1),
            Duration::from_millis(249),
            Duration::from_millis(250),
            Duration::from_secs(10) + Duration::from_nanos(1),
            Duration::from_secs(11),
        ] {
            let proof_end = prepared + remaining;
            let lease = AddressLease::prepare(proof_end).unwrap();
            let last_write = lease.writer_deadline()
                + crate::process::PROCESS_REAP_TIMEOUT
                + KERNEL_WRITE_COMPLETION;
            let removed =
                last_write + Duration::from_secs(u64::from(lease.seconds())) + ADDRESS_EXPIRY_DELAY;
            assert!(removed <= proof_end + EFFECT_EXPIRY);
            for owner_rate in [80_u128, 90, 95, 100] {
                for replacement_rate in [80_u128, 90, 95, 100] {
                    let wait =
                        crate::runtime_permission::clock_bound(remaining + EFFECT_EXPIRY).unwrap();
                    assert!(
                        (removed - prepared).as_nanos() * replacement_rate
                            <= wait.as_nanos() * owner_rate
                    );
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn bind_commands_expire_both_address_families_without_changing_source_policy() {
        let lease = AddressLease::prepare(Instant::now() + Duration::from_millis(10_250)).unwrap();
        for (address, prefix, family) in [("192.0.2.57", 24, "-4"), ("2001:db8::57", 64, "-6")] {
            let args = lease.arguments(address.parse().unwrap(), prefix, "test0");
            assert_eq!(
                &args[..6],
                [
                    family,
                    "addr",
                    "replace",
                    &format!("{address}/{prefix}"),
                    "dev",
                    "test0"
                ]
            );
            assert!(args.windows(2).any(|pair| pair == ["valid_lft", "11"]));
            assert_eq!(
                args.windows(2).any(|pair| pair == ["preferred_lft", "0"]),
                family == "-6"
            );
            if family == "-4" {
                assert!(
                    args.windows(2).any(|pair| pair == ["preferred_lft", "11"]),
                    "IPv4 rejects an infinite preferred lifetime with a finite valid lifetime"
                );
            }
        }
    }
}
