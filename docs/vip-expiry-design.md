# VIP expiry design for issue 57

Current timing update (#58): fingerprint v5 retains the finite-address and writer
expiry mechanism below, but uses a maximum independent-clock-rate ratio of 1.25.
The v4 calculations and qualification results below are historical. For current
formulas and host requirements, see [runtime admission](runtime-admission.md#separate-restart-and-vip-timers).


Status: implemented and qualified on the pinned lab artifacts below; the stated
host/clock limits remain part of the safety contract.

## Contract

One accepted, exact-context health proof supplies an absolute local deadline D,
already capped by the admission deadline accepted with that proof. Local health,
assignment generation, applied-state and acquisition checks remain mandatory.
A transport interruption does not extend D. An already completed binding retains
its existing continuity contract, but an expired permission cannot start a write.

A finite address lifetime by itself is insufficient: a process can stop between
checking permission and executing a relative-lifetime command, then revive the
address after the replacement has activated. This mechanism combines finite
address lifetime with an independently enforced absolute writer deadline.

## Enforcement mechanism

At preparation time T, derive valid_lft = ceil(D - T) in seconds. Reject an
expired proof, zero and the kernel infinity sentinel. IPv4 preferred_lft must
match valid_lft; IPv6 keeps preferred_lft 0 so the VIP does not become a preferred
source address. Preserve existing prefix/interface/family semantics.

The command carries W = min(D, T + IP_COMMAND_TIMEOUT), fixed at preparation,
not recomputed when an executor eventually polls it. Before starting the child,
install a Linux CLOCK_BOOTTIME timer with SIGKILL at W + PROCESS_REAP_TIMEOUT.
This permits the normal cancellation/reap path to finish, while a stopped process
cannot reset the interval on resumption. Clock sampling precedes the conversion
from the accepted monotonic deadline; pauses make the conversion conservative.

The direct writer installs PR_SET_PDEATHSIG(SIGKILL) before exec and rechecks its
parent identity. The supported executable is the ordinary non-setuid system
binary without file capabilities. The existing service's ambient capabilities
supply privileges. Privileged exec and arbitrary helper forks require a different
writer boundary and must not be assumed safe under this mechanism.

The child-reaping task owns the timer. Caller cancellation does not cancel it.
Only proven reap disarms it; a lost writer or abandoned waiter leaves it armed.
The timer does not require systemd watchdog configuration or a helper daemon.
A dead/stopped process with no pending writer needs no timer: its already bound
addresses expire in the kernel, and a later operation must prepare a fresh lease.

## Selected bound and targets

Let K bound completion of the pending kernel write after the kernel has signalled
its writer. Let Q bound address-expiry processing and integer/tick effects beyond
the configured lifetime. Then the last address removal is no later than

    D + IP_COMMAND_TIMEOUT + PROCESS_REAP_TIMEOUT + K + 1 second + Q

in the supported local-clock/scheduling model. The one-second term is the ceiling
used by the address command. This bound does not grow with configured VIP count.
The supported host model requires K <= 1 second and Q <= 2 seconds, giving a
4.75-second effect tail. K includes kernel timer delivery and completion of any
already submitted write; Q includes timer rounding and expiry-work scheduling.
These are operational prerequisites, not Linux real-time guarantees. The Linux
IPv4 check_lifetime and IPv6 addrconf_verify paths use finite expiry, timer fuzz
and delayed work; they do not provide a universal scheduling bound.
Sources: [IPv4](https://github.com/torvalds/linux/blob/v6.6/net/ipv4/devinet.c),
[IPv6](https://github.com/torvalds/linux/blob/v6.6/net/ipv6/addrconf.c),
[timer constants](https://github.com/torvalds/linux/blob/v6.6/include/net/addrconf.h).

Keep the 2:1 clock bound and all admission U/G/B budgets. Replace only the effect
tail in takeover and activation waits. For H=11s this gives a 31.5-second stale
takeover wait. Cold safety floors become 169.4s with three members and 193.4s
with five, for each of 1/2/10 VIPs. These are timer floors; the pinned runtime
campaign targets <60s abrupt recovery and <210s restart readiness for three
members and ten VIPs. Keepalived's 3-4s reference remains substantially faster.

The existing maximum independent-clock-rate ratio still applies to replacement
waits. The implementation must not change admission lifetime, reservation or
restart quarantine merely because address expiry is independent of userspace.
Those protect forgotten grants and old runtime identities, not just addresses.

## Failure model and limits

The mechanism covers stopped or dead userspace owners while the kernel keeps
executing timers, signals and expiry work within the supported bounds. A finite
lifetime is not independent hardware fencing. A paused/malfunctioning kernel,
unbounded kernel scheduling or a host resumed before its expired kernel state
has been processed remains outside an unconditional exclusivity claim.

For health failures, distinguish time until the probe detects the failure from
time until the already detected failure causes withdrawal. Keep existing
failover_delay_secs and application-generated stale_secs semantics.

The default keepalived advertisement timeout (roughly three to four seconds) is
an operational comparison. It is not permission to drop the existing health or
physical-majority safeguards, and it is not automatically an attainable bound for
an unchanged slow health-check configuration.

## Regression evidence

- The unchanged daemon's address builder fails the finite-lifetime regression.
- An isolated Linux process stopped with SIGSTOP was killed by its absolute
  kernel deadline without receiving SIGCONT.
- An isolated stopped child writer was killed when its stopped owner expired.
- The Rust timer tests cover ordinary expiry, stopped owner, expired input,
  cancellation, unsettled writer, disarming and parent-death setup.
- Manual checks in a disposable user/network namespace confirmed finite IPv4 and
  IPv6 addresses disappear without daemon cleanup.
- A manual IPv4 check rejected valid_lft without a finite preferred_lft. The
  corresponding argument regression now passes with finite preferred_lft.

These focused regressions complement the exact-artifact campaign below.

## Pinned lab qualification

On 2026-11-10 the implementation passed the three-member, ten-IPv4-VIP campaign,
including independent stopped/dead-owner expiry, and separate dual-stack and
observed-leader-loss checks. These results qualify the named artifacts under the
failure model above. They are not unconditional production readiness or a
keepalived-equivalent recovery SLA.

| Artifact | Source commit | Binary SHA256 |
| --- | --- | --- |
| Baseline | 418c53c77e44c2fb03171635e8b86750f9ccec57 | 3d3fb6a7c354a1a9d84c53bab36022cab7ed3fff9cd18ea6b6914d50a0a678be |
| Candidate | bbd907a85ea3be249a30a3169284422a7034d02e | 31a87af22c6271e7ef98b1e223429b3fad1c1464aa0969259f176f3f7bbc6a06 |

Both release binaries were built with Rust 1.94.0 from the locked dependencies.
The OS image was keepafloatd-qualification-os:54-62249-versioned, identity
sha256:5c15c06020377f339b6eb1c4d594012b9497bae66babad740b9d4ed106a92dfc. The kernel was 6.18.58.1-microsoft-standard-WSL2.
The container userspace used iproute2 6.17.0, glibc 2.34 and Python 3.9.25.
A shared-target cache collision was detected by identical artifact hashes before
candidate qualification; the candidate package was rebuilt and its distinct hash
verified. Results below use that rebuilt artifact.

The same configuration used 2-second health intervals, a 5-second health timeout,
a 10-second stale window, 400-800ms election bounds and a 250ms heartbeat.
The cases ran sequentially, without concurrent builds or other campaigns.
Normal full-campaign failures use the existing supervisor cleanup/restart path.

| Observation | Baseline seconds | Candidate seconds |
| --- | ---: | ---: |
| First HTTP VIP from earliest boot | 235.366 | 171.838 |
| All ten VIPs with matching HTTP owner from earliest boot | 239.765 | 175.698 |
| Health failure injection to complete reassignment | 1.998 | 1.980 |
| Health restoration to member holding a VIP | 11.890 | 13.546 |
| Graceful stop injection to complete handoff | 2.008 | 3.546 |
| Majority loss to observed VIP absence | 11.585 | 12.248 |
| Majority restoration to distribution across three members | 246.479 | 184.633 |
| Abrupt holder loss to first affected client recovery | 107.577 | 43.978 |
| Abrupt holder loss to complete reassignment | 108.491 | 45.156 |
| New process boot to distribution across three members | 246.024 | 182.444 |

The frozen targets were below 60 seconds for complete abrupt recovery and below
210 seconds from restarted process boot to complete distribution. Both passed.
Health recovery includes the existing failback delay; graceful handoff and
majority-loss detection are separate observations from abrupt recovery.

### Independent expiry and resumption

Before each fault the supervisor acknowledged a hold of its cleanup/restart loop.
The HTTP service and kernel remained running. Replacement service was checked
while that hold remained active; SIGCONT and hold release happened only afterward.
The final column starts at hold release, not the original fault.

| Fault | First affected client seconds | All VIPs seconds | Return after hold release seconds |
| --- | ---: | ---: | ---: |
| SIGSTOP | 42.011 | 43.007 | 183.455 |
| SIGKILL | 43.588 | 44.546 | 183.113 |

The resumed stopped process did not produce an observed duplicate. Dead owners
also lost their addresses without supervisor cleanup. The earlier policy is not
qualified for either independent-expiry scenario: its addresses are permanent.

Separate single-member checks ran the same candidate in fresh user, PID and
network namespaces, with IPv4 and IPv6 addresses on loopback and no supervisor.
They used a 200ms health interval, 100ms timeout, 1-second stale window, 100-200ms
elections and 50ms heartbeat. Before each signal, both addresses had a finite
valid_lft and accepted TCP connections. Address inventory was sampled every
50ms; both new TCP connections failed after expiry.

| Fault | IPv4 removal seconds | IPv6 removal seconds |
| --- | ---: | ---: |
| STOP | 2.003 | 2.003 |
| KILL | 1.949 | 2.001 |

To repeat the dual-stack check, start the candidate inside
unshare --user --map-root-user --net --pid --fork --kill-child, bring loopback up,
and use the timings above with 192.0.2.57/32 and 2001:db8::57/128. Verify that
the test's network namespace differs from the caller's before any address change.
After both addresses serve TCP, send SIGSTOP or SIGKILL to the daemon alone,
keep the namespace and TCP listeners running, and observe ip -j addr show.
Bound readiness to 90s and expiry to 8s, then terminate the owned PID namespace.
Each scenario requires a fresh namespace and generated secret.

A separate three-member run read all three current-leader observations before
killing the agreed leader (physical member 3). The first
affected client recovered in 45.557s and
all ten VIPs in 46.434s. Surviving logs
confirmed a new leader. Cleanup completed before removing the test network.

### Observation limits and automated checks

The baseline collected 666 owner/client samples with a maximum gap of
1.784s; the full candidate campaign collected 854 with a
maximum gap of 3.464s. The separate leader check collected
175 with a maximum gap of 1.858s.
No duplicate was observed. Owner reads are sequential and possible overlaps are
rechecked. Sampling cannot exclude shorter overlaps, establish percentiles or
prove a universal kernel scheduling bound. All containers share the host clock;
independent-clock behavior is covered by deterministic model tests, not this lab.
The 3/5-member by 1/2/10-VIP timing matrix is unit-tested; runtime measurements
here cover three members and ten VIPs only.

The full suite passed 1124 unit and 29 integration tests. The unit group took
about 15s; the signal group took 97.11s because it includes real admission waits.
Twenty-five Rust and nine Python regressions were added; all 26 latency-harness
tests passed. Formatting, all-target Clippy with warnings denied, and the release
build passed. Every one of the 89 production source files cleared the 80% coverage
gate; the new kernel-deadline module measured 84.09% and address-lease module 95.35%.

Reproduce the full comparison using the commands in the
[development guide](development.md#pinned-recovery-latency-qualification):
run the baseline with --full, and the candidate with --full --expiry, using a
fresh result directory and the exact binary hashes above. The retained raw
artifacts include binaries, samples, lifecycle journals and generated secret-bearing
configurations; they are not published. Later startup-cleanup or packaging changes
need their own integration validation. This campaign did not retest a packaged
systemd installation, Ceph traffic, a whole-machine pause or independent clocks.
