# Diskless runtime admission

Every process starts with an empty Raft store and a fresh, random
256-bit boot nonce. Its Raft identity is the pair of configured physical
node ID and boot nonce. A restarted process cannot reuse the previous
process's votes, health reports or permission to participate in Raft.
No admission, vote, log or clock state is stored on disk.

## Permission and replicated history

Admission selects an immutable genesis: the configuration fingerprint,
cluster epoch and exact consenting boot identities. Status discovery
provides candidates, not permission. A configured physical majority
must reserve the same genesis before a consumer can use it.

The runtime drives three separate operations:

- Cold formation requires consent from every proposed genesis member
  as well as a majority of distinct configured physical IDs.
- A replacement boot first joins as a learner. A committed preparation
  names the exact operation and old and new voter sets. Catch-up and
  a committed acknowledgement precede committed joint and final memberships.
  The joint entry is explicit on OpenRaft 0.10.0, including transitions that
  upstream could otherwise complete directly. Its precondition requires the
  exact observed membership log, so an intervening proposal is not overwritten.
  A new leader's transient `UncommittedLeaderLog` rejection writes no membership
  and is retried by the existing bounded join/recovery loop.
  A fresh challenge can continue the same live learner operation, but
  cannot revive an expired process or authorize an unrelated operation.
- Renewal requires the consumer's own freshly challenged progress to
  be committed and applied locally, followed by fresh majority grants.
  An issuer can wait for its local application within the existing RPC
  budget. It checks the exact evidence and live authority before granting.

Admission-only progress does not report service health or advance probe
ticks. Only an actual health probe changes those replicated inputs.
Historical identities in logs or snapshots are data, not current voting
permission. Installing a snapshot does not restore local admission.

Grant requests and replies bind the exact sender and consumer boots,
genesis, operation, challenge and authenticated connection. A reply is
usable only before the deadline measured from its request's start.
Repeated, delayed or cross-connection replies cannot start a new lease.
Two verified renewals may share one clock tick; accepting the same
deadline does not extend permission or revive an expired process.
Permission expiry is terminal for that process. The supervisor must
perform cleanup and restart with a new boot identity.

## Separate restart and VIP timers

The timing argument assumes a maximum ratio of 1.25 between participating
monotonic clock rates. `H` is the existing health-proof freshness
lifetime; increasing admission lifetime does not extend service health
freshness. Let `N` be the configured physical member count, `Emin` and
`Emax` the configured Raft election timeouts, and `heartbeat` its interval.
Admission uses these separate budgets:

```text
R = min(H / 6, 500ms)                  RPC and local-grant budget
P = H / 4                             renewal pause
E = 3 * Emax + 1.5 * heartbeat + 2 * Emin
A = R                                 local progress-apply budget
L = (N + 4) * R                       renewal-round body budget
U = max(H, ceil(5 * E / 4) + 4 * L + 2 * P)      consumer permission lifetime
```

`E` includes the greater-log election wait. `L` includes per-member work
and bounded local apply (`A`). Waiting for the round lock and executing
its body each have an `L` bound; a local grant has an `R` bound. Voter
renewal takes priority over membership maintenance.

The `ceil(5 * E / 4)` term accounts for the worst supported clock-rate ratio
during one ordinary election. The four `L` allowances cover the last
proof's age, a failed attempt, queued work and successful renewal;
the two `P` allowances cover renewal pauses. This is a timely-case
budget, not a guarantee under repeated split votes, unbounded apply
delays or scheduler stalls. Missing the bounds does not permit extending
an expired lease or weakening the unchanged health gate.

The issuer reserves its physical member for `G = ceil(5 * U / 4)`. A restarted
issuer waits `B = ceil(5 * G / 4)` before issuing or using permission,
covering reservations that disappeared with its volatile memory.

Kernel effects do not increase `G` or `B`. Fingerprint v4 gives every
address a finite lifetime tied to its accepted health-proof deadline and bounds
pending writers independently of the daemon event loop. Under the
[supported kernel model](vip-expiry-design.md), the effect tail is
`C = 250ms + 500ms + 1s + 1s + 2s = 4.75s`: writer budget, reap grace,
kernel completion, lifetime rounding and expiry scheduling. It does not grow with
VIP count. Normal cleanup still verifies absence and runs in bounded batches.

A process waits `ceil(5 * (U + C) / 4)` from its first verified admission before an applied
health proof can authorize local VIP activation. Renewal does not move that starting
point. This fence also applies when an assignment has no previous holder;
first-generation placement is not an exception. Stale-owner takeover waits
`ceil(5 * (H + C) / 4)` from its existing stale observation; confirmed release and already
activated generations retain their existing shortcuts. Kernel pause, unbounded
kernel delays and clock ratios above 1.25 are outside this timing claim.

For the shipped three-node examples, `H = 11s`, `R = A = 0.5s`,
`P = 2.75s`, `Emin = 0.4s`, `Emax = 0.8s` and `heartbeat = 0.25s`.
Thus `E = 3.575s`, `L = 3.5s` and `U = 23.969s`. For each of 1, 2 and 10
VIPs, `C = 4.75s`: issuer reservation is 29.962 seconds, restart quarantine
is 37.453 seconds and VIP activation waits another 35.899 seconds.
The two waits total 73.352 seconds. Five members use `U = 27.969s`,
quarantine 43.703 seconds and activation 40.899 seconds, totaling
84.602 seconds. Unchanged `H = 11s` gives a 19.688-second stale takeover wait.

For the application profile with the same Raft settings and three members but
`stale_secs = 6`, `H = 7s`: takeover waits 14.688 seconds and the two startup
waits total 67.727 seconds. These are timer floors; election, catch-up,
health checks and networking add to them.

Fingerprint v5 identifies this 5/4 clock policy (#58). Every multiplication rounds
up to a millisecond and rejects overflow (takeover fails closed with an unbounded
wait). No floating-point duration arithmetic or new user setting is used.
The 1.25 ratio is a supported-host prerequisite, not something a successful short
test campaign proves. A suspended clock/kernel remains outside the contract.
All release, health, assignment, stale-probe and finite-effect gates remain intact.

At startup, the `runtime admission timing` log reports quarantine,
activation delay and their sum (`startup_safety_wait_ms`). This sum is
the earliest permitted VIP activation after a cold start, not a
readiness signal. Monitoring must still observe successful formation,
health and VIP activation.

## Historical fingerprint-v3 recovery-latency decision

The following measurements qualify the earlier v3 policy, not the current v4 artifact.
Fingerprint version 3 uses four-slot cleanup batches while preserving the existing admission
lifetime, restart quarantine, health proofs and per-VIP command/retry bounds. A Raft election,
runtime admission and permission to bind a kernel VIP remain different events.

### Reproducible baseline and fingerprint-v3 policy

The matrix uses a 2-second health interval, 10-second stale window, 400-800 ms elections
and 250 ms heartbeat. The health-proof lifetime is 11 seconds for both roster sizes.

| Members | VIPs | Admission U | Quarantine | Activation after admission | Current safety floor | Serial-policy baseline |
| --- | --- | --- | --- | --- | --- | --- |
| 3 | 1 | 26.65 s | 106.6 s | 78.8 s | 185.4 s | 184.4 s |
| 3 | 2 | 26.65 s | 106.6 s | 78.8 s | 185.4 s | 208.4 s |
| 3 | 10 | 26.65 s | 106.6 s | 126.8 s | 233.4 s | 400.4 s |
| 5 | 1 | 30.65 s | 122.6 s | 86.8 s | 209.4 s | 208.4 s |
| 5 | 2 | 30.65 s | 122.6 s | 86.8 s | 209.4 s | 232.4 s |
| 5 | 10 | 30.65 s | 122.6 s | 134.8 s | 257.4 s | 424.4 s |

The recovery_matrix_uses_bounded_cleanup_batches test checks the current production constructor.
The serial column records the pre-batching policy for comparison. These are calculated safety
floors, not observed service recovery times. Quarantine starts at runtime boot; activation starts
at first verified admission, which can occur later. Election, catch-up and probe delays add to
the sum. The delayed_admission_adds_to_the_cold_start_safety_floor test checks those distinct
origins. A configured startup duration or admitted status is not proof of VIP availability.

Report these scenarios separately:

| Scenario | Measurement origins and outcomes |
| --- | --- |
| Cold formation or full reform | Boot to quarantine expiry, verified admission, voter promotion, first VIP, complete VIP set and successful client operation. |
| One restarted member | Boot to learner admission, catch-up, promotion and its first VIP; service continuity on surviving holders. |
| Graceful handoff | Stop request to verified address removal, committed release, replacement bind and client success. |
| Abrupt holder loss | Failure injection to failed/stale health evidence, reassignment, replacement bind and client success. |
| Partition or majority loss | Link failure to authority expiry and address removal; after healing, admission and service recovery. |
| Incompatible-version maintenance | Old-majority loss to replacement service recovery, recording OS boot and orchestrator waits separately. |

Pin the commit, executable checksum, YAML, supervisor, VIP count, roster, fault model and sampling
interval. Record first and complete VIP availability and observe uniqueness throughout the
measurement. Use virtual time for unit deadlines and a separate OS/client campaign for actual
addresses. The Docker qualification harness records voter-admission status separately from
HTTP availability; voter admission is not the first certificate timestamp for every join path.

### Bounded cleanup policy and safety argument

LocalVip::unbind_all_with_progress uses at most four futures per batch. It joins every result
rather than failing early, then queues notifications and collects errors in configuration order.
It spawns no detached cleanup task. Each VIP still performs its address/marker deletion and
verification serially, with at most three attempts. The per-VIP command budget remains 12 seconds.

Admission and stale takeover use the same checked cleanup budget:

    C = 0.25 s + 0.5 s + ceil(configured_VIPs / 4) * 12 s

Within the documented scheduling and command-completion assumptions, a batch finishes within
one per-VIP budget; joining batches gives the ceiling above. The separate 500-ms allowance
covers waiting for cancelled writers before deletion starts. No subsequent batch starts early.
Supervisor checkpoints still reserve the next bounded operation, and slow hooks remain outside
address cleanup. Reconciliation already has an independent worker per VIP, so expiry cleanup
does not introduce a serial walk through the full list.

Cancellation leaves pending addresses tracked. A writer whose reaping is unproven still
prevents release acknowledgement and requires another delete; successful deletion is not
permission to ignore that writer. Deletion failure remains visible and does not prevent
attempting other VIPs. A failed cleanup is outside the successful-cleanup assumption and
cannot be treated as physical fencing.

The admission proof uses the same maximum clock-rate ratio of two as before. Issuer reservations
remain 2U and restart quarantine remains 4U. Replacement activation waits 2(U+C) from first
verified admission, covering the old authority and cleanup allowance even when the replacement
clock runs twice as fast. The independent-clock regression checks these inequalities at
256 combinations of issuer, restarted issuer, consumer and replacement rates. The request-start
deadline and terminal-expiry rules are unchanged; a delayed receipt cannot restart a lease.

Unacknowledged stale takeover separately waits 2(H+C) from the stale observation. Bursty
application of probe ticks does not establish a minimum elapsed time since the old holder's
proof, so that wait covers both proof expiry and cleanup on a clock up to twice as slow.
Confirmed release and an already activated assignment generation keep their existing shortcuts.
With the three-member example, this delay is 47.5 seconds for one or two VIPs and 95.5 seconds
for ten VIPs. Failure detection, reassignment and client recovery add to it. The serial-policy
wait for ten VIPs was 131.25 seconds; its missing clock-rate allowance was not a safety proof.
For one VIP, the additional clock protection increases this wait from 23.25 to 47.5 seconds.
The faster_replacement_waits_for_slower_previous_holder_cleanup regression checks the actual
permission-to-take-over boundary before, at and after that worst clock-rate conversion.

Fingerprint version 3 fences the shorter policy before Raft participation. Versions 1 and 2
are rejected, including before identity enforcement is activated, so a serial-cleanup peer
cannot be assumed to meet the new bound. The wire handshake remains protocol version 4.
Use a coordinated full stop, verified cleanup and uniform binaries on every member, including
offline members. See the [upgrade and rollback procedure](operations.md#fingerprint-version-3-upgrade).

This reduces the three-member/ten-VIP calculated floor by about 42 percent, from 400.4 to
233.4 seconds, exceeding the candidate's 25 percent target. For one VIP, the cold-start floor
rises by one second to reserve the 500-ms writer-reap wait under the same clock-rate conversion.
It does not remove the admission portion: the same three-member policy still reserves about 161 seconds without VIP cleanup.
A later reduction of U or quarantine needs another safety argument within the timing workstream.

### Local artifact qualification (2026-11-05)

The pinned Linux x86_64 release artifacts ran on the same host with the three-member,
ten-VIP topology above, the same runner image and uncapped container resource settings.
Secrets, boot identities and network names were fresh for each run. Rust 1.94.0 built the
candidate with the unchanged release profile (thin LTO, one codegen unit). Compiler work
ran concurrently, so host scheduler load was not controlled. This is an artifact observation,
not a percentile latency estimate.

| Cold-start observation | Serial artifact | Batched artifact |
| --- | --- | --- |
| Voter-admitted status since each daemon boot | 106.692 to 107.795 s | 106.738 to 108.321 s |
| First successful HTTP VIP since first daemon boot | 402.342 s | 236.331 s |
| Complete VIP set, unique sampled owners and matching HTTP replies | 405.729 s | 240.164 s |

Complete client availability improved by 165.566 seconds
(40.8 percent). The separate calculated
safety floor changed from 400.4 to 233.4 seconds. Admission did not become service readiness.

The candidate also completed these fault/recovery paths:

| Origin and outcome | Observed duration |
| --- | --- |
| Health-failure injection to observed effective unhealthy log | 0.089 s |
| Health-failure injection to complete client service on survivors | 2.004 s |
| Health recovery to restored three-holder placement | 11.885 s |
| Graceful stop request to complete client service on survivors | 2.132 s |
| Physical-majority link loss to all managed addresses removed | 11.394 s |
| Link healing to complete client service | 3.473 s |
| Link healing to restored three-holder placement | 246.352 s |
| SIGKILL of a holder to complete client service on survivors | 108.052 s |
| Restarted member boot to restored three-holder placement | 245.796 s |

The link-healing case preserved two live runtimes and restarted the third. Its complete
client service and three-holder placement are different outcomes, not one long outage.
The SIGKILL path had no retiring-daemon release acknowledgement; cleanup-only and the normal
supervisor restart still ran. Health-log times are observer receipt times. All node statuses,
boots, kernel address samples and client replies remain in the raw campaign artifacts.

No duplicate address owner was observed; possible sequential-read overlaps were rechecked.
Maximum sampling gaps were 4.769 seconds before and
5.264 seconds after. Shorter overlaps can escape sampling;
the temporal argument and deterministic regressions carry the safety claim. Every scenario
and owned-resource cleanup completed successfully. These IPv4 HTTP observations supplement
the tests; NFS/Ceph service and live-stand qualification remain separate release gates.

Artifact identities:

- Baseline source: 37fb922ce335641b348a9199c5cecd9145d5c9f6.
  Executable SHA256: 8755fd675862404f681d11ba2971f5b7903124c8572b2bb749213d5b7439a180.
- Candidate source: 7a320288f35e46762357a2ac00a3da2055883ebf.
  Executable SHA256: b39198881becc18eb06e806616ac69e4c72f19c73310b277453916c2b814135f.

The finished Rust tree passed formatting, denied-warning all-target Clippy, 1067 unit tests,
29 integration tests, twenty repetitions of the affected cleanup, permission and admission
groups, and the release build. Production-only line coverage of all seven touched files is
96 to 100 percent, including 97.01 percent for the new shutdown module. Test code is excluded.
The full gate, coverage run and pinned candidate have matching source/artifact hashes.
See the [reproduction instructions](development.md#pinned-recovery-latency-qualification).

### Other options and constraints

Tighter renewal-phase accounting is a candidate after tracing discovery, progress submission,
local apply, grant collection, round-lock waits and membership interference. The current
(N + 4) * R phase allowance is conservative, but concurrency by itself is not a proof that a
smaller permission lifetime survives an ordinary election and supported clock-rate differences.

An authenticated release or revocation fast path must name exact boots, genesis and affected
generations. Confirmed cleanup by one retiring process does not revoke reservations already
issued by another member. A new process cannot assume a clean history after every member
has forgotten its volatile state. A proof based only on a successful systemd stop is insufficient.

Persistent vote, grant or Raft state is excluded: PXE/diskless restart must remain supported.
Simply shortening timers or removing quarantine without replacement evidence is also excluded.
The bounded-clock, scheduling and kernel-cleanup assumptions remain explicit; no timer change
provides physical fencing of an indefinitely paused or malfunctioning kernel.

### Existing generated YAML semantics

Remote progress expiry uses health.stale_secs. Local service-failure dampening uses the optional
failover_delay_secs, whose omitted default remains zero. The two settings are not interchangeable.
An external config generator may normalize a value before writing YAML. The daemon
uses the effective YAML value and cannot reconstruct the generator's original input.
This architecture decision changes neither defaults nor health semantics.

Qualification must separately cover intermittent and continuous local failures, successful
reset, timed-out probes, silent members and initially unhealthy nodes. Local dampening cannot
extend expired runtime permission or an expired health proof. Existing tests and earlier
release evidence are inputs; they do not qualify a future timing-policy implementation.

## Health proof and incumbent retention

New VIP acquisition requires a healthy locally applied progress proof,
live admission, leader visibility and the existing assignment and
activation fences. The local runtime retains the exact accepting
certificate deadline with that proof, not a later admission deadline.

After a completed bind, that exact VIP, interface, prefix and assignment
generation may survive temporary transport unavailability or missing
leader visibility. Retention lasts only until the earlier of the
original health request start plus H and the proof's accepted admission
deadline. It does not authorize a new bind, address reassertion or late
completion of an in-flight operation. A valid continuous health renewal
may refresh the witness; a renewal after expiry cannot revive it.

Local health loss, a bind fault, an observed proof rejection, changed
assignment or sealed admission revokes retention. An EOF or timeout is
only absence of new evidence, never a new lease. Admission-only progress,
release acknowledgements and local probe success cannot renew a health
witness. Elections longer than the remaining proof lifetime can still
interrupt VIP service. Retention does not bypass the takeover or cleanup fences.

## Operational assumptions

Run only one live process for each configured physical identity. Every
participant must use the same cluster-wide configuration and timing
policy. Do not shorten the policy while grants from the previous policy
may remain valid. A cluster-wide configuration or protocol change
requires a coordinated stop.

Clock-rate bounds, scheduling and completion of cleanup within its
budget are assumptions, not properties provided by a timer. Suspended
clocks, indefinitely stalled processes or kernels, or failed address
removal can leave OS-held VIPs behind. The protocol does not fence such
a machine physically. Environments requiring safety despite those
failures need independent fencing and verified address cleanup.

Automatic recovery requires an eventually reachable, timely physical
majority. No particular node is a bootstrap master. A minority cannot
grant itself authority, and unavailable quorum must never be replaced
with an optimistic local decision.

An established follower cannot install a snapshot across membership
changes it cannot verify from its local history. It fails closed. If
ordinary replication cannot catch up, its permission expires and the
supervisor restarts that node. The fresh boot obtains a verified learner
admission before accepting the current snapshot. This requires the
surviving quorum, not a coordinated restart of the whole cluster. Run
with a supervisor that restarts failed processes, as the packaged
systemd unit does; running the binary alone does not restart it.

## Upgrade

Protocol version 4 is incompatible with earlier releases. Stop all
instances and their automatic restart mechanisms, verify that every
VIP and ownership marker has been removed, replace all binaries and
then restart on the same version and configuration. Include offline
members before allowing them to rejoin. This interrupts VIP service;
it is not a rolling upgrade. See the [operations guide](operations.md).
