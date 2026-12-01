# Candidate qualification evidence

## Decision

The identified candidate has passing functional, packaging and standalone-runtime
checks. It is not an unconditional production-readiness result: historical
VIP-command timeouts remain unexplained, and one target environment baseline
failed. A later current-version campaign did not reproduce the command timeout;
its separate evidence and limits are recorded below. Passing runs do not
establish a causal fix.

Qualification applies to the exact tested executable and package. A different
version-stamped build needs its own artifact identity and applicable checks.
No release tag or publication is established by this report.

## Pinned candidate

| Identity | Value |
| --- | --- |
| Executable | `keepafloatd-linux-amd64`, static PIE, x86-64 Linux musl |
| Executable SHA-256 | `6cbd73c927a6633d99ccffc1befcf87dfea2934539e5c89124eee6f5e4fa047f` |
| ELF BuildID | `8d804b277b3da06b4978d31e614aebf273fac9a4` |

The source checks passed formatting, linting, 1120 local Rust tests and the
release build. All 37 jobs in the candidate CI pipeline passed.

The CI package used a placeholder version. It failed an integration check that
selected configuration from package metadata. A separate qualification package
corrected that metadata while preserving the executable, unit, payload and
scriptlets. Those results do not qualify the original placeholder package or a
future release package automatically. Release validation must check the binary,
package version, installed unit and effective configuration together.

## Standalone runtime evidence

The existing `tests/recovery_latency.py --full` campaign runs this executable
without an external management service. It creates three disposable Docker node
supervisors, ten real IPv4 VIPs and an HTTP client. It exercises cold start, health failure and
recovery, graceful handoff, majority loss and recovery, abrupt holder loss and
member return. The supervisors invoke cleanup-only and restart failed daemons.
This does not replace validation of the packaged unit under systemd.

The full campaign passed on 2026-11-05 in 771.44 seconds,
including successful removal of its owned containers and network. Health probes
ran every two seconds with a five-second timeout and ten-second stale interval. Raft election bounds were
400 to 800 ms with a 250-ms heartbeat interval.

| Observation | Seconds |
| --- | ---: |
| First HTTP VIP, from earliest daemon boot | 236.258 |
| All ten HTTP VIPs, from earliest daemon boot | 241.030 |
| Health failure injection to complete reassignment | 3.890 |
| Health restoration to member holding a VIP | 14.169 |
| Stop injection to complete handoff | 3.446 |
| Majority-loss injection to observed VIP absence | 12.009 |
| Majority restoration to distribution across all three members | 246.150 |
| SIGKILL injection to complete reassignment | 107.131 |
| New daemon boot to distribution across all three members | 245.688 |

There were 588 address/client samples, with a maximum observed gap of
2.535 seconds. No duplicate VIP was observed. Owner reads were sequential;
possible overlaps were rechecked. Sampling cannot exclude every shorter overlap
and does not establish percentile latency or a universal recovery bound.
All timestamps use host monotonic time shared by the containers. Recovery
origins differ as named in the table; member return is measured from its new
process boot, rather than from the earlier fault injection.

These results distinguish local health failure and graceful handoff from abrupt
process loss and majority recovery. A short health-failure measurement must not
be substituted for the longer recovery paths. This is one bounded IPv4/HTTP
lab campaign, without Ceph, an OS reboot or independent node clocks. Raw results
are retained privately because generated configurations contain cluster secrets.
The reproduction command and observation semantics are documented in the
[development guide](development.md#pinned-recovery-latency-qualification).

## Target integration evidence

The candidate was also exercised with three Linux nodes, direct Ceph RGW/S3
traffic and selected TCP HAProxy traffic. Combined retained runs covered all
35 functional scenarios, including health failures, cascading failures,
partitions, majority and full outage recovery, config identity, secret rotation,
notifications, removed-VIP cleanup and authenticated-transport deadlines.
This was combined evidence from corrected test-driver runs, not one uninterrupted
all-green matrix. The initial environment health check remained failed because
of a pre-existing storage-service warning; that exception was accepted for this
qualification only.

Separate checks covered the qualification package's systemd unit, SIGKILL and
SIGHUP restart, graceful VIP release and complete group restart. With the
management service stopped after configuration delivery, client writes and reads
through every VIP passed. This demonstrates runtime independence after delivery;
the standalone campaign separately covers startup without a management service.
It does not establish network boot without external provisioning.

Coordinated upgrade and rollback checks used a full-group stop, verified VIP
absence, uniform executable versions and subsequent client checks. The original
binaries, services, configuration and test resources were restored afterward.
Mixed-protocol rolling upgrades remain unsupported.

The matrix includes IPv4 RGW/S3 traffic and kernel-level IPv6 address, prefix,
unique-holder and cleanup checks. It does not establish IPv6 S3 traffic or IPv6
Raft peer transport. Failover of another service that manages its own addresses
is outside this qualification; independent owners must use separate VIPs.

## Unresolved command deadline incident

On 2026-11-06, a subsequent local three-node run of the pinned executable hit a
250-ms deadline while replacing an ownership marker on an already-held VIP
following a member return. The recorded wait was 251 ms; the child was killed
with SIGKILL and reaped 84 ms later. A survivor restarted. A later admission
expiry was also observed, without a demonstrated causal link to the command
failure.

A repeat on 2026-11-09 completed three sampled stop/return cycles, then recorded
two marker-replacement deadlines during test teardown. Its controller initially
reported PASS because it checked journals before teardown. The final journal
audit invalidated that result; a regression now prevents this false PASS.

A further untraced three-node reproduction removed temporary containers with
veth interfaces while the pinned daemon continued to reassert its VIPs. On the
24th cycle, all three members exceeded a command deadline. Independent procfs
observations matched the error PIDs: two marker commands were in state `D`,
waiting in `rtnl_lock` from `inet_rtm_newroute`; the address command was in state
`D` within `rtnetlink_rcv_msg`. This directly establishes kernel-side blocking
for that reproduction. It does not identify the lock holder or prove the cause
of earlier incidents. All three containers shared one WSL kernel, so this
experiment does not represent independent kernel failure domains.

The qualification harness now requests stop on all members and waits for fresh
supervisor acknowledgements after daemon exit and cleanup before removing test
containers. Failure or expiry of that acknowledgement still fails the run, as
does any command deadline in the final journals. This removes destructive
teardown from the period in which daemons are expected to serve VIPs; it does
not change production command deadlines or make kernel contention harmless.

The earlier address-replacement and untraced marker incidents remain separate
observations without established causes. Passing functional tests, the candidate
qualification and later runs with no matching journal errors do not resolve it.
The qualification owner accepted residual risk for the identified candidate;
that decision is not a general waiver for future releases.

Before claiming a fix, reproduce the failing operation or obtain direct causal
evidence, distinguish child execution from scheduler and reaping delays, and
cover any behavioral correction with a regression test. Keep diagnostic data
private when it includes generated configuration, credentials or host topology.
See the command-deadline diagnostics in [operations](operations.md).

## Current-version verification

A separate three-member Linux cluster campaign on 2026-11-09 tested source
`dc40879010e70d9b837a17891c8bf187bff5a5f2`, executable SHA-256
`f651995e718d17ea208f6a25eabcc6cae0aa18a70022e6d02da3a053282bb080`.
This is a different executable from the earlier pinned candidate above.

The campaign passed in 996.265 seconds. Each member was stopped and returned
in turn, with a 90-second survivor window and a 30-second post-return window.
Checks covered VIP takeover, repeated application of already-held addresses,
restored placement and S3 client access. Command and kernel observers covered
the campaign, and the final journal audit included teardown. No command
deadline, bind failure, admission expiry or unexpected restart was recorded.
The evidence and original-state restoration audits passed.

Issue 36 was closed by explicit owner decision as not reproducible on the
current version. Historical causes remain unestablished. The newer executable
and kernel changed together; this was not an experiment attributing the result
to a particular code change. The old kernel, uptime, exact concurrent workload
and failure-induced restart cascade were not recreated. A fresh comparable
failure requires renewed investigation with exact artifact identities and
command/kernel evidence. This disposition is not a causal fix or a release
qualification for a later package.

## Release boundary

A production artifact needs an exact identity and applicable package, lifecycle
and multi-node verification. Re-run client and unique-owner checks with the
intended OS, scheduling conditions, health probe and VIP count. Report original
failures, observation gaps and restoration results alongside successful repeats.
A sampled absence of duplicate VIPs is not proof against every shorter overlap.

The documented clock, scheduling and OS-cleanup assumptions still apply.
Indefinitely paused processes or a kernel that cannot release an address need
independent fencing for stronger physical ownership guarantees. See
[runtime admission](runtime-admission.md) and [operations](operations.md).
