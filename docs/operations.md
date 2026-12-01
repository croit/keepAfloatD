# Operations guide

Running, observing, changing and troubleshooting a keepAfloatD cluster in production.
For the config field reference see [`config.example.yaml`](../config.example.yaml); for the
design see [ARCHITECTURE.md](../ARCHITECTURE.md).

## Running and lifecycle

The packaged `systemd` unit is instanced, one instance per config file.
Before enabling it, configure this node's id/listen addresses, the shared
peer roster, VIPs and health command. Generate the secret once and securely
provision that same value on every member, not a new value per node:

```bash
sudo install -o root -g root -m 0600 \
  /etc/keepafloatd/config.yaml /etc/keepafloatd/config-node1.yaml
CLUSTER_SECRET="$(openssl rand -hex 32)"
sudo sed -i \
  "s/replace-me-with-a-random-32-byte-string/${CLUSTER_SECRET}/" \
  /etc/keepafloatd/config-node1.yaml
unset CLUSTER_SECRET
sudoedit /etc/keepafloatd/config-node1.yaml
sudo systemctl enable --now keepafloatd@node1   # reads /etc/keepafloatd/config-node1.yaml
sudo systemctl status keepafloatd@node1
sudo systemctl restart keepafloatd@node1
sudo systemctl stop keepafloatd@node1
```

The unit uses `Type=simple`: an `active` service means the process has
started, not that formation or VIP activation has completed. Each new
process observes restart quarantine and a separate activation delay
after admission. The `runtime admission timing` log reports their sum
as `startup_safety_wait_ms`, a lower bound rather than a readiness signal.
Wait for formation, healthy service probes and unique VIP ownership.
See [runtime admission timing](runtime-admission.md#separate-restart-and-vip-timers) for
the calculation and its clock, cleanup and scheduling assumptions.

`stop`, `Ctrl+C` and `SIGTERM` use the same graceful path. The node stops
health publishing and reconciliation, then unbinds every VIP it holds.
After successful cleanup it reports unhealthy and acknowledges the
resulting ownership releases. With a working quorum, healthy survivors
can take over without waiting for the stale-holder window or the probe
failure delay. Reconciliation and leader election can still cause a brief
interruption; this is not a zero-downtime guarantee.

Health publication uses bounded admission-management requests. A
leadership change does not itself cancel an in-flight request. Failed
or cancelled publication never renews the local health proof.

Followers use Pre-Vote before starting an election. An isolated follower
cannot advance its term without contacting a willing majority, reducing
disruption when it returns. Each attempt authenticates and sends an
explicitly tagged, read-only request. Protocol version 4 requires
Pre-Vote support; it never grants a vote just because a peer reports
missing support. Old protocol versions and failed exchanges never count
as grants. Genuine leader loss still causes election and VIP withdrawal
under the existing freshness gates.
Pre-Vote does not repair history or votes forgotten by a diskless restart.

The notification phase shares one `submit_timeout_ms` budget. If the
leader cannot be reached, quorum is unavailable, or the leader cannot
provide an applied-log proof, shutdown logs a warning and continues.
Survivors then use the ordinary stale-holder fallback. A cleanup failure
does not acknowledge release and makes shutdown fail. On the next start,
the daemon first reclaims any marked crash orphans, then rejoins Raft.

If the configured interface disappears, cleanup can still prove that its
VIP is absent by querying the exact address across all interfaces. A failed
query or an address still present on another interface (including after a
rename) blocks cleanup and retains ownership evidence. A missing device
does not make the node able to serve the VIP; restore the device before
expecting it to bind again.

Any failed bind or ownership-marker write puts the node into a local
FAULT state immediately, even if the service health command succeeds.
Its health reports remain unhealthy and healthy peers can take over once
cleanup is proven. Successful service probes do not reset this fault.
Fix the cause shown in the bind error (such as a missing interface or
`CAP_NET_ADMIN`), then restart the affected daemon. Merely restoring the
interface does not make that process eligible again. A failed cleanup
still blocks release acknowledgement; do not bypass its ownership fence.

`SIGHUP` and `SIGQUIT` request a graceful restart: the daemon releases its VIPs and exits
with status 1. The packaged `Restart=on-failure` policy starts a new process,
which reads the configuration again. This is not an in-place reload.
`SIGQUIT` follows this cleanup path without producing a core dump.
Without a supervisor, the daemon stays stopped until started manually.
Use `systemctl stop` for a deliberate stop without automatic restart.

The daemon needs `CAP_NET_ADMIN` (for `ip addr add|del`) and `CAP_NET_RAW`
for neighbor announcements. Both are granted by the packaged unit;
running as root also works. Packaged installs include `arping` for IPv4
and `ndptool` (libndp 1.8+) for IPv6. For a standalone binary, install
`libndp-tools` on Debian or `libndp` on EL9 to provide `ndptool`.
IPv6 VIPs skip DAD through per-address `nodad`, relying on the ownership
fence, and remain deprecated for outbound source-address selection.
Announcement failures are logged without changing VIP ownership.

### Protective failure and repair policies

A panic or unexpected exit in a supervised critical task stops the
daemon and attempts VIP cleanup. Continuing with an incomplete health,
consensus or reconciliation loop could leave stale ownership in use.
The process exits unsuccessfully; the packaged supervisor can restart
it after post-stop cleanup. Failed cleanup is never proof of release.
Ordinary failed health probes and failed notification commands are not
task panics and keep their existing handling.

While all health, ownership and consensus-freshness gates permit a bind,
reconciliation periodically reasserts the VIP in the kernel. This
intentionally repairs external address deletion. Manually removing an
address does not withdraw the node's assignment or disable the daemon.
Stop the instance through its supervisor for maintenance instead.
Repair does not bypass a failed gate or reset a latched bind fault. A VIP
command that misses its deadline stops the daemon for a supervised restart
instead of latching; see README `Failover behavior`. Run every production
member under a supervisor that restarts it on failure, as the packaged
unit does.

The packaged unit allows three starts within two hours
(`StartLimitIntervalSec=2h`, `StartLimitBurst=3`). The window has to
exceed three startup safety waits, or a timeout loop restarts forever:
the daemon logs its wait at start (`startup_safety_wait_ms`), and it
grows with the health window and the VIP count. Raise the window with a
drop-in if three of your waits come near two hours. The limit counts
every start: the first one, supervised restarts after a timeout or
`SIGHUP`, and restarts by an operator or a package upgrade. Before a
deliberate restart, clear the counter so maintenance cannot use up the
budget meant for timeout restarts:

```bash
systemctl reset-failed keepafloatd@<instance>
systemctl restart keepafloatd@<instance>
```

A unit that hit the limit is failed (`start-limit-hit`) and its node is out
of placement. Repair the slow host first, then bring it back with
`systemctl reset-failed keepafloatd@<instance>` followed by
`systemctl start keepafloatd@<instance>`; `reset-failed` alone does not
start it. Alert on repeated keepafloatd restarts and on `start-limit-hit`.

### Transition notification hooks

The optional `notify` script receives these arguments:
`<script> INSTANCE <vip> MASTER|BACKUP|FAULT`. Accepted hooks run one at
a time, in submission order across all VIPs in this daemon instance.
Each invocation retains its ten-second budget. A nonzero exit, spawn
failure or timeout is logged and does not stop later hooks. Dry-run logs
the intended invocation without starting a worker or a subprocess.

Hooks never delay address cleanup or reconciliation. One worker runs at
most one hook, with room for 64 waiting invocations. If the queue is full,
the newest invocation is dropped with a warning identifying the VIP,
state and rejection reason. Accepted hooks keep their original order;
there are no retries or persistent delivery guarantees. Keep hooks short
and monitor `notify dropped` warnings. A hook is advisory, not an
ownership fence or proof that a VIP is still present.

After cleanup and ownership handoff, daemon shutdown closes the queue
and allows one second for accepted hooks to drain. It then cancels the
active hook, kills its process group and discards any remaining queued
hooks, logging the cancellation. Joining the worker has a separate
one-second bound. Shutdown draining does not extend the per-hook budget.
An unexpected worker panic is reported to daemon supervision. Hook
failures and overload do not change health or fencing decisions.

### Cleanup-only and post-stop recovery

**Stop the instance and prevent automatic restart before running
`--cleanup-only` manually. Never run it alongside a live daemon.**
The command removes addresses without coordinating with Raft and does
not check whether another process for this instance is still running.

After confirming the instance has stopped, use its existing config:

```bash
sudo /usr/bin/keepafloatd --config /etc/keepafloatd/config-node1.yaml --cleanup-only
```

The command loads and validates the full config before cleanup. It uses
the normal startup cleanup to remove configured VIPs and this instance's
marked crash orphans, including marked VIPs no longer listed in YAML.
Unrelated unmarked addresses and another instance's ownership markers
are not cleanup targets. Keep `address_protocol` unchanged so the
command can find the stopped instance's markers. IPv4 removal still
requires the secondary-address promotion precautions below.

No Raft runtime, listeners, health checks or notify hooks start.
`dry_run: true` remains a simulation: it logs the configured cleanup
intent without issuing address or marker commands. Configuration,
discovery and cleanup errors return a nonzero status; failed cleanup
is not proof that the VIPs have been released.

The packaged unit runs the same command through `ExecStopPost` after
the daemon exits, including failed startup and forced termination.
The hook reads the instance's config again, so keep that file and its
secret source valid and accessible until stopping has finished.
Its failure is not ignored: systemd records a failed service result.
`Restart=on-failure` can retry after a daemon or post-stop failure,
subject to systemd's start-rate limits. An explicit `systemctl stop`
does not trigger an automatic restart. The next start still performs
startup cleanup; the hook is not a permanent restart inhibitor.

### Whole-stop budget

The packaged unit retains `TimeoutStopSec=15` as its initial hang guard.
`NotifyAccess=exec` lets the daemon and the cleanup-only `ExecStopPost`
command extend that deadline with `EXTEND_TIMEOUT_USEC` notifications.
Each checkpoint grants the next finite work item's allowance plus the
existing fifteen-second guard. Total stop time can therefore exceed
fifteen seconds when cleanup is progressing through many VIPs or orphans.
No background timer renews the lease: a stalled work item cannot renew
its own deadline. Systemd may retain an earlier, later deadline rather
than shorten it when a subsequent item needs less time.

The allowances include process cleanup, not just command execution:

| Work item | Conservative allowance before the guard |
|---|---|
| One IPv4 promotion sysctl read | 250 ms |
| Concurrent address and marker discovery | 1.25 seconds |
| One post-stop address or marker deletion, including verification | 2 seconds |
| One graceful VIP release, including all three attempts | 12 seconds |
| Ownership handoff for all VIPs together | `submit_timeout_ms` |
| One supervised Raft control or network task join | 1 second |

An `ip` command has a 250 ms execution limit. A timed-out child may need
another 500 ms to reap; captured output may need another 500 ms to drain.
An address or marker deletion can require a separate presence query.
The graceful allowance covers both deletions and both queries on every
attempt. These are conservative sums, not expected latencies: some error
paths stop before consuming every component. Failed cleanup still fails
the stop and never authorizes a release acknowledgement.

For `V` configured VIPs, the graceful command allowance is at most
`12 * V` seconds, followed by the single handoff budget and up to two
seconds for notification drain/cancellation. Control and network task
joins get checkpoints individually, so their allowance follows the
actual task count. Cancellation and final Raft shutdown also have
finite supervisor guards; no claim of an intrinsic timeout is made for
their underlying joins.

Post-stop cleanup discovers its work again. With `A` merged configured
and discovered address targets and `M` discovered markers, its command
allowance is `1.25 + 2 * (A + M)` seconds. Promotion checks add at most
`0.25 * (I + 1)` seconds for `I` configured IPv4 interfaces. These loops
renew per item, including markers with no remaining address. Startup
cleanup uses the same checkpoints so a stop requested during startup
can finish that finite inventory before normal teardown.

If `NOTIFY_SOCKET` is absent, the standalone binary sends no supervisor
notifications. If a notification fails, cleanup continues and logs a
warning; the previous supervisor deadline remains in force. A custom
supervisor or unit must support and admit these notifications to obtain
the work-scaled guard. Never treat a timed-out stop as verified cleanup:
inspect the journal and confirm that all owned VIPs and markers are absent.

Validate supervisor behavior on an authorized disposable systemd guest,
not a production host. Exercise graceful cleanup lasting longer than
fifteen seconds and SIGKILL followed by equally long `ExecStopPost`
cleanup, including IPv4, IPv6 and marked orphans removed from YAML.
Check the actual kernel state before restart. Separately suspend the
daemon and the cleanup helper after a checkpoint and verify finite
timeout/failure, with no renewal from a background worker. Socket-capture
unit tests alone do not prove systemd accepted or enforced the leases.

The checked-in guest harness runs those cases with a private network
namespace and a temporary unit derived from the packaged template:

```bash
mkdir -p /tmp/keepafloatd-stop-evidence
sudo env KEEPAFLOATD_DISPOSABLE_SYSTEMD_TEST=1 \
  bash tests/systemd/stop-budget.sh /absolute/path/to/keepafloatd \
  deploy/systemd/keepafloatd@.service /tmp/keepafloatd-stop-evidence
```

It keeps journals, unit results and kernel inventories. After a deliberately
stalled post-stop helper, it records residual VIPs, confirms both processes
have exited, runs manual cleanup, and checks absence before teardown.
Unexpected cleanup failures retain the namespace for diagnosis.
The harness also seeds marked orphans before startup and requests stop
while their cleanup is active, verifying progress beyond fifteen seconds
and kernel absence before teardown.

### Unacknowledged takeover allowance

Without a committed release acknowledgement, a replacement waits for the
previous holder's probes to become stale and for the activation round. It then
uses a local timer of `ceil(1.25 * (H + 4.75s))` (millisecond precision), where H is the health-proof lifetime.
The factor 1.25 covers the supported ratio between independent monotonic clocks.
The 4.75-second tail covers the finite address lifetime and its bounded writer,
including kernel expiry processing; see the [derivation](vip-expiry-design.md).
For H=11s, this timer is 19.688s for 1, 2 or 10 configured VIPs.

A matching release acknowledgement bypasses this additional timer.
An already activated generation and a first assignment in a fresh cluster
retain their existing shortcuts; every new runtime still passes its admission
activation fence. A new observed probe from the previous holder resets an
unacknowledged takeover's timer.

The finite lifetime also expires addresses for stopped/dead owner processes,
provided the kernel continues to meet the documented bounds. It does not fence
a suspended kernel. Persistent cleanup errors never authorize a release
acknowledgement. This local timer is not an end-to-end failover deadline:
probe progress, elections, admission and scheduling also affect recovery.

### IPv4 secondary-address promotion

Before startup cleanup, the daemon checks `promote_secondaries` once
for each configured IPv4 VIP interface. If both the interface setting
and `net.ipv4.conf.all.promote_secondaries` are disabled, it warns that
removing a primary address can also remove other addresses in the same
subnet. Enabling either setting prevents that cascading removal.

Review and enable the interface-specific setting on the relevant hosts
before relying on independent IPv4 VIP removal. With `sysctl`, use the
slash form `net/ipv4/conf/<interface>/promote_secondaries` for interface
names containing dots, such as VLAN devices. Configure persistence with
the host's sysctl management. See the
[Linux IP sysctl documentation](https://kernel.org/doc/html/latest/networking/ip-sysctl.html).

The check is diagnostic only: it never changes sysctls, fails startup
or changes VIP ownership. An unreadable or invalid value produces a
separate warning unless the other setting already proves promotion is
enabled. Each read has a 250 ms budget. Dry-run and IPv6-only configs
skip the check. Later sysctl changes are not monitored.

## Observing state

- **Logs:** `RUST_LOG=info` for normal operation, `RUST_LOG=keepafloatd=debug` to trace every bind,
  unbind, election and health transition. With `systemd`: `journalctl -u keepafloatd@node1 -f`.
- **Who holds a VIP:** the VIP is a real secondary address, so ask the kernel:
  `ip addr show | grep <vip>` on each node - exactly one node should have it.
- A node logs `bound <vip>` when it takes a VIP and `unbound <vip>` when it releases one.
- **Voter admission:** under systemd, `systemctl show -p StatusText keepafloatd@node1` reads
  `awaiting admission` from start, through the restart quarantine, runtime admission and learner
  rejoin, until the member votes in its cluster again, and `admitted` from then on. It says the
  member counts towards quorum, not that it may hold VIPs: VIP activation can still be pending
  after `admitted`, until the startup safety wait ends. The unit stays `Type=simple`, so `active`
  alone says only that the process runs. A standalone binary without `NOTIFY_SOCKET` reports
  nothing.

Repeated inbound Raft and submit warnings are limited to one message per
warning site per listener every 30 seconds, including `accept` errors.
The first occurrence is immediate. The next occurrence after the interval
includes `suppressed`, the number of intervening warnings omitted at that
site. The current connection's details are a sample, not a complete audit
of rejected clients. Different remote addresses, ports or error text at
the same site share the limit, so reconnecting cannot reset it.
Different warning sites and listeners have independent limits. No summary
timer runs when traffic stops; counters are volatile and reset on restart.
Rejection, retry and shutdown behavior is unchanged. Lifecycle, health and
VIP transition messages are not subject to this network-warning limit.

## Changing the VIP list or config

The effective cluster-wide settings must agree on every node: `peers`,
VIP addresses/prefixes, `health.interval_ms`, the missed-probe threshold
derived from `health.stale_secs`, `failover_delay_secs`, `failback`,
`cluster_secret`, `max_frame_bytes`, and Raft timing.
`failback_delay_secs` must also agree when `failback: true`; nopreempt
ignores it.

Changing the VIP list, a VIP's prefix or another effective cluster-wide
setting requires a coordinated stop and restart.
Plan a maintenance window with an interruption of VIP service. Do not
apply these changes through rolling restarts, `SIGHUP` or `SIGQUIT`.

Each process reads its config only at startup. Editing every YAML file
does not update running processes. VIPs are part of the configuration
fingerprint, so a restarted node with a changed VIP list cannot join
peers still running the old config. In a three-node cluster, the first
restarted node can confirm the two old-config peers as a mismatched
majority and exit with status 4.

1. Save each node's current config securely, including the old VIP list
   and interfaces. Include offline nodes in the plan so none can return
   with the old config.
2. Stop every daemon using its current config with
   `systemctl stop keepafloatd@nodeX` on its node, or stop its
   supervisor so it cannot restart automatically. Do not start an
   updated daemon while an old-config daemon can still run.
3. Verify that all old daemons have stopped and all old VIPs are absent
   from every node, including VIPs being removed or moved to another
   interface. Check IPv4 and IPv6 with `ip -4 addr show` and
   `ip -6 addr show`. If a node or VIP cannot be checked, stop here
   until it can be verified or the node is confirmed powered off.
   Keep offline nodes stopped until their configs are updated.
4. Apply the new cluster-wide settings on every node, preserving the
   node-local values and restricted config-file permissions. Verify that
   the effective settings agree before starting any daemon. Do not rely
   on startup cleanup to remove VIPs omitted from the new config.
5. Start the daemons with the new config. Once a majority is running,
   confirm that the cluster forms and health checks pass. Before ending
   maintenance, check that every new VIP has exactly one holder, removed
   VIPs remain absent, and clients can reach the intended services.

To roll back, repeat the coordinated stop. Verify that VIPs from both
the old and new lists are absent before restoring each node's saved
config and starting the daemons. Do not roll back one node at a time.

`node_id`, local listen addresses, VIP interface/VLAN mapping, health
command/timeout, submit timeout, `address_protocol`, secret-file path,
dry-run mode and notify hook may differ per host. Node IDs and listen
addresses must still match the shared peer roster, and secret files
must resolve to the same value. Devices must reach the intended client
network; fingerprints cannot verify that connectivity.

Before changing a node's VIP interface, stop it with its old config
and verify its VIPs are absent from the old devices. Then update the
local mapping and restart. Keep each instance's address protocol stable
across restarts and follow the README's marker-rotation procedure before
changing it. Local-only changes may use rolling maintenance below when
the shared policy remains unchanged and the remaining majority is ready.

## Applying local configuration updates

A running daemon polls its original YAML path once per second. It validates
complete snapshots and requires two consecutive snapshots with identical file
content and effective settings before accepting a local update. Formatting,
equivalent VLAN spelling, ignored nopreempt delays and repeated identical
writes do not replace the runtime. Relative secret files are resolved again
on every observation, even when the YAML itself has not changed.

Accepted changes include local interfaces/VLAN devices, health commands and
timeouts, notify hooks, submit timeouts and valid local listen bindings. The process stops reconciliation and health publication,
releases the old runtime's tracked VIPs using its original config, completes
the bounded handoff and shuts down its listeners and Raft tasks. Only
successful teardown permits a new runtime with the validated snapshot.
Cleanup failure exits unsuccessfully rather than starting a replacement.

The process PID stays the same. Before cleanup it withdraws admitted status,
reports awaiting admission and prevents late readiness from the old runtime.
If withdrawal cannot be reported, cleanup still runs but replacement is refused.
Internal replacement does not send
systemd's process-level STOPPING notification. The new runtime uses a fresh
boot identity and the existing restart-quarantine, admission and VIP
activation fences; configuration acceptance does not mean VIP service is
already restored. StatusText retains its existing awaiting admission/admitted
contract. Monitor the configuration state in the journal and admission/VIP
recovery separately.

This works with an existing unit without ExecReload. The daemon notices
config-file changes independently; no management command, new YAML field or
persistent Raft state is required. SIGHUP/SIGQUIT still exit with status 1
for an OS-supervised process restart.

Shared VIP addresses/prefixes, peer roster/endpoints and placement/timing
policy changes are rejected while the old runtime continues. Secret
rotation, node-ID changes, address-protocol changes and dry-run mode changes require the
documented coordinated stop or verified manual maintenance. Updating all
files together does not authorize an automatic shared-policy transition.
Use the coordinated-stop procedure for those changes.

Invalid, partial, unreadable, non-regular or oversized input does not replace
the active config. Corrected input is retried automatically. Live snapshots
are limited to 4 MiB; reads have a two-second observation budget and reuse
one outstanding read task on a slow filesystem. After ordered daemon teardown,
process shutdown waits at most two seconds for remaining read-only filesystem
work. A blocked read cannot postpone process exit indefinitely; this budget
does not shorten VIP cleanup or Raft shutdown. Logs report applied,
pending and rejected states with reasons, without logging YAML or secret
contents. Permission warnings are issued during initial loading; keep all
replacement config and secret files private.

Prefer atomic complete-file replacement. Two stable reads reject ordinary
partial writes, but cannot infer a writer's intent: a valid intermediate
document left stable for an interval can be accepted as a revision.
Likewise, changing many members at once can remove the majority while
their new runtimes wait for admission. Use rolling local updates and wait
for admission and healthy VIP placement before updating the next member.

## OpenRaft 0.10.0 upgrade

The stable OpenRaft update uses wire protocol v4. The accompanying clock-margin
change uses configuration fingerprint v5. It introduces no required YAML fields, CLI options, service-unit
changes or persistent state. Application integration can select the new daemon
version using the same configuration and service contract.

This is not a qualification of mixed alpha/stable clusters. Install one daemon
version throughout each group using the full-stop, verified-cleanup procedure
below; apply the same procedure for rollback. The append response format remains
compatible, but the library's leadership-transfer payload changed. Old boolean
transfer flags are decoded as ordinary elections and never confer transfer
authority. Offline members must be updated before they rejoin.

The dependency update itself does not change timing. The accompanying 5/4
clock-margin policy shortens admission and VIP waits under a narrower host-clock
assumption. Earlier performance measurements do not qualify these new timings.

## Fingerprint version 5 clock margin

Fingerprint v5 narrows the supported maximum ratio between participating monotonic
clock rates from 2:1 to 1.25:1 (#58). It preserves predecessor release/freshness,
activation-round, finite-expiry, health and majority gates. It shortens their
clock margins, not the YAML health settings or the local kernel expiry tail.
Hosts exceeding that ratio, paused clocks and unbounded kernel delays are outside
the safety claim. A short benchmark does not establish this host prerequisite.

With three members, health interval/timeout/stale = 2000ms/5000ms/6s and Raft
400ms/800ms/250ms, the additional stale takeover wait is 14.688s (previously
23.5s), and quarantine plus initial activation totals 67.727s (previously
157.4s). Detection and network/scheduling delays are additional; these are not
end-to-end failover measurements.

Upgrade and rollback require a full group stop, verified absence of every managed
VIP/marker, and one uniform binary version on every member, including offline
members. Prevent automatic restarts during the transition. Existing YAML,
application integration, service units and CLI remain valid. Wire protocol stays
v4; fingerprints 1-4 are rejected before Raft participation. Never mix long-lived
old grants with the shorter restart policy. Follow the v4 cleanup and host/kernel
requirements below, then verify admission, unique VIP placement and client traffic.

## Fingerprint version 4 upgrade

Fingerprint v4 requires finite IPv4/IPv6 address lifetimes and a kernel-enforced
deadline for pending writers. Earlier owners use permanent addresses, so they
cannot safely share the shorter takeover/activation policy. Wire protocol remains
v4; configuration fingerprint and wire protocol are independent version numbers.

1. Stop the whole group and disable automatic restarts during maintenance.
2. Verify absence of every managed VIP and ownership marker on every member.
   Isolate offline members until their addresses are cleared and their binaries updated.
3. Install the same new binary on all members. Existing YAML, configuration paths,
   CLI, notifications and service units remain valid; no new required fields exist.
4. Start the group. Wait for admission, activation, unique placement and successful
   client traffic; service-active and admission-ready are not VIP-ready.

Rollback requires the same full stop, verified cleanup and uniform older binaries.
Never let a member with the previous policy rejoin the upgraded group. There is
no automatic downgrade or rolling compatibility with v1-v3 fingerprints.
Upgrading from v2610.2 also crosses the wire-v3 to wire-v4 boundary described below.

Use the ordinary Linux system ip executable without setuid/setgid bits or file
capabilities; privileges come from the service's existing ambient capabilities.
Do not replace it with a forking wrapper. The host must meet the
[expiry and clock requirements](vip-expiry-design.md#failure-model-and-limits).
No WatchdogSec change is required. If a writer cannot finish within its fixed
deadline, the kernel timer kills the daemon and parent-bound writer with SIGKILL.
A restart-capable supervisor performs the existing cleanup/rejoin flow; without
one, the daemon stays stopped while its finite VIP lifetimes expire.
A suspended kernel/VM must remain externally
fenced until expired local state is processed; a process-only SIGSTOP is covered
while its kernel continues to meet those requirements.

## Fingerprint version 3 upgrade

Fingerprint version 3 identifies the bounded four-VIP cleanup policy. Versions 1 and 2
are incompatible: their serial cleanup cannot be covered by the shorter activation and
takeover fences. The authenticated wire handshake remains protocol version 4; matching
wire versions alone do not establish matching cleanup policy.

1. Stop every instance and disable automatic restarts for the maintenance window.
2. Verify that all managed VIP addresses and ownership markers are absent, including
   on isolated or offline members before allowing those members to rejoin.
3. Install the same fingerprint-v3 binary on every member. Keep the existing YAML,
   config path, service name and status contract.
4. Start the group, wait for admission and the separate activation fence, then verify
   unique ownership, expected placement and real client access.

This is a coordinated upgrade with a VIP interruption. Do not roll one v3 member into a
v1/v2 group or shorten policy while an older member can still serve or issue grants.

For rollback, stop all v3 members and their restart mechanisms, verify complete address
and marker cleanup, restore uniform older binaries on every member, then start and check
the group. Fingerprint-v2 binaries retain local interface mappings. A rollback to v1 also
requires the matching-interface configuration described below. Rolling back one voter is
not supported. Do not bypass a mismatch with a hidden mode or a different health command.

## Fingerprint version 2 upgrade

Fingerprint version 2 identifies VIPs by address and prefix while leaving
interface/VLAN device mappings local. Version 1 and version 2 identities
are incompatible. Do not use rolling restarts or bypass mismatch checks.

Follow the coordinated-stop procedure above: save each node's config,
stop every old daemon and automatic restart path, and verify all VIPs
are absent from every node before installing and starting the new binaries.
Include offline members; keep them stopped until upgraded or independently
fenced. Every member must run the same fingerprint policy and shared config.
The YAML format, CLI and systemd admission status remain unchanged.

Rollback also requires a full stop and verified cleanup before restoring
the saved binaries and configs. Restore the matching interface names
required by version 1 before allowing those binaries to form a cluster.

## Coordinated upgrade for retained-holder fencing

When upgrading from a version that does not retain the previous VIP holder
across an ownerless gap, upgrade all voters together. This changes how
committed entries produce assignments. Mixed-version operation is not
supported, even if the cluster keeps quorum. Plan a maintenance window
with an interruption of VIP service.

1. Stop every old daemon with `systemctl stop keepafloatd@nodeX` on its
   node, or stop its supervisor so it cannot restart automatically.
2. Verify that every old daemon has stopped and every configured VIP is
   absent from all nodes. Check both IPv4 and IPv6 addresses with
   `ip -4 addr show` and `ip -6 addr show`. Do not start a new daemon while
   any old daemon or its VIPs remain.
3. Replace the binary on every voter with the same new version. Check
   `keepafloatd --version` and verify that cluster-wide settings agree
   across all configs before starting any voter.
4. Start the upgraded daemons. Once a majority is running, confirm that
   the cluster forms, health checks pass and each VIP has exactly one
   holder before ending the maintenance window.

Decoding an old snapshot does not make a rolling upgrade safe: an old
snapshot taken during an ownerless gap lacks the previous holder's
identity. See [Upgrading ownerless-gap fencing](../README.md#upgrading-ownerless-gap-fencing).

## Rolling upgrade / maintenance

Use the following procedure only for compatible binary versions with
unchanged effective cluster-wide settings. It does not apply to the
retained-holder upgrade, protocol version 4 upgrade or the VIP/config
changes described above. For compatible maintenance, work on one node
at a time so the cluster keeps quorum:

1. `systemctl stop keepafloatd@nodeX`: wait for cleanup and check takeover
   on healthy survivors. Confirmed shutdown releases avoid the stale
   wait; failed handoff uses the ordinary fallback. There is no fixed
   failover-time guarantee.
2. Upgrade to a compatible binary or edit only node-local settings.
3. `systemctl start keepafloatd@nodeX` - it rejoins via Raft. VIPs rebalance evenly when
   `failback: true`; nopreempt nodes remain available for future orphaned VIPs without taking from
   healthy holders.
4. Wait until `systemctl show -p StatusText keepafloatd@nodeX` reads `admitted`, and confirm
   health (`journalctl`, `ip addr`), before moving to the next node. A member still `awaiting
   admission` does not count towards quorum yet.

During rolling maintenance, never take down a majority at once, or the cluster loses quorum and
every node unbinds its VIPs until quorum returns. The coordinated upgrade above deliberately
interrupts VIP service instead of running incompatible versions together.

The compatibility safeguards below do not make the retained-holder upgrade safe to roll.

## Protocol version 4 upgrade

Protocol version 4 adds authenticated sequencing to every request and response,
retaining exact boot identities and runtime admission. Both listeners reject earlier
binaries. Stop every member, verify every managed VIP is released, install the same
new version on every member (including offline members), then start and verify the
cluster. This requires a service interruption. Do not roll this upgrade or run a
legacy process alongside the new cluster. Authentication never falls
back to earlier versions or the plaintext format. Existing internal
snapshot/semantic compatibility code does not change this upgrade
contract.

Rollback to version 3 and shared-secret rotation require the same coordinated
stop and verified VIP/ownership-marker cleanup. Never allow an offline member
with the previous binary or secret to restart into the group. There is no
online key-ring or mixed-version grace period. Configuration fingerprint
version 4 now identifies the finite-address expiry policy; it is separate from wire version 4.

A new process waits through a restart quarantine before participating
in Raft. Local VIP activation has an additional, separate safety delay
after admission. The delay depends on the probe freshness lifetime and
kernel effect-expiry bound. See [runtime admission](runtime-admission.md)
for the timing assumptions, example durations and fencing limitations.

Current binaries exchange a non-secret fingerprint of the effective
cluster-wide consensus settings before the first Raft frame. Concrete
mismatches are rejected immediately, even before identity enforcement is
activated. A node that repeatedly observes a roster majority sharing one
different fingerprint logs `cluster configuration mismatch`, stops
reconciliation, unbinds its locally tracked VIPs, shuts down Raft and
exits with status 4. Repair its config before restarting it. Unrelated
mismatches do not add into a false majority.

A committed admitted genesis enables configuration identity enforcement
and V2 failover semantics together. Missing identity is not a substitute
for runtime admission. Every connection also requires mutual HMAC
authentication, separately from the non-secret fingerprint.

## Security and networking

- **Shared secret is required.** Configure exactly one of `cluster_secret`
  and `cluster_secret_file`. Every node must resolve the same random
  secret, 32 to 256 UTF-8 bytes, with no whitespace or controls. It
  authenticates both the Raft and submit channels. Length is not an
  entropy check; generate a unique value, for example `openssl rand -hex 32`.
- **Secret files** must be regular UTF-8 files, optionally ending in one
  LF or CRLF. Relative paths resolve against the YAML directory, not the
  process working directory. Reads are bounded and happen once during
  startup. Config Debug output redacts the resolved value.
- **Sender binding.** A node may only submit state for itself - the leader checks the connection's
  source address against the claimed node's advertised address and checks the payload
  identity against the authenticated initiator. Shared-IP peers share the same identity boundary;
  the shared key does not distinguish individual key holders.
- **Bind to concrete addresses.** `raft_listen` and `client_submit_listen` must be the
  peer-reachable addresses advertised in `peers` (a wildcard `0.0.0.0` bind is rejected).
- **Firewall the two TCP ports** (`raft_listen`, `client_submit_listen`, e.g. `7000`/`7001`) to the
  cluster peers only.
- Keep `/etc/keepafloatd/config*.yaml` root-owned and mode `0600` - these files hold the secret.
  The DEB and RPM post-install scripts enforce this for regular files without following symlinks.
- When using `cluster_secret_file`, provision that file with the same
  ownership and mode yourself. The daemon warns about group/other access
  to secret-bearing files but does not change their permissions.
- Both listeners use mutual HMAC-SHA256 challenge-response. The secret never
  travels on the wire. Nonces, endpoint IDs, listener, roles, version, epoch and
  capability flags are authenticated. Captured proofs still permit offline
  guessing of weak secrets.
- All RPCs remain plaintext. Every request and response has a connection-bound
  MAC and sequence counter. Invalid records fail before decode or dispatch.
  Admission, management and release retain their separate authorization MACs
  and permission deadlines. Shared-key possession is not an exclusive per-node
  credential. Use an authenticated encrypted VPN/IPsec/mTLS tunnel where
  confidentiality matters. See [authentication.md](authentication.md).

Before upgrading, check existing secrets and VIP bindings against the
current validation rules. Older binaries accepted short secrets and
silently discarded conflicting duplicate VIPs. Fix those configurations
before deploying. To rotate a shared secret, use a coordinated maintenance
window: stop all members, confirm all managed VIPs are released, install
the same new secret on every member (including offline nodes), then start
the cluster and verify ownership. Do not rotate by sequential restarts:
members with different secrets cannot communicate. All binaries using
the mutual-authentication protocol support `cluster_secret_file`.
An upgrade from a binary without that option must use the coordinated
maintenance window above; the file option does not enable a rolling
wire-protocol upgrade.

## Troubleshooting

**The daemon exits immediately with `cluster_secret is required`.**
Set exactly one secret source, with the same valid secret on every node.
The secret must contain 32 to 256 UTF-8 bytes without whitespace or controls.

**The daemon exits with `replace cluster_secret placeholder`.**
Generate one random secret, replace the public example value on every node, and retain mode `0600`.
For example: `openssl rand -hex 32`.

**The daemon exits with `unknown field` or `raft.heartbeat_interval_ms (...) must be <`.**
Every key in the config is checked at load: a misspelled key (for example `stale_sec` instead of
`stale_secs`) is rejected by name instead of silently falling back to its default, and the Raft
timing relations (`heartbeat_interval_ms < election_timeout_min_ms < election_timeout_max_ms`,
all non-zero) are enforced before any host address is touched. Fix the named key and restart.

**The cluster never forms / no leader is elected.**
A majority of nodes must be mutually reachable on their `raft_listen` addresses. Check: the ports
are open between peers, every node lists the **same** `peers` roster, and each node's `raft_listen`
matches its own entry in `peers`. `RUST_LOG=keepafloatd=debug` shows the election attempts.

**The service repeatedly exits with status 4 / `cluster configuration mismatch`.**
This node's canonical cluster-wide settings differ from a roster majority. Compare `peers`, VIP
address/prefix/interface/VLAN data, health interval/staleness, failover/failback policy,
`max_frame_bytes`, and Raft timing. Repair the config and restart. The log prints only fingerprints,
never the shared secret.

**Logs show `connection limit reached`, `handshake timeout` or `frame read timed out`.**
Both listeners admit at most 32 unauthenticated and 64 authenticated connections in total and at
most 8 per configured peer address; every handshake, frame read and response write is bounded to
five seconds, and an idle authenticated Raft stream to the larger of five seconds or twice the
heartbeat interval. These limits are compile-time constants, not configuration. Repeated hits from
a peer address point at a reconnect storm or a stuck client on that host; connections from any
other address are rejected before admission, so seeing them means the listener is reachable from
outside the roster.

**Logs show `accept failed; retrying`.**
The Raft or submit listener could not accept a new TCP connection, for
example because the process ran out of file descriptors. It logs the OS
error and retries after one second without restarting the daemon.
Existing connection handlers and shutdown remain active during the wait.
Check the reported resource or network error if it persists. This does
not bypass health or consensus fencing, and a failure to bind a listening
socket at startup still stops the daemon.

**A submit is rejected with "came from … but its advertised address is …".**
The node's source IP doesn't match its `client_submit_address` in `peers`. This happens with NAT or
multi-homed hosts between nodes; put the nodes on a flat, directly-reachable segment (the v1 model),
or advertise the address the node actually egresses from.

**A VIP doesn't move off a failed node.**
For an explicit probe failure, check `failover_delay_secs`; the failure must remain continuous for
that duration. For silent death, the old holder becomes ineligible when
its committed probe-round lag exceeds
`floor(effective_stale_secs * 1000 / health.interval_ms)`, not a raw
wall-clock count of `health.stale_secs`. Slow probes and commits affect
how quickly the rounds advance. Without a confirmed release, takeover
also waits for the activation round and a local proof-expiry/cleanup
safety delay; a new old-holder probe resets that local wait. See the
[unacknowledged takeover allowance](#unacknowledged-takeover-allowance)
for its per-VIP cleanup component.
Check quorum, local health and the previous holder's release/cleanup
logs before changing timeouts. A fresh unhealthy report alone cannot
prove that the previous holder removed its VIP. See
[Silent holder death / partition](../README.md#silent-holder-death--partition).

**A recovered node never gets VIPs back.**
With `failback: false` (nopreempt), a recovered node does not take VIPs from healthy holders. It
remains eligible when a holder fails and an orphan needs placement. Use `failback: true` with
`failback_delay_secs` if recovered capacity should also trigger proactive even rebalancing. A node
whose first probe fails during startup may enter the pool after its first successful probe.

**A VIP command exceeds its deadline.**
Retain the command's complete error, including `pid`, `wait_ms`, `reap_ms`,
`exit_code` and `signal`. Timeout errors also include
`before_kill={state=... wchan=... stack=[...]}`. If the child does not finish
within the 500 ms reap allowance, `after_reap={...}` adds a second snapshot.
Unreadable files and unavailable collectors are reported explicitly. Each
snapshot has a separate 50 ms wait budget; the first can delay SIGKILL by that
amount, and the second follows an expired reap wait. These diagnostic waits
are outside the command and reap budgets. At most four unfinished readers
can remain outstanding per daemon. A post-kill zombie or empty stack does
not explain why the command missed its original deadline.

For a controlled reproduction, the read-only helper
`tests/e2e/scripts/command-observer.py --kernel-stacks --duration 1700`
captures a stack once for each observed `ip` child lasting at least 150 ms.
Run it in the daemon's PID namespace with permission to read procfs kernel
stacks, under an external execution limit, and retain its output privately.
Before fault injection, verify that the observer can read a nonempty stack from
a known sleeping process in that namespace. Root identity or a configured
capability alone does not prove access. Keep any additional diagnostic
capabilities confined to the disposable observer, separate from the daemon.
Check the `start`, `ready`, heartbeat and `final` records, including sampling
gaps, throughout the scenario. The helper checks PID/start-time identity
before and after reading. A missed child, unavailable stack or clean run
cannot establish the cause of an earlier timeout. Keep startup admission
warnings separate from command failures when evaluating a run (#36).

Request stop on every test daemon, then wait for every supervisor to confirm
that its daemon and cleanup helper have finished before deleting any test
container or network. Keep observers running until those confirmations arrive.
Check the final journals after all test containers have exited;
teardown can produce a command timeout after the last successful client probe.
A run with such a timeout must fail even if all earlier failover checks passed.

Syscall tracing can itself cause a deadline miss. In a controlled experiment,
`strace` held a timed-out child in `ptrace_stop` before the planned fault was
injected. Correlate the error PID with the observer's state, wait channel and
stack, and distinguish tracing interference from an untraced incident. A
failure seen only under tracing does not establish the earlier failure's cause.

**The health check flaps.**
Make sure the health command normally finishes well before `health.timeout_ms`
and exits `0` only when the service is truly ready. The timeout must be strictly
below the effective stale window, rounded down to whole probe intervals as
described in the README's Health checks section. Leave room for command cleanup,
scheduling and publishing the result as well. Startup rejects a timeout at or
above this window. A probe that forks a lingering child is fine because the
drain is time-bounded, but a slow probe near the timeout will flap.
