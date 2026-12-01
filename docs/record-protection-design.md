# Authenticated record design

Status: wire-protocol-4 implementation contract.
[Authentication](authentication.md) describes the runtime boundary.

## Required protection

Every inter-node request and response needs integrity and connection-local replay
protection after mutual authentication. This includes status/discovery, Pre-Vote,
Vote, AppendEntries, InstallSnapshot, admission/control and submit/release.
An isolated regression on the version-3 baseline relayed a genuine handshake
and changed member_count in a status reply without the key. The Rust client
accepted it. Version 4 rejects that modification before decoding the response.
This establishes the record boundary, not an unauthorized Raft state change or
simultaneous VIP ownership.

Assume a network intermediary can observe, relay, change, inject, duplicate,
reorder, truncate, delay or drop bytes, but cannot obtain the cluster secret or
forge HMAC-SHA256. A timely physical majority and the documented host/clock/cleanup
assumptions remain necessary for availability and VIP safety.

The construction proves shared-key possession, not exclusive ownership of a node
ID. Compromised key holders are outside this network-attacker model. Existing
roster/source checks, exact-boot admission, epochs, configuration identity and
payload authorization remain mandatory.

Records remain plaintext. HMAC does not provide confidentiality. Use an
authenticated encrypted network boundary where message contents must be private.
Traffic suppression, arbitrary kernel/process pauses and failed address removal
still require their existing operational treatment. Record protection cannot
fence an address at the OS level.

## Construction

Use the existing RustCrypto HMAC-SHA256 implementation and constant-time tag
verification. Do not implement cryptographic primitives or bytewise comparisons.
No additional cryptographic dependency or application credential is required.
This is a daemon record protocol using standard primitives, not TLS
and not a claim of independent cryptographic review.

Keep the fixed mutual hello/proof exchange and require version 4 in both hellos
and proof domains. Reject every other version. There is no negotiation,
unsigned mode or error-triggered fallback. The exact transcript binding remains:

```text
B = SHA256("keepafloatd-admission-channel\0" || u8(4) || client_hello || server_hello)
```

Both hellos contain fresh independent OS-generated 256-bit nonces. Existing
hello authentication binds both IDs, intended recipients, listener, roles,
capabilities, epochs and exact boots. Create record state only after the complete
mutual proof exchange succeeds.

Each record has this canonical encoding:

| Field | Bytes | Encoding |
| --- | --- | --- |
| Payload length | 4 | Unsigned big-endian, excluding fixed record overhead |
| Sequence | 8 | Unsigned big-endian, starting at zero per direction |
| Payload | Payload length | Exact existing JSON payload bytes |
| Tag | 32 | Full HMAC-SHA256 output |

The authenticated input is:

```text
"keepafloatd-record\0" || u8(4) || listener || direction || B ||
u64be(sequence) || u32be(payload_length) || payload
```

Raft/status keeps its operation tags; submit keeps its existing request envelope
and response schema. Record protection does not change those payload formats.

Listener and direction are single-byte fields. Listener is 1 for Raft/status or
2 for submit. Direction is 1 for an initiator's record or 2 for a responder's
record, fixed by the successful handshake. Never
take this context from a record supplied by the peer. The distinct domain
separates records from handshake and payload-level MACs. Fixed-width metadata
and the authenticated length make concatenation unambiguous.

Each direction accepts exactly its next sequence. Advance only after a complete
successful operation. Exhaustion ends the channel before a counter wraps.
Duplicate, missing or reordered records fail the connection. Fresh transcript
bindings distinguish reconnects and wiped restarts without a nonce cache,
persistent state or synchronized UTC. Listener/direction binding rejects
cross-service substitution and reflection.

This does not provide global exactly-once application semantics. A legitimate
key holder can issue the same application command in a new authenticated record.
Keep existing request challenges, Raft identities and application validation;
a record counter is not a command identifier.

## Ownership, cancellation and bounds

An authenticated connection owns its stream, peer/transcript context and both
non-cloneable sequence states. Production callers use explicit protected-record
methods; they cannot obtain a raw stream to bypass the layer. Raw I/O is confined
to the handshake and record implementation.

Require the existing operation-specific payload cap before allocating a body.
Retain caller-owned frame permits through decode/dispatch and account for fixed
record overhead. Verify the tag before deserializing or dispatching JSON.
Snapshots and small discovery messages keep their separate existing caps.

A started read or write makes the channel unusable until full completion.
Cancellation, short/truncated I/O, timeout, resource denial or failed tag/sequence
checks leave it unusable. A later call cannot resume a partial record as a new
exchange. Keep the in-flight RPC stream guard so an interrupted request also
discards its connection and any pending response. Reconnect always performs a
fresh handshake and creates new record state.

Existing whole-operation deadlines and pre-authentication quotas stay in force.
Authentication does not authorize unbounded allocation or waiting. Failure
diagnostics may name the operation, peer and reason class, but never keys, tags,
raw payloads or full transcripts. Preserve warning rate limits on remotely
triggerable failures.

Keep role-specific admission/control/release MACs, exact-boot binding and
request-start permission deadlines. An authenticated delayed message cannot make
its authority fresh or extend a lease. No ownership or cleanup fence is reduced.

## Compatibility and migration

Existing cluster_secret and cluster_secret_file inputs, generated YAML, CLI,
configuration paths, systemd lifecycle/status and cleanup-only remain unchanged.
No certificate, mandatory field, key-ring API or persistent state is introduced.
A matching configuration fingerprint does not prove wire-version compatibility.

Protocols 3 and 4 cannot coexist in one operating group. Upgrade and rollback
require coordinated full stop, verified VIP/marker cleanup, uniform binaries
and matching shared configuration on every member, including offline members,
before restart. This is not a rolling upgrade.

The unchanged configuration provides one active secret. Rotate through the same
coordinated stop and verified-cleanup procedure, install the new high-entropy
secret everywhere, then start the uniform group. This design does not add
hitless key rotation or a permissive migration mode.

## Qualification requirements

- Deterministic tampering tests for payload, length, sequence and tag; invalid
  records never reach JSON decode or dispatch.
- Wrong-secret/version, unsigned-record and downgrade rejection.
- Duplicate/reordered, reflected, cross-listener and cross-connection records;
  reconnect and counter exhaustion.
- Partial/trickled reads, short writes, allocation limits, timeouts and cancelled
  futures; no retained unsafe stream or record state.
- Every request/reply family, Rust/Python interoperability and unchanged payload
  authorization/admission regressions.
- Same-version formation, restart/rejoin, majority loss/healing and real VIP
  transfer on an exact binary, retaining the existing ownership timing model.
- Existing quality gates, touched production coverage, public-source closure and
  review. Measure memory/CPU cost and recovery behavior. A handshake-only test
  does not establish these properties or promise lower failover latency.

[HMAC specification](https://www.rfc-editor.org/rfc/rfc2104.html) defines the MAC.
[Keepalived auth_hmac](https://www.keepalived.org/articles/vrrp-hmac-authentication/)
is a comparison for integrity without encryption; its connectionless,
clock-derived replay policy and packet format are not this TCP design.

## Local qualification (2026-11-05)

The Linux x86_64 release artifact has SHA-256
`25952bdf3a6845bf1ee0223b4c31ed0d30e69cf319448bf080b2a0fad02908e0`.
The subsequent test and harness corrections leave that artifact unchanged.

The normal test profile passed 1,089 unit cases and 29 integration cases.
Affected concurrent groups passed 20 repetitions. Formatting, denied-warning
all-target Clippy, optimized release build and public-source verification passed.
Production-only line coverage across the 13 changed production modules ranges
from 86.83% to 100%; the record module has 98.97%. Test modules are excluded.

The pre-change Rust relay regression accepted an altered ordinary status reply.
The protected transport rejects the same modification with a record-authentication
error before JSON decoding. The independent Python helper interoperates with the
real Rust daemon and also rejects a keyless relay's modified reply.

A pinned three-member, ten-VIP Docker campaign exercised actual Linux addresses
and HTTP reachability. The configured cold-start safety floor was 233.4 seconds.
All listed checks passed:

| Observation | Seconds | Time origin |
| --- | ---: | --- |
| First reachable VIP | 237.013 | First daemon boot |
| Complete reachable VIP set | 239.031 | First daemon boot |
| Health failover | 4.241 | Local health failure |
| Health recovery | 13.724 | Local health recovery |
| Graceful handoff | 3.966 | Stop request |
| Majority-loss cleanup | 13.235 | Link loss with another member stopped |
| Majority reformation | 246.418 | Member restart and link restoration |
| Abrupt holder loss | 107.584 | Holder process killed |
| Restarted member return | 247.709 | New holder-process boot |

No duplicate owner was observed in 576 ownership samples. The maximum sampling
gap was 2.274 seconds. Sequential reads recheck apparent overlaps, but sampling
can miss brief events. Deterministic temporal regressions and the
[ownership timing model](runtime-admission.md) remain the safety argument.
The containers share one kernel clock; this campaign does not exercise independent
physical clocks or establish final Ceph/NFS release qualification.

On one persistent loopback status connection, 200 requests had median/p95 times
of 0.268/0.503 ms on protocol 3 and 0.242/0.440 ms on protocol 4. A separate
10,000-request protocol-4 run consumed 1.64 whole-daemon CPU seconds over 3.05
wall seconds, with peak daemon RSS of 35,436 KiB. These are single local fixture
measurements, including background work, not production percentiles or isolated
cryptographic costs. Each protected record adds 40 bytes to the existing framing
and requires no additional handshake round trip.

Reproduce the namespace campaign with `tests/recovery_latency.py`, a pinned
release binary and a local test image providing Python 3 and Linux networking
tools. Supply the binary/source identity, a fresh output directory and `--full`.
The output records event origins, ownership samples and artifact identity.
