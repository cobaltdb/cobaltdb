# HA And Failover Status

CobaltDB replication is master-slave. A master with a WAL (any disk database)
ships the rows and index entries each transaction committed, plus DDL as
statement text; an in-memory master ships statements. Slaves apply the entries
through the engine, log them to their own WAL and refuse writes from their own
clients (MySQL error 1290, `@@read_only` = 1). This maintains read-oriented
replicas, but it is not an automated HA cluster manager. `cobaltdb-server`
exposes it through `-replication-role`, `-replication-listen`,
`-replication-master`, `-replication-mode`, `-replication-token-file` (or
`COBALTDB_REPLICATION_TOKEN`, 16+ characters, required) and the
`-replication-tls-*` flags, or the `[replication]` config section.

## Current Guarantees

| Area | Status |
|---|---|
| Master accepts slave connections | Implemented |
| Slave resume from last applied LSN | Implemented with optional state file |
| WAL retention bounds | Implemented by entry count and retained bytes |
| Slave apply | Implemented; row payloads applied through the catalog and made durable before they are acknowledged |
| Snapshot fallback for stale slaves | Implemented; the engine provides the snapshot. The master's replication log is in memory, so a master restart sends slaves to a snapshot |
| Disconnect detection | Implemented; slave status clears `Connected` after master disconnect |
| Async replication | Implemented |
| Sync/full-sync wait semantics | Implemented for connected slaves |
| Authenticated TLS/mTLS transport | Implemented; TLS 1.2+ with hostname/IP SAN verification and optional mutual TLS |
| HA readiness API | Implemented; reports explicit blockers and no automatic failover |
| Unsafe in-process promotion guard | Implemented; `PromoteToMaster` returns an unsupported-failover error |
| Externally fenced manual promotion | Implemented via `PromoteToMasterWithFencing` |
| Cooperative primary fencing guard | Implemented via `FencePrimary`; fenced masters reject new WAL entries |
| Former primary rejoin as replica | Implemented via `RejoinAsReplica` after fencing |

## Not Yet HA

| Area | Status |
|---|---|
| Leader election | Not implemented |
| Quorum/consensus | Not implemented |
| Split-brain prevention | Not implemented |
| Automatic failover | Not implemented |
| Built-in fencing of old primaries | Not implemented |
| Cross-node RPO/RTO certification | Not implemented |

## Manual Promotion Contract

CobaltDB can perform a local slave-to-master role transition only when an
external HA control plane provides a `PromotionRequest` proving:

- a non-empty fencing token,
- a monotonically increasing fencing epoch,
- explicit confirmation that the old primary has been fenced,
- an unexpired token when `ExpiresAt` is set,
- a replica LSN at or ahead of the requested promotion LSN,
- no active master connection unless the caller explicitly allows it.

The legacy `PromoteToMaster` API still refuses promotion because CobaltDB does
not run leader election or quorum consensus. `PromoteToMasterWithFencing` is for
externally orchestrated promotion only.

`FencePrimary` is a cooperative local guard for old primaries that are still
reachable during an orchestrated failover. Once fenced, `ReplicateWALEntry`
returns `ErrPrimaryFenced` and the manager does not advance its master LSN.
This does not replace infrastructure-level fencing such as VM power-off,
storage fencing, or network isolation.

After the failover decision, `RejoinAsReplica` can demote a fenced former
primary into a replica of the new master. It clears local master state and WAL
retention buffers, records the new `MasterAddr`, and persists the replica LSN
when a state file is configured. Callers must provide either a validated
`LastAppliedLSN` from the new master's history or set `RequireSnapshot` to force
the rejoined node to request `RESUME_SNAPSHOT` on its next slave connection. It
does not perform data reconciliation by itself; the normal slave resume/snapshot
path must still validate or refresh the data set.

## Replication Transport Security

Replication transport is now authenticated and fail-closed by default for any
non-loopback deployment.

### Plaintext vs TLS policy

| Endpoint | Plaintext | TLS | Notes |
|---|---|---|---|
| Loopback master listen address | Allowed | Allowed | Intended for local development and tests |
| Loopback slave `MasterAddr` | Allowed | Allowed | Intended for local development and tests |
| Non-loopback master listen address | Rejected | Required | Must also provide an auth token or mTLS |
| Non-loopback slave `MasterAddr` | Rejected | Required | Must also provide an auth token or client certificate |

There is **no automatic downgrade** from TLS to plaintext. A TLS mismatch,
certificate validation failure, or hostname mismatch aborts startup or initial
replica connection.

### TLS field meanings

| Field | Master role | Slave role |
|---|---|---|
| `SSLCert` | Server certificate | Optional client certificate |
| `SSLKey` | Server private key | Client private key matching `SSLCert` |
| `SSLCA` | Client CA bundle; enables required mTLS | Server CA / trust roots |
| `SSLServerName` | Invalid | Optional hostname override for certificate verification |

Notes:

- `SSLCert` and `SSLKey` must be provided together.
- `SSLServerName` is only valid for the slave role.
- When `SSLCA` is configured on a master, client certificates are required and
  verified (`RequireAndVerifyClientCert`).
- When both an auth token and mTLS are configured, both are required.
- Hostname verification uses the `MasterAddr` host by default; use
  `SSLServerName` only when the socket address and certificate name differ.
- IP connections require the certificate to contain the relevant IP SAN.

## Required Failure Drills

```bash
go test ./pkg/replication -run 'TestSlaveStatusClearsConnectionOnMasterDisconnect|TestReplicateWALWithSlaves|TestWaitForSlavesFullSyncMode' -count=1
go test ./pkg/replication -run 'TestFailoverReadinessReportsTransportIsNotHA|TestPromoteToMasterRequiresExternalFencing|TestPromoteToMasterWithFencing|TestFencePrimary|TestExternallyOrchestratedFailoverDrill|TestRejoinAsReplica' -count=1
go test ./pkg/replication -run TestRejoinAsReplicaPersistsResumeLSN -count=1
go test ./pkg/replication -run 'TestReplicationTLSCertificateAndHostnameVerification|TestReplicationTLSVerifiesIPAddressSAN|TestReplicationMutualTLSClientAuthentication|TestReplicationTLSAndTokenRequireBoth|TestReplicationRejectsPlaintextAndNeverDowngrades|TestReplicationTLSConfigValidation' -count=1
go test -race ./pkg/replication -run 'TestReplicationTLSCertificateAndHostnameVerification|TestReplicationMutualTLSClientAuthentication|TestReplicationRejectsPlaintextAndNeverDowngrades|TestStartMasterRejectsUnauthenticatedNonLoopbackListener' -count=1
```

Operational stance:

- Do not advertise CobaltDB replication as automatic HA.
- Use `GetFailoverReadiness` in operational health surfaces to keep transport
  status separate from HA readiness.
- Treat promotion/failover as an external orchestration task until consensus and
  built-in fencing are implemented.
- Keep a verified backup/restore path even when replication is enabled.
- For non-loopback replication, provision and rotate certificates before
  enabling the transport; startup should fail if the certificate, key, CA, or
  hostname policy is invalid.
