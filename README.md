# go-kvdb

`go-kvdb` is a key-value database written in Go. Its target architecture combines durable local storage with Raft replication to provide linearizable operations across a cluster. Storage, recovery, networking and consensus mechanisms are implemented directly.

## Project scope

The planned system is a static three-node cluster with one Raft group. It stores byte-string keys and values and supports PUT, GET, DELETE and compare-and-swap (CAS). Durable logs, snapshots and session-based request deduplication support recovery and retries.

The intended interfaces are the `kvdbd` database daemon, the `kvctl` command-line client, a client API and an internal TCP peer protocol.

Scope excludes sharding, multi-key transactions, dynamic membership, TTL, TLS/authentication, LSM trees and geo-replication.

## Current status

The standalone database supports PUT, GET, DELETE and CAS, with session sequencing and retained results for exact retries. Its write-ahead log includes checksums, synchronization, segment rotation and crash recovery. Persistent storage currently targets suitable Linux local filesystems, including the Linux-native filesystem in WSL2.

Diagnostic peer communication supports bounded TCP frames, persistent connections, request correlation, deadlines, cancellation, reconnect backoff and coordinated shutdown. Echo communication is implemented independently of database operations.

The deterministic Raft core implements elections, term changes, persistence barriers, one-entry AppendEntries, conflict backtracking and majority commitment with the current-term restriction. Leaders persist a no-op after election. A single-owner driver coordinates persistence, peer workers and ordered application.

Separate election-only and replication coordinators provide startup, recovery, bounded TCP dispatch and coordinated shutdown. Replicated storage uses checksummed hard-state generations and an append-only journal that can replace a logical uncommitted suffix. Recovery restores the log before activation. It does not infer commitment from durable entries.

KV application is opt-in. It applies committed commands in order, handles duplicates and deterministic rejections, and skips Raft no-ops. After restart, KV begins empty and is rebuilt only after Raft re-establishes commitment. Deterministic rejections retain the existing KV semantics and are not cached as session results.

The private driver supports bounded concurrent local proposals. Its term/index receipt confirms local durability only. It does not acknowledge a committed or applied client operation.

The driver also supports bounded submissions that wait for commitment and application. The human reports passing targeted ordinary and race checks for result delivery, cancellation, shutdown, admission limits and leadership loss. An in-process `ReplicationNode.Execute` method exposes this path for canonical commands when KV application is enabled. GET uses the replicated log. The human also reports the supplied server-method and error-mapping checks passing.

Separate client request and response codecs are implemented with bounded decoding and explicit status codes. The human reports the supplied codec, allocation and fuzz checks passing. Client stream reading and writing use budgeted buffers and direction validation before payload allocation; their supplied fault, accounting and ownership checks are also reported passing. Client-listener configuration, response-prefix, lifecycle and handler-validation checks are reported passing. The replication coordinator supports a separate opt-in client listener when KV application is enabled. It shares the node budget, gates execution until startup completes, and stops client admission before closing the driver. Adapter and three-node client-command checks are reported passing, including exact read retries after a later write.

The human reports passing the supplied portable checks and Linux integration and race checks. These include deterministic replication safety cases, three-node no-op commitment, follower catch-up, concurrent KV commands, and full-cluster restart with rebuilt state comparison. These results were not independently rerun during the latest review. Evidence is limited to the supplied scenarios and finite histories; exhaustive fault simulation remains unverified. Native Windows persistence is unsupported.

Client-library configuration, error-contract, connection-ownership, single-attempt, retry and resolution checks are reported passing. The client exposes canonical command execution with bounded discovery and retries. It preserves command identity, retains one unresolved command across calls, and keeps earlier uncertainty when a later attempt is rejected. Linux three-node checks for lost replies after committed application, graceful leader failover and recovery, retained results, concurrent CAS, and missing versus empty values are also reported passing. The stale-leader check is reported passing: it cuts peer communication while keeping the old leader's client listener alive, checks that fresh reads and writes cannot complete without quorum, then restarts the node for catch-up.

The human reports passing bounded Porcupine history checks and their race run. These use an independent sequential model for concurrent operations, uncertain replies, retained results and graceful failover. Passing finite histories do not prove general linearizability. The three-process check and its race run are also reported passing. That check kills the leader with SIGKILL after committed application while withholding its client reply, then checks majority progress, exact retry results and recovery from the killed member's directory. It checks the resulting client history with Porcupine. Snapshots, the daemon and CLI remain unimplemented. The peer listener does not accept database client operations. There is no direct-map or ReadIndex read API.

The current implementation is not ready for production deployment or untrusted networks. Physical power-loss durability and total process-memory bounds have not been established.
