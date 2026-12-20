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

The human reports passing the supplied portable checks and Linux integration and race checks. These include deterministic replication safety cases, three-node no-op commitment, follower catch-up, concurrent KV commands, and full-cluster restart with rebuilt state comparison. These results were not independently rerun during the latest review. Exhaustive fault simulation, replicated multi-process crash coverage and client linearizability remain unverified. Native Windows persistence is unsupported.

Client request admission and result delivery, the network database API, snapshots, the daemon and CLI remain unimplemented. The replication coordinator does not expose client operations or linearizable reads.

The current implementation is not ready for production deployment or untrusted networks. Physical power-loss durability and total process-memory bounds have not been established.
