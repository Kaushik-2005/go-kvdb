# go-kvdb

`go-kvdb` is a key-value database written in Go. Its target architecture combines durable local storage with Raft replication to provide linearizable operations across a cluster. Storage, recovery, networking and consensus mechanisms are implemented directly.

## Project scope

The planned system is a static three-node cluster with one Raft group. It stores byte-string keys and values and supports PUT, GET, DELETE and compare-and-swap (CAS). Durable logs, snapshots and session-based request deduplication support recovery and retries.

The intended interfaces are the `kvdbd` database daemon, the `kvctl` command-line client, a client API and an internal TCP peer protocol.

Scope excludes sharding, multi-key transactions, dynamic membership, TTL, TLS/authentication, LSM trees and geo-replication.

## Current status

The standalone database supports PUT, GET, DELETE and CAS, with session sequencing and retained results for exact retries. Its write-ahead log includes checksums, synchronization, segment rotation and crash recovery. Persistent storage currently targets suitable Linux local filesystems, including the Linux-native filesystem in WSL2.

Diagnostic peer communication supports bounded TCP frames, persistent connections, request correlation, deadlines, cancellation, reconnect backoff and coordinated shutdown. Echo communication is implemented independently of database operations.

The deterministic Raft core implements elections, term changes, durable-vote barriers and restricted heartbeats. Hard-state storage uses checksummed immutable generations and staged recovery. A single-owner driver connects the core to persistence and peer communication.

Election-only node composition now includes TCP vote and heartbeat exchanges, bounded dispatch, startup, recovery and coordinated shutdown. These nodes use dedicated directories and an empty log. They do not replicate or serve database commands. The human reports passing the requested integration and race checks, including the supplied election/failover/restart checks. The latest report was not independently executed or accompanied by raw output.

Earlier unit, race, fault-injection and process-restart checks are reported passing on native Windows and Ubuntu WSL2, with persistent-storage checks run on WSL2's Linux filesystem. Log replication, snapshots, the network database API, daemon and CLI remain unimplemented. Native Windows persistence is unsupported.

The current implementation is not ready for production deployment or untrusted networks. Physical power-loss durability and total process-memory bounds have not been established.
