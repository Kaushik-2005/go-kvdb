# go-kvdb

`go-kvdb` is a learning project for building a durable, replicated, linearizable key-value database in Go. It implements storage, recovery, networking and consensus mechanisms from first principles.

## Current status

Phases 0 through 2 are complete. Implemented components include:

- Standalone PUT, GET, DELETE and CAS with session sequencing and retained retry results.
- WAL encoding, synchronization, segment rotation and crash recovery.
- Linux filesystem ownership and durable file publication.
- Bounded TCP framing, persistent diagnostic Echo connections, request correlation, deadlines, cancellation, reconnect backoff and coordinated shutdown.

Developer-reported checks include unit, race, fault-injection and process-restart tests. Diagnostic transport checks pass on Windows PowerShell and Ubuntu WSL2. Persistent storage targets suitable Linux local filesystems; native Windows persistence is unsupported.

Phase 3, Raft elections, is next. Raft replication, a network database API, the daemon and CLI are not implemented yet.

## Project scope

The initial target is a static three-node cluster with one Raft group and byte-string keys and values. Planned capabilities include durable replication, snapshots, linearizable operations, a `kvdbd` daemon, a `kvctl` CLI and a client API.

Initial scope excludes sharding, multi-key transactions, dynamic membership, TTL, TLS/authentication, LSM trees and geo-replication.

This is an educational project, not a production deployment or a system for untrusted networks. Physical power-loss durability and total process-memory bounds are not established.
