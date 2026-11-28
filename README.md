# go-kvdb

## Project status

All foundational standalone interfaces are approved and documented. Source implementations include command/result codecs, resource accounting, the deterministic KV state machine, metadata and WAL codecs, Linux filesystem primitives, WAL scanning and rotation, the storage coordinator, and the standalone server lifecycle and execution path. The human reports passing the requested Windows and WSL2 checks through Step 7c, including execution, restart, failure-injection and race checks. Documentation and HLD status labels were refreshed on 2026-11-29; full KV/session snapshot serialization is explicitly deferred to Phase 6. Phase 1 reading is confirmed. Larger persisted restart and server sync-to-apply process-crash tests are reported passing. Supplied ordinary/race workload output records a 201,744,048-byte owned-buffer peak and 4,058-reservation peak; checkpoint heap measurements are documented separately. The human approved closing Phase 0 and Phase 1 on 2026-11-29. The human normally owns implementation; the AI applied explicitly authorized corrections, Step 7c code and resource-measurement changes. The AI has not executed implementation checks.

## Overview

`go-kvdb` is a learning project for a durable, replicated, linearizable key-value database in Go. Build local storage first. Then add a static three-node Raft cluster with one Raft group.

Planned interfaces are the `kvdbd` daemon, `kvctl` CLI, client API and internal TCP peer protocol. The standalone library implements PUT, GET, DELETE and CAS on byte-string keys and values. The human reports passing execution and restart tests; Phase 0 and Phase 1 closure is approved by the human.

## Architecture

Storage recovers command bytes. The deterministic KV state machine interprets them. The server controls persistence ordering and visible results.

See the [architecture](docs/architecture.md), editable [HLD](docs/hld.excalidraw), and [diagram preview](docs/hld-preview.png). Package paths include planned components; the project status above identifies implemented components. The root `design.excalidraw` is the preserved starter.

## Supported platforms

The human supplied passing vet, unit and race output from Ubuntu 24.04 under WSL2 for the existing portable packages. This does not verify filesystem persistence or durability. Initial persistence targets Linux on a suitable local filesystem, including WSL2's Linux filesystem. Keep database data off Windows-mounted WSL drives and network filesystems.

Native Windows can remain the development environment. Native Windows persistence and macOS support are deferred. WSL2 host power-loss durability has not been tested.

## Installation

No database binary is available. The existing `go.mod` declares local module `go-kvdb` and Go 1.26.6. Human-provided output confirms that version on Windows and WSL2 Linux/amd64, with CGO enabled and GCC available in Linux. The codecs use the standard library. Linux filesystem primitives use `golang.org/x/sys` v0.50.0.

## Cluster quick start

Not available. Node membership, configuration, transport and Raft implementation are pending their roadmap milestones.

## Client operations

The approved design distinguishes a missing key from an existing empty value with `Found`. DELETE returns `Deleted`. CAS never creates a missing key and returns `Found` and `Swapped`.

Clients use unique session IDs and strictly sequential request numbers. Exact retries return the original result. A fresh GET is logged; a duplicate GET returns its original read result. See the [operation contract](docs/operations.md).

## Consistency and durability guarantees

These are design requirements, not verified guarantees.

- Standalone: append and synchronize before applying and responding.
- Replicated: durable majority, valid Raft commitment and ordered application before success.
- A timeout means the outcome is unknown. Retry the exact request identity and payload.
- Durable Raft entries are not necessarily committed and must not be replayed indiscriminately.
- Storage failures fail closed. Recovery does not skip corruption.

See the [failure model](docs/failure-model.md) and [storage lifecycle](docs/recovery.md).

## Testing

Recorded evidence includes supplied command output and later human-reported results:

| Check | Human-run evidence |
|---|---|
| `gofmt -l .` | No files listed |
| `go vet ./...` | No diagnostics |
| `go test ./...` | PASS for `go-kvdb/internal/kv` |
| Command decoder fuzzing, requested 10 seconds | PASS; 169,460 executions reported |
| Result decoder fuzzing, requested 10 seconds | PASS; 368,275 executions reported |
| Resource formatting, vet and unit checks | Human reports all passing after the Outstanding naming correction; successful output not supplied |
| Budgeted ownership helper checks | Human reports all tests passing; successful output not supplied |
| Deterministic state-machine tests | Human reports all tests passing; successful output not supplied |
| Metadata and WAL codec checks, including bounded fuzz runs | Human reports all passing |
| WSL2 Linux `go vet ./...` | Human-provided output has no diagnostics |
| WSL2 Linux `go test ./...` | PASS for kv, resource, storage and storage/wal |
| WSL2 Linux `go test -race ./...` | PASS for kv, resource, storage and storage/wal |
| Linux filesystem ownership, publication and failure tests | Human reports passing checks, including race and repeated runs |
| WAL scanner tests and bounded scanner fuzzing | Human reports all WSL checks passing |
| WAL writer, rotation, fault and process-interruption tests | Human reports all WSL checks passing, including race and repeated WAL runs |
| Storage discovery, metadata loading, temporary validation, staged recovery and repair tests | Human reports Windows and WSL checks passing, including race checks |
| Explicit initialization, failure preservation and restart integration | Human reports Windows and WSL checks passing, including race checks |
| Initialization, recovery and append subprocess crash tests | Human reports all requested checks passing; these test process termination, not physical power loss |
| Server configuration, strict private replay, construction, response ownership and shutdown | Human reports Windows and WSL checks passing, including race checks |
| Standalone Execute ordering, admission, cancellation, failure classification and restart tests | Human reports all requested checks passing, including Windows and WSL checks and Linux race testing; latest command output not supplied |

These are human-run results, not AI-executed checks or a correctness proof. Existing tests include allocation assertions, injected storage failures and end-to-end standalone execution/restart scenarios. Broader resource-peak measurements, large persisted restart workloads and physical power-loss durability remain unverified. A server-level process-crash test between successful synchronization and application/response is still needed; lower-level WAL crash tests and mocked server failures do not exercise that combined boundary. The refreshed [verification plan](docs/verification.md) maps representative test sources and records outstanding exit evidence. The human runs implementation commands under [AGENTS.md](AGENTS.md).

## Limitations

KV, resource accounting, filesystem primitives, WAL components, initialization, recovery and standalone server source are implemented, with human-reported passing checks. The human approved Phase 0/Phase 1 closure on 2026-11-29. Phase 2 implementation has not started. No daemon, CLI, network client API or database binary is available. The initial design excludes sharding, multi-key transactions, dynamic membership, TTL, TLS/authentication, LSM trees and geo-replication. It is not for untrusted networks or production deployment.

Sessions do not expire or reclaim capacity. Without snapshots/compaction, WAL capacity eventually stops fresh operations, including GET and DELETE. Checksums do not authenticate data. Identity metadata does not detect full rollback or every missing final segment suffix. Resource budgets do not guarantee total process memory.

## Documentation

- [Roadmap and DDIA reading](roadmap.md)
- [Architecture and remaining Phase 0 gates](docs/architecture.md)
- [Operation and execution contract](docs/operations.md)
- [Storage encodings](docs/storage-format.md)
- [Resource limits](docs/resources.md)
- [Storage recovery and publication](docs/recovery.md)
- [Storage coordinator interfaces](docs/storage.md)
- [Standalone server interfaces](docs/server.md)
- [Implementation baseline and milestone exit review](docs/implementation-baseline.md)
- [Linux filesystem interfaces](docs/filesystem.md)
- [Standalone WAL interfaces](docs/wal.md)
- [Failure model](docs/failure-model.md)
- [Planned Raft invariants](docs/raft-invariants.md)
- [Verification plan](docs/verification.md)

## Development workflow

Read, explain, document, diagram, implement, verify, then review exit criteria. The human owns implementation, tests, configuration and commands. The AI supplies complete code when requested, reviews designs and maintains documentation within authorization.

Do not advance milestones until applicable criteria and human readiness are confirmed. No benchmark results or license choice have been recorded.
