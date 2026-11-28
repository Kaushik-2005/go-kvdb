# go-kvdb — Distributed Key-Value Database in Go

> **Goal:** Build a durable, replicated, linearizable key-value database from first principles. Write the storage engine, Raft consensus algorithm, transport, recovery, and failure simulator yourself. No fixed deadlines: advance only after exit criteria pass.

**Current baseline (2026-11-29):** All nine standalone interface groups are approved and implemented in source. The human reports passing the requested Windows and Ubuntu 24.04 WSL2 checks through standalone execution, including Linux race, fault-injection and subprocess-crash tests. These are human-run results, not AI-executed checks or proof of power-loss durability. `go.mod` declares local module `go-kvdb`, Go 1.26.6 and `golang.org/x/sys` v0.50.0. The human approved closing Phase 0 and Phase 1 on 2026-11-29; see [the implementation baseline](docs/implementation-baseline.md) and [evidence ledger](docs/verification.md). The maintained editable HLD is [docs/hld.excalidraw](docs/hld.excalidraw); root `design.excalidraw` remains the preserved starter. Future distributed interfaces retain their milestone order.

**Approved refinements:** initially log GET commands to preserve original read results and session deduplication. Add `internal/resource`, directory-level `internal/storage`, and `internal/storage/filesystem` with the dependency boundaries in the architecture document. Initial persistence targets Linux on a suitable local filesystem, including WSL2's Linux filesystem. Linux V1 uses no-overwrite hard-link publication plus file and directory synchronization; this refines the generic rename suggestion below. Native Windows durability is deferred. The milestone order is unchanged.

## Reading guide — Designing Data-Intensive Applications

Use your copy of DDIA as the conceptual textbook throughout development. Chapter numbers below refer to the first edition; if you have a later edition, locate the corresponding topics by title or index rather than relying on numbering. Section labels may also differ. Page numbers are intentionally omitted because the edition and printing are unknown.

For each phase: read the assigned sections, write a short design note in your own words, draw or update the relevant Excalidraw diagram, implement the mechanism, then run the exit tests. Revisit sections when a test exposes a misunderstanding. DDIA is not a complete Raft specification; use the original Raft paper for protocol rules.

| Phase | DDIA first-edition chapters | Main reading focus |
|---|---|---|
| 0 | 1, 5, 9 | Reliability, replication, consistency contract |
| 1 | 3, 4 | Append-only storage, indexes, encoding |
| 2 | 4, 8 | RPC, network faults, timeouts |
| 3 | 5, 8, 9 | Failover, clocks, majority consensus |
| 4 | 5, 9 | Replication logs, ordering, consensus |
| 5 | 4, 7, 9 | Retries, CAS, linearizability |
| 6 | 3, 5 | Compaction, follower recovery |
| 7 | 8, 9 | Failure models, safety, history checking |
| 8 | 1, 3 | Load, latency, operability |

## 0. Scope and correctness contract

**Initial scope:** static 3-node cluster, single Raft group, byte-string keys and values, `PUT`, `GET`, `DELETE`, and compare-and-swap (CAS). Leader-coordinated writes and linearizable reads; follower reads are disabled initially. Single-node mode is implemented first.

**Not in initial scope:** sharding, transactions across keys, dynamic membership, TLS/authentication, LSM tree, TTL, geo-replication, Kubernetes deployment.

**Failure model:** crash-stop/restart, delayed/dropped/duplicated RPCs, partitions, reordered delivery between connections, disk errors and torn writes. No Byzantine faults. Safety must hold under partitions; progress requires a reachable majority and eventual network/timing stability. Durability assumes correctly implemented fsync and honest underlying storage.

**Acknowledgement contract:** a write succeeds only after its entry is durably replicated to a majority, committed under Raft's current-term rule, and applied to the leader's deterministic state machine. Client timeouts are ambiguous: the operation may have committed; use stable client/request IDs and persisted deduplication state for retries.

**Linearizable read contract:** no local leader-only read without confirming leadership through a quorum (ReadIndex-style mechanism) and waiting until the required committed index has been applied. A committed current-term entry establishes the leader's initial authority. Alternatively, initially implement reads as logged no-op/read-barrier entries (slower, simpler), and document the choice.

### Architecture deliverables
- [x] `docs/architecture.md`: components, request flows, ownership boundaries, consistency and durability contracts.
- [x] `docs/failure-model.md`: assumptions, failure matrix, safety versus liveness.
- [x] `docs/raft-invariants.md`: planned election safety, log matching, leader completeness and state-machine safety.
- [x] `docs/storage-format.md`: binary formats, versions, byte order, checksum coverage, synchronization and recovery rules.
- [x] `docs/hld.excalidraw`: maintained editable high-level design; original root starter preserved.
- [x] Sequence views exist for write, planned leader failover and planned snapshot recovery.

These checkboxes record artifact presence, not milestone exit, an Excalidraw application round-trip, or implementation of the planned replicated flows. Human design review and Phase 0/Phase 1 closure were approved on 2026-11-29.

## 1. High-level design (HLD)

```text
Client / CLI
   |
   v
Client API / leader routing
   |
   v
Raft node (single-owner event loop)
   |-- election / term / votes
   |-- replicated log / commit index / apply index
   |-- RPC transport <----> peer Raft nodes
   |-- persistent Raft log + term/vote state
   v
Deterministic KV state machine
   |-- map-based index
   |-- request deduplication
   |-- snapshot / restore
   v
Local durable storage (WAL, snapshot files)
```

**Per-node responsibilities:** protocol framing; transport; Raft state transitions; durable Raft metadata/log; deterministic command application; snapshot management; metrics. Raft receives opaque commands and must not import the KV implementation. Transport must be replaceable by an in-memory simulated network.

**Critical write path:** client PUT -> leader proposal -> append+sync locally -> AppendEntries to followers -> followers append+sync before success response -> majority acknowledgement -> current-term commit advancement -> ordered apply -> client success. Followers learn updated commit index from later AppendEntries. Uncommitted entries must not be exposed as committed.

**Critical read path:** client GET -> route to leader -> confirm leader's quorum authority / read barrier -> wait for applied index >= read index -> read KV state -> respond. No stale reads from isolated old leaders.

**Crash recovery:** validate durable term/vote/log and snapshot; restore snapshot including applied index and deduplication state; replay only the appropriate committed state according to persisted snapshot and Raft recovery rules. Do not assume a volatile commit index survives restart; re-establish commit knowledge through the protocol. Never apply an uncommitted suffix.

## 2. Repository layout

```text
go-kvdb/
├── cmd/
│   ├── kvdbd/main.go
│   └── kvctl/main.go
├── internal/
│   ├── config/
│   ├── protocol/          # versioned encoding and message types
│   ├── transport/         # TCP RPC; replaceable simulation transport
│   ├── storage/
│   │   ├── wal/           # records, segments, checksums, fsync, replay
│   │   └── snapshot/      # atomic publish, install, restore
│   ├── kv/                # deterministic commands, CAS, dedup
│   ├── raft/              # pure transitions + persistent/volatile state
│   ├── server/            # client API and leader routing
│   ├── client/
│   └── observability/
├── tests/
│   ├── integration/
│   ├── simulation/
│   └── chaos/
├── docs/
│   ├── architecture.md
│   ├── hld.excalidraw
│   ├── failure-model.md
│   ├── raft-invariants.md
│   └── storage-format.md
├── go.mod
├── Makefile
└── README.md
```

## 3. Phase 0 — Specify before coding

**DDIA reading (first edition):** Chapter 1, *Reliable, Scalable, and Maintainable Applications* (Reliability; Scalability; Maintainability); Chapter 5, *Replication* (Leaders and Followers); Chapter 9, *Consistency and Consensus* (Consistency Guarantees; Linearizability).

**Reading outcome:** distinguish durability, availability, consistency, safety and liveness. Write the failure model and acknowledgement contract in your own words. Explain why a majority partition can progress but a minority cannot safely accept writes.

**Build:** define API request/response types; node identity and fixed membership; command semantics; record sizes and limits; durability contract; leader routing and retry semantics; failure assumptions.

**Hard questions:** missing versus empty value? CAS on missing key? duplicate request handling after restart? what does timeout mean? how is stale leader prevented from serving reads? what must be persisted before an RPC reply?

**Exit:** explain every acknowledgement and crash boundary; write invariants as executable assertions where possible.

## 4. Phase 1 — Durable local storage

**DDIA reading (first edition):** Chapter 3, *Storage and Retrieval* (Data Structures That Power Your Database; Hash Indexes; SSTables and LSM-Trees; B-Trees; Comparing B-Trees and LSM-Trees). Prioritize Hash Indexes; skim the other structures for context. Chapter 4, *Encoding and Evolution* (Formats for Encoding Data), for binary format design.

**Reading outcome:** explain append-only storage, in-memory indexes, segment merging, recovery and write amplification. Draw the WAL record and crash boundaries before coding. DDIA is conceptual: consult Go file APIs and OS durability documentation for exact sync and rename behavior.

**Build:** append-only WAL with explicit record version, length, checksum, type, sequence/index, payload; file synchronization; recovery scanning; bounded allocations; segment rollover; safe truncation; deterministic in-memory KV and session state with retained canonical command/result bytes.

**Snapshot scope decision (approved 2026-11-29):** Full KV/session-state serialization, export and restore belong to Phase 6, together with the snapshot format and publication protocol. They are not Phase 1 deliverables. Command/result codecs and retained deduplication state do not constitute a complete-state snapshot API. Standalone V1 still permits no WAL prefix deletion or snapshot-based recovery.

**Design details:** use the approved byte order and CRC coverage in `docs/storage-format.md`; distinguish incomplete final record from corruption; define durable metadata updates; follow Linux V1 no-overwrite hard-link publication with file and directory synchronization in `docs/recovery.md`; never acknowledge on failed sync. Other platforms require separately established publication guarantees. For Raft, entries also need index and term, and term/vote metadata must be durable before relevant replies.

**Tests:** restart after thousands of writes; truncate every possible byte offset in a test record; flip checksum bytes; inject short writes and sync failures; verify no false successful acknowledgement.

**Exit:** all acknowledged durable writes survive recovery; valid writes that reached disk before an interrupted acknowledgement may also survive. In Raft mode, durable but uncommitted entries must not be applied until committed.

**Exit review ? closed by human approval on 2026-11-29:**

- [x] Human confirmed Phase 1 DDIA reading completion; Phase 0 completion was already recorded on 2026-11-25.
- [x] Persisted restart workload with thousands of acknowledged operations verifies values and retained retry results; human reports WSL ordinary/race runs passing.
- [x] Server-level subprocess crash after successful storage synchronization and before application/response verifies exact retry after restart; human reports passing tests.
- [x] Owned-buffer lifetime peaks, reservation counts and checkpoint Go heap samples recorded for replacement, recovery and outstanding responses; supplied ordinary/race output passes. See [measurements](docs/verification.md#resource-measurement-results). Heap samples are not continuous peaks or a total process-memory guarantee.
- [x] Human approved the final contract/HLD review and closure of Phase 0 and Phase 1 on 2026-11-29.

The identified technical exit checks now have human-reported or supplied passing evidence. The human approved milestone closure on 2026-11-29. These finite workloads do not prove every historical state is recoverable or that resource defaults suffice for all histories. Physical power-loss durability remains unverified under the documented storage assumptions.

## 5. Phase 2 — TCP transport and RPC protocol

**DDIA reading (first edition):** Chapter 4, *Encoding and Evolution* (Formats for Encoding Data; Modes of Dataflow; Dataflow Through Services: REST and RPC); Chapter 8, *The Trouble with Distributed Systems* (Unreliable Networks; Detecting Faults; Timeouts and Unbounded Delays).

**Reading outcome:** explain why a timeout cannot distinguish a failed request from a lost response, and why retries may duplicate effects. Define framing, versioning, size limits and retry semantics. Use Go net and io documentation for TCP byte-stream mechanics.

**Build:** versioned length-prefixed binary messages; request IDs; sender and recipient identity; RPC type; max frame size; partial read/write loops; connection lifecycle; timeouts; backoff; cancellation; response matching.

**Tests:** fragmented frames, coalesced frames, malformed lengths, unknown versions, slow peers, reconnects, duplicate/delayed replies, shutdown while requests are in flight.

**Exit:** multiple real processes communicate reliably and a fake transport can inject faults without changing Raft code.

## 6. Phase 3 — Raft elections

**DDIA reading (first edition):** Chapter 5, *Replication* (Leaders and Followers; Handling Node Outages); Chapter 8, *The Trouble with Distributed Systems* (Unreliable Clocks; Knowledge, Truth, and Lies; The Truth Is Defined by the Majority); Chapter 9, *Consistency and Consensus* (Fault-Tolerant Consensus; Consensus Algorithms and Total Order Broadcast).

**Reading outcome:** explain why a timeout is suspicion rather than proof of failure, why majority intersection matters, and why a stale candidate must not win. Then read Raft paper sections 5.1, 5.2 and 5.4 before implementing elections; use Figure 2 as the protocol specification.

**Build:** follower/candidate/leader roles; randomized election timeouts; heartbeat scheduling; `RequestVote`; persistent `currentTerm` and `votedFor`; log freshness check; higher-term step-down; single-owner event loop with injected clock.

**Tests:** simultaneous candidates, split vote, leader failure, stale candidates, network partitions, restarted voter, delayed higher-term messages.

**Exit:** at most one leader per term, and a stable majority eventually elects a leader. Test the invariant, not only a happy-path demo.

## 7. Phase 4 — Replicated log and commit

**DDIA reading (first edition):** Chapter 5, *Replication* (Synchronous Versus Asynchronous Replication; Handling Node Outages; Implementation of Replication Logs); Chapter 9, *Consistency and Consensus* (Ordering Guarantees; Total Order Broadcast; Fault-Tolerant Consensus).

**Reading outcome:** distinguish replication from commitment and total-order broadcast from ordinary messaging. Explain how divergent logs are repaired without losing committed entries. Read Raft paper sections 5.3–5.5, especially the current-term commitment rule and Figure 8. Construct a counterexample to committing an older-term entry by replica count alone.

**Build:** `AppendEntries`; previous-index/term matching; rejection and conflict backtracking; suffix truncation of conflicting uncommitted entries; `nextIndex` and `matchIndex`; majority commit with current-term restriction; in-order application; leader no-op entry on election as needed.

**Tests:** divergent suffixes, follower restart, leader change, dropped and reordered messages, duplicate RPCs, old-term entries, concurrent proposals.

**Exit:** committed logs agree and no committed entry is overwritten; followers converge after connectivity is restored.

## 8. Phase 5 — Client API and linearizable KV operations

**DDIA reading (first edition):** Chapter 9, *Consistency and Consensus* (Linearizability; What Makes a System Linearizable?; Relying on Linearizability; The Cost of Linearizability); Chapter 7, *Transactions* (Weak Isolation Levels; Preventing Lost Updates); Chapter 4, *Encoding and Evolution* (Dataflow Through Services: REST and RPC).

**Reading outcome:** distinguish linearizability from serializability and eventual consistency. Draw concurrent GET/CAS histories, including an isolated old leader and an ambiguous retry. Read Raft paper section 8 for client interaction, duplicate suppression and safe reads. Define the deduplication retention policy explicitly.

**Build:** `PUT`, `GET`, `DELETE`, CAS; leader discovery/redirection; proposal result correlation; request IDs; durable deduplication table in replicated state machine; linearizable read barrier (start with logged barrier if necessary; later optimize to ReadIndex).

**Tests:** concurrent clients, retry after ambiguous timeout, stale leader reads, leader crash after majority commit but before reply, CAS races, missing/empty values. Validate histories with a linearizability checker such as Porcupine.

**Exit:** no successful read returns stale data and acknowledged operations appear atomic in tested concurrent histories.

## 9. Phase 6 — Snapshots, compaction, recovery

**DDIA reading (first edition):** Chapter 3, *Storage and Retrieval* (Hash Indexes; SSTables and LSM-Trees), focusing on compaction and recovery; Chapter 5, *Replication* (Setting Up New Followers; Handling Node Outages).

**Reading outcome:** distinguish storage compaction from Raft log compaction. Explain how a snapshot plus subsequent committed entries reconstructs state. Read Raft paper section 7 for log compaction and InstallSnapshot. Draw crash boundaries around snapshot publication and log deletion.

**Build:** versioned serialization, export and restore of complete KV state plus session deduplication metadata at an applied index; include last included index/term; snapshot checksum and crash-safe durable publication; safe WAL prefix deletion; `InstallSnapshot` with chunking/checksums if needed; restore and catch-up logic. Full state serialization was explicitly deferred here from the Phase 1 wording on 2026-11-29.

**Tests:** crash during snapshot creation/publication; snapshot corruption; slow follower behind compacted prefix; repeated restarts; snapshot install interrupted and retried.

**Exit:** cluster remains correct with bounded log growth and a lagging follower can recover from a snapshot.

## 10. Phase 7 — Deterministic fault simulator

**DDIA reading (first edition):** Chapter 8, *The Trouble with Distributed Systems* (Faults and Partial Failures; Unreliable Networks; Unreliable Clocks; Knowledge, Truth, and Lies; System Model and Reality); Chapter 9, *Consistency and Consensus* (Linearizability; Fault-Tolerant Consensus).

**Reading outcome:** convert each failure assumption into a simulator event and each safety property into an assertion. Distinguish safety violations from temporary lack of progress. Read Raft paper section 5.6 and review Jepsen histories and Porcupine documentation. Introduce the fake clock and transport during earlier phases; this phase expands the simulator rather than starting it from zero.

**Build:** virtual clock, event queue, seeded scheduler, fake network, fake persistent disk, crash/restart events, partitions, message drops/delays/duplicates, disk errors, invariant checker and replayable traces.

**Safety assertions:** election safety; log matching; leader completeness; state machine safety; monotonic commit/applied indices within an uninterrupted process lifetime; no applied uncommitted entries; no acknowledged-write loss under modeled durable storage.

**Exit:** thousands of repeatable randomized runs, with minimized/replayable failure traces. Do not confuse passing tests with formal proof.

## 11. Phase 8 — Operations and benchmarking

**DDIA reading (first edition):** Chapter 1, *Reliable, Scalable, and Maintainable Applications* (Describing Load; Describing Performance; Approaches for Coping with Load; Operability); Chapter 3, *Storage and Retrieval* (Comparing B-Trees and LSM-Trees), for storage trade-offs.

**Reading outcome:** define workload parameters, latency percentiles, throughput, bottlenecks and recovery measurements. Explain why averages hide tail latency and why replication and fsync affect performance. Establish a reproducible baseline before optimizing.

**Build:** structured logs with node/term/index; metrics for elections, proposals, commit latency, fsync, replication lag, snapshot size, queue depth; profiling; graceful shutdown; CLI and local 3-node runner.

**Benchmark:** single node versus three nodes; different key/value sizes; p50/p95/p99 latency; read/write mixes; throughput under slow followers; restart and recovery times. Document hardware, sync policy and workload to make results reproducible.

**Exit:** observable, testable, reproducible demo with published trade-offs and known limitations.

## 12. Optional extensions (only after correctness)

**DDIA reading for extensions (first edition):** Chapter 3 for B+ trees and LSM trees; Chapter 6, *Partitioning*, for sharding, rebalancing and request routing; Chapter 7, *Transactions*, for isolation and multi-key transactions; Chapter 9 for distributed transactions and consensus. For watches, consult Chapter 11, *Stream Processing*, particularly databases and streams. For dynamic Raft membership, use Raft paper section 6 rather than DDIA alone.

- [ ] Pre-vote and check-quorum.
- [ ] ReadIndex optimization for reads.
- [ ] B+ tree or LSM-tree local storage engine.
- [ ] Dynamic membership via joint consensus.
- [ ] TLS, authentication, quotas, rate limits.
- [ ] Multi-Raft sharding and rebalancing.
- [ ] Watch API and revision tracking.
- [ ] Multi-key transactions with a carefully specified model.

## 13. HLD drawing plan in Excalidraw

Open `docs/hld.excalidraw` in [Excalidraw](https://excalidraw.com/) using **Open** from the menu. Keep it as an editable source of truth.

**Canvas A — System context:** Client/CLI -> API/leader routing -> 3-node Raft cluster; indicate client writes go through leader and followers receive replication.

**Canvas B — Node internals:** TCP transport -> Raft event loop -> durable Raft log/term/vote -> committed-entry apply -> KV state machine -> snapshots. Show transport and persistence interfaces explicitly.

**Canvas C — Write sequence:** Client, leader, follower A, follower B; label append+fsync, majority, commit, apply, reply. Show failure points.

**Canvas D — Failover:** old leader crash, election timeout, RequestVote, majority vote, new leader no-op, follower catch-up.

**Canvas E — Recovery:** snapshot restore, durable Raft log replay, leader synchronization, committed apply, catch-up.

**Drawing conventions:** solid arrows for request/data paths, dashed arrows for replication/async paths; label durability boundaries; annotate `term`, `index`, `commitIndex`, `lastApplied`; do not draw a shared disk because each node owns local storage.

## 14. Learning references

1. [Raft paper — Ongaro & Ousterhout](https://raft.github.io/raft.pdf) — consensus safety, elections, log replication.
2. [Raft site](https://raft.github.io/) — visualizations and related material.
3. [MIT 6.5840 Distributed Systems](https://pdos.csail.mit.edu/6.824/) — labs and testing philosophy; do not copy implementations.
4. [etcd Raft](https://github.com/etcd-io/raft) — compare architecture after your own implementation.
5. [Porcupine](https://github.com/anishathalye/porcupine) — linearizability checking.
6. [Jepsen analyses](https://jepsen.io/analyses) — real-world distributed correctness failures.
7. *Designing Data-Intensive Applications* — primary conceptual textbook; follow the phase-specific reading assignments above.
8. *Database Internals* — Alex Petrov — WAL, indexes, snapshots and storage engines.
9. [Go os.File.Sync](https://pkg.go.dev/os#File.Sync) and [Go net](https://pkg.go.dev/net) — local persistence and transport APIs.

## 15. First task checklist

- [x] Write `docs/failure-model.md` and `docs/storage-format.md`.
- [x] Define the WAL binary record layout with explicit checksum coverage.
- [x] Decide when a write becomes durable and how sync errors propagate.
- [x] Implement standalone WAL append, read and recovery independently of Raft.
- [x] Add bounded-record truncation and checksum-failure tests; human reports passing checks.
- [x] Build the deterministic KV state machine and private replay path.
- [x] Refresh the editable HLD to distinguish implemented standalone source from planned replication.

This initial-task checklist does not replace the open Phase 1 exit review above.

**Rule:** you write the code end-to-end. Use references to understand each mechanism; use tests and design reviews to challenge your implementation. Do not move to consensus until local crash recovery is credible.
