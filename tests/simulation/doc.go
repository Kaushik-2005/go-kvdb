// Package simulation supplies a deterministic three-member fault simulator.
//
// The same production raft.Node transitions, KV Evaluate/Apply, hard-state
// codec, replicated-journal codec, snapshot body codec and chunk codec execute
// here. The server owner loop, real TCP, filesystem namespace and OS sync
// implementation do not. Passing this model is not evidence that those omitted
// components are correct or that an actual power failure preserves storage.
//
// One caller owns the cluster. Actions control time and all delivery. Ordinary
// events can be lost while persistence/snapshot work is pending; exact completion
// events bypass network admission. Every pending operation retains copied input
// and original routing until completion or crash. Disk stages enforce hard-state
// synchronization before log writes; complete unsynced writes may survive crashes.
// A torn final record never installs a partial logical entry. Complete corruption
// fails recovery closed. Snapshot selection is modeled as an atomic durable
// selector assignment after data synchronization, not Linux directory operations.
//
// Crashes discard volatile roles, commit/applied progress, staged incoming chunks
// and pending completions. Queued messages survive. Restart uses a new incarnation,
// decoded durable hard state, replayed journal and selected snapshot. Snapshot
// recovery restores only its applied prefix; suffix application waits for Raft.
//
// Safety is checked after each scheduler action, including synchronous dependent
// completion chains. Historical leaders/votes, immutable certified prefixes and
// an independent KV/session oracle outlive process instances and compaction.
// Leader completeness covers certified entries from a leader's own and earlier
// terms, including late observations of older-term commitment. An older-term
// leader need not contain entries committed by a later-term successor; delayed
// votes can make that old leadership appear after the newer term progresses.
//
// Liveness checks run only with a healthy reachable majority, prompt modeled I/O
// and fair scheduling after faults stop. Capacity exhaustion and a linearizability
// checker timeout are errors, not passing safety/liveness evidence. Client calls
// with unknown outcomes remain potentially effective through the history's
// observation boundary; they are not classified as failed writes.
//
// Config bounds actions, queued messages, retained indexes, full oracle history,
// operation count, payload sizes, disk bytes and snapshot bytes. Real KV buffers
// use resource.Budget; simulator-owned copies are separately bounded by Config.
// These are not measurements or total-RSS guarantees. The client-history checker
// accepts at most 64 attempts, 12 uncertain attempts and 1 MiB of command/result
// bytes to bound its state space. Simulated admission also counts unfinished
// attempts against that uncertainty bound; reaching it stops new client attempts,
// not consensus. A healed current-term commit still provides a progress check.
//
// Trace version 1 stores resolved actions, including election-timeout choices.
// Replay is independent of random scheduler draws. Preserve the source revision
// and Go toolchain with an artifact when comparing behavior across builds. The
// JSON decoder requires Version and Config before Actions and rejects unknown
// fields, duplicate top-level keys, trailing values and oversized histories.
// Minimize/MinimizeHistory use bounded delta reduction and preserve the original
// failure category; they do not promise a globally minimal counterexample.
// Fairness-sensitive progress failures retain their full schedule rather than
// shrinking away required service. Their explicit assertion remains replayable.
package simulation
