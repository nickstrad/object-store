# Sagas

[Optimistic Concurrency Control](05-optimistic-concurrency-control.md) handles single-key metadata with conditional writes and last-writer-wins (LWW) reconciliation. Moving a bucket between regions takes more than one write: the cluster must claim space at the target, copy objects, check a Merkle root, flip the routing pointer, and retire the source. Distributed locks across a bulk copy stall writers and fail under crashes or partitions.

A **saga** replaces two-phase commit with local steps, each paired with a compensating action that semantically undoes it. Every step commits locally. If a step fails before the point of no return, the coordinator runs those compensations in reverse order. Two rules let a saga survive crashes and lost replies:

1. **The pivot step.** One step divides the workflow. Steps before the pivot are compensable: a permanent refusal or exhausted retries cause the coordinator to abort and roll back. Once the pivot may have applied, rolling back is unsafe, so the coordinator only rolls forward.
2. **Intent-before-action logging and idempotency keys.** Before calling a step, the coordinator durably appends an intent record. After a crash, recovery retries any open intent under the same idempotency key rather than guessing whether the remote store acted.

## How sagas map to this repository

Two packages implement this layer. [`internal/saga`](../../internal/saga/engine.go) contains the engine, append-only checksummed log, pure recovery state machine, retry policy, wire error codes, and five-step bucket-migration workflow. [`internal/saga/sagasim`](../../internal/saga/sagasim/cluster.go) builds a model cluster under deterministic simulation testing ([Deterministic Simulation Testing](01-deterministic-simulation.md)), including an exported failure-point matrix runner and chaos drivers.

```mermaid
graph TD
  BEGIN[Log begin] --> PRE[Pre-pivot steps]
  PRE -->|ok| PIV[Pivot step]
  PRE -->|abort| ABORT[Log abort]
  PIV -->|ErrPermanent| ABORT
  PIV -->|ok| POST[Post-pivot steps]
  POST -->|ok| DONE[End: Completed]
  ABORT --> COMP[Compensate reverse]
  COMP -->|ok| ROLL[End: Compensated]
```

<!-- draw-visual: diagrams/06-saga-lifecycle.mmd -->
```text
┌────────────────┐
│   Log begin    │
└────────┬───────┘
         ▼
┌────────────────┐
│Pre-pivot steps ├──────────abort──────────┐
└────────┬───────┘                         │
         │                                 │
        ok                                 │
         ▼                                 ▼
┌────────────────┐               ┌──────────────────┐
│   Pivot step   ├─ErrPermanent─►│    Log abort     │
└────────┬───────┘               └─────────┬────────┘
         │                                 │
        ok                                 │
         ▼                                 ▼
┌────────────────┐               ┌──────────────────┐
│Post-pivot steps│               │Compensate reverse│
└────────┬───────┘               └─────────┬────────┘
         │                                 │
        ok                                ok
         ▼                                 ▼
┌────────────────┐               ┌──────────────────┐
│ End: Completed │               │ End: Compensated │
└────────────────┘               └──────────────────┘
```

The engine retries retryable errors at the pivot, any error after the pivot, and any compensation error on backoff timers until they succeed.

### Log format and crash recovery

Each saga appends records to `<prefix><id>` (default `saga/<id>`) on `env.Disk` ([`log.go`](../../internal/saga/log.go)). Every record carries a 13-byte header — magic `0xA5`, big-endian `uint32` payload length, header CRC-32C, and payload CRC-32C — followed by a varint payload up to `MaxRecord` (1 MiB). Seven record kinds trace the lifecycle: `begin`, `intent`, `done`, `abort`, `comp-intent`, `comp-done`, and `end`.

`DecodeLog` separates torn appends from corruption. A strict frame prefix (< 9 bytes after `0xA5`, or a valid header with an incomplete payload) counts as a **torn tail**; `DecodeLog` returns the complete records before it, the valid offset, and `nil`. Any other defect — bad magic, bad checksum, zero or oversized length, trailing bytes, out-of-range fields, or non-canonical encoding — returns `ErrLogCorrupt`. A full frame with a bad checksum is always corruption.

`Resume` ([`resume.go`](../../internal/saga/resume.go)) is a pure state machine shared by live execution and crash recovery: in-memory state *is* a `Snapshot` advanced by `apply`. Before writing a record, the engine applies it to a copy of the snapshot so illegal transitions fail before touching disk. It then appends the record, runs any test hook, calls `Sync`, and adopts the updated snapshot.

On restart, `Engine.Recover` scans the prefix and handles each log according to its state:

- **Unreadable logs (`env.ErrIO`):** the engine retries reading them on backoff, and `Status` returns `ErrSagaNotFound` in the meantime.
- **Corrupt logs or unknown definitions:** the engine leaves the file untouched and marks the saga broken.
- **Zero-record logs:** the engine deletes the file.
- **Torn tails:** the engine truncates the partial tail and syncs the file *before* any new append so trailing garbage cannot become a corrupt middle record.

### Engine, retry policy, and errors

`Engine` ([`engine.go`](../../internal/saga/engine.go)) is single-threaded over `env.Clock`, `env.Rand`, and `env.Disk`. Its callback-style `Do` and `Compensate` functions take `Call{Key{Saga, Step}, Attempt, Begun, Input, Outputs}` with cloned slices. Logging `intent` or `comp-intent` before every call keeps attempt counts durable across crashes. A token-guarded `StepTimeout` timer turns silent steps into retryable `env.ErrTimeout` errors and drops late or duplicate callbacks.

`Policy.Backoff` ([`policy.go`](../../internal/saga/policy.go)) doubles `BaseDelay` up to `MaxDelay` with overflow-safe integer jitter in `[0, d * JitterPPM / 1_000_000]` drawn from `env.Rand`:

- **Before the pivot:** retryable errors retry up to `MaxAttempts`, then abort; `ErrPermanent` aborts immediately. Compensation starts at the failing step because it may have half-acted.
- **At the pivot:** retryable errors retry without bound. Only `ErrPermanent` aborts, compensating from `pivot - 1` because a refusal did not apply.
- **After the pivot and during compensation:** every error, including `ErrPermanent`, retries without bound, and compensations run in reverse order.

[`errors.go`](../../internal/saga/errors.go) defines `ErrPermanent`, `ErrSagaNotFound`, `ErrLogCorrupt`, and `*StepError`, and exposes wire codes via `saga.Codes()` (`CodePermanent` = 144, `CodeSagaNotFound` = 145, `CodeLogCorrupt` = 146).

### The bucket-migration workflow

[`migration.go`](../../internal/saga/migration.go) defines `bucket-migration` — five steps, with step 3 as the pivot — behind five narrow interfaces (`Allocator`, `Copier`, `Verifier`, `Router`, `Retirer`, combined as `MigrationOps`). It imports nothing from [SWIM Gossip Membership](02-swim-gossip.md), [Reed-Solomon Erasure Coding](03-reed-solomon-erasure-coding.md), [Merkle-Tree Anti-Entropy](04-merkle-anti-entropy.md), or [Optimistic Concurrency Control](05-optimistic-concurrency-control.md). [The Object Store and Sync Engine](07-object-store-and-sync-engine.md) wires them together.

```mermaid
graph TD
  S0[0. allocate: Claim] --> S1[1. copy: Copy]
  S1 --> S2[2. verify: Root]
  S2 --> S3[3. flip: Pivot LWW ptr]
  S3 --> S4[4. delete-source: Pointer]
  S4 -->|ptr == To| WIN[Seal, catch-up, Retire, Promote]
  S4 -->|ptr != To| LOSE[Discard, Unclaim: superseded]
```

<!-- draw-visual: diagrams/06-migration-flow.mmd -->
```text
┌───────────────────────────────┐
│       0. allocate: Claim      │
└───────────────┬───────────────┘
                ▼
┌───────────────────────────────┐
│         1. copy: Copy         │
└───────────────┬───────────────┘
                ▼
┌───────────────────────────────┐
│        2. verify: Root        │
└───────────────┬───────────────┘
                ▼
┌───────────────────────────────┐
│     3. flip: Pivot LWW ptr    │
└───────────────┬───────────────┘
                ▼
┌───────────────────────────────┐
│   4. delete-source: Pointer   │
└───────────────┬───────────────┘
                │
                ├──────────────────────────────────┐
                │                                  │
            ptr == To                          ptr != To
                │                                  │
                ▼                                  ▼
┌───────────────────────────────┐   ┌────────────────────────────┐
│Seal, catch-up, Retire, Promote│   │Discard, Unclaim: superseded│
└───────────────────────────────┘   └────────────────────────────┘
```

| # | Step | Forward (`Do`) | Compensate |
|---|---|---|---|
| 0 | `allocate` | `Claim`: register at source, claim target | `Unclaim`: release target, deregister at source |
| 1 | `copy` | `Copy` source to target; output is copied root | `Discard` staged objects at target |
| 2 | `verify` | `Root(to)` must equal step 1's root, else `ErrRootMismatch` | no-op |
| 3 | `flip` (pivot) | `Flip` pointer replicas to `To` with `(Begun, Saga)` | none |
| 4 | `delete-source` | Read merged `Pointer`; finish `moved` or `superseded` | none |

Two invariants govern step 4:

- **Retire before promote.** When `Pointer == To`, the winner calls `Seal` on the source (if this saga has already retired the source, it jumps straight to `Promote`), runs a catch-up `Copy`, checks that `Root(from) == Root(to)`, calls `Retire`, and only then calls `Promote`. Promoting first loses acknowledged writes: a crash before `Retire` lets the retried catch-up copy overwrite the live target with the sealed source.
- **Duel resolution.** Each migration registers at the source during `allocate`, and `Seal` refuses with a retryable busy error while another saga is registered. Across a partition, LWW pointer replicas converge to one target after heal. The loser reads `Pointer != To`, runs `Discard` and `Unclaim` (deregistering itself), and exits `superseded`. Once the loser deregisters, the winner seals the source, catches up, retires the source, and promotes the target, exiting `moved`.

### Design choices and what each costs

- **One append-only log per saga, no compaction.** This keeps encoding, truncation, and offline inspection simple. *Cost:* terminal logs stay on disk, and perpetual post-pivot or compensation retries grow the log by ~20 bytes per attempt up to the `2^31 - 1` cap.
- **Coordinator-local log without replication.** This avoids consensus inside the engine. *Cost:* permanent loss of a coordinator strands its saga and blocks competing seals on the source.
- **Caller-owned idempotency and copy fencing.** The engine supplies `Key{Saga, Step}`, not once-only remote effects. *Cost:* step 4 calls `Discard`, `Unclaim`, `Copy`, and `Root` with `Step: 4`, so ownership, claim, registration, discard, seal, and retire checks must key on `Call.Key.Saga` alone. Meanwhile, `Copy` caches must key on the full `Call.Key` so a catch-up copy never returns step 1's cached result. Relayed copies also need a generation fence so late replies cannot land after compensation.
- **Single-threaded callbacks on `internal/env`.** This matches [Deterministic Simulation Testing](01-deterministic-simulation.md) with no locks or goroutines. *Cost:* steps and `MigrationOps` cannot block.

### Testing on the simulator

[`internal/saga/sagasim`](../../internal/saga/sagasim/cluster.go) models `Store` nodes (one per region, persisting buckets and LWW pointers via [`codec.go`](../../internal/saga/sagasim/codec.go)), a `Coordinator` hosting `saga.Engine`, and a `Client`. Releasing a claim without calling `Discard` leaves visible orphans, `opCopy` carries a per-bucket generation fence, and `sagasim/one-live-location` runs every 20 events.

Four suites drive the model:

- **78-cell failure-point matrix** ([`matrix.go`](../../internal/saga/sagasim/matrix.go)). Six failure kinds (`fail-before-action`, `fail-after-action`, `fail-mid-compensation`, `crash-before-action`, `crash-after-action`, `crash-mid-compensation`) cross the five steps, with mid-compensation restricted to steps 0–2. Each combination runs untorn and torn (`CrashTorn`), and crash cells also run under a second torn crash during recovery (`double`). `sagasim.Run` injects faults via a step wrapper and `Config.Hook`, asserts that each fault fired, checks that nothing runs after a durable `end`, and verifies `CheckMoved` or `CheckCompensated`. Because `Harness` and `Cluster` schedule relative to `s.Now()`, [The Object Store and Sync Engine](07-object-store-and-sync-engine.md) reuses all 78 cells on real components.
- **Nemesis chaos (`NemesisRun`).** Chained `a -> b -> c -> a` migrations run beside 24 writes across three 4 s chaos phases and 2 s heals (`MinLive: 3`, `MaxDamagedDisks: 1`).
- **Dueling migrations (`DuelRun`).** Two coordinators race to move `bk` from `a` to `b` and `c` across a 2–6 s partition (`{c1, b} | {c2, c}`) with ≤300 ms stagger.
- **Skipped-compensation canary (`TestCanarySkippedCompensation`).** Skipping step 0 or step 1's compensation while logging `comp-done` fails `ErrCheck`, whereas skipping step 2's no-op passes.

## Key pieces in code

Header and payload CRC-32C checksums in [`internal/saga/log.go`](../../internal/saga/log.go) separate torn tails from corruption:

```go
func AppendRecord(dst []byte, r Record) ([]byte, error) {
	if err := validRecord(r); err != nil {
		return dst, fmt.Errorf("saga: encode %s: %w: %w", r.Kind, err, env.ErrInvalidArgument)
	}
	payload := appendPayload(nil, r)
	if len(payload) > MaxRecord {
		return dst, fmt.Errorf("saga: encode %s: %d bytes over %d: %w", r.Kind, len(payload), MaxRecord, env.ErrTooLarge)
	}
	var h [headerSize]byte
	h[0] = frameMagic
	binary.BigEndian.PutUint32(h[1:5], uint32(len(payload)))
	binary.BigEndian.PutUint32(h[5:9], crc32.Checksum(h[:5], castagnoli))
	binary.BigEndian.PutUint32(h[9:13], crc32.Checksum(payload, castagnoli))
	dst = append(dst, h[:]...)
	return append(dst, payload...), nil
}
```

Live execution and recovery share `Snapshot.plan` in [`internal/saga/resume.go`](../../internal/saga/resume.go); exhausted attempts abort only before the pivot:

```go
func (s *Snapshot) plan(sh shape) {
	s.Next, s.End = ActNone, 0
	switch s.State {
	case StateRunning:
		switch {
		case s.Step == sh.steps:
			s.Next, s.End = ActEnd, StateCompleted
		case s.Step < sh.pivot && s.Attempt >= sh.maxAttempts:
			s.Next = ActAbort
		default:
			s.Next = ActDo
		}
	case StateCompensating:
		if s.Step < 0 {
			s.Next, s.End = ActEnd, StateCompensated
		} else {
			s.Next = ActCompensate
		}
	}
}
```

`Engine.startDo` in [`internal/saga/engine.go`](../../internal/saga/engine.go) syncs `RecIntent` before invoking `Do` and guards the callback with a timeout token:

```go
func (g *Engine) startDo(r *run) {
	step, attempt := r.snap.Step, r.snap.Attempt+1
	// Persist intent before invoking Do so a crash leaves an unknown outcome that retries.
	if !g.log(r, Record{Kind: RecIntent, Step: step, Attempt: attempt}) {
		return
	}
	g.stats[r.def][step].Attempts++
	var tok uint64
	tok = g.arm(r, func() { g.onDo(r, tok, step, attempt, nil, timeoutErr(g.cfg.Policy)) })
	c := g.call(r, step, attempt)
	g.defs[r.def].Steps[step].Do(c, func(out []byte, err error) { g.onDo(r, tok, step, attempt, out, err) })
}
```

`Cell.Want` in [`internal/saga/sagasim/matrix.go`](../../internal/saga/sagasim/matrix.go) encodes the pivot boundary: lost replies (`FailAfterAction`) before the pivot compensate; at or after the pivot they complete:

```go
func (c Cell) Want() saga.State {
	switch {
	case c.Kind.midComp():
		return saga.StateCompensated
	case c.Kind == FailBeforeAction && c.Step <= saga.MigrationPivot:
		return saga.StateCompensated
	case c.Kind == FailAfterAction && c.Step < saga.MigrationPivot:
		return saga.StateCompensated
	}
	return saga.StateCompleted
}
```

## What the tests show, and what they do not

Measurements ran in the Docker development container:

- **78-cell matrix.** Three 500-seed sweeps (bases 1, 7,700,000, and 31,337,000,000) plus pinned seeds totaled 1,508 runs per cell (117,624 overall), and every run reached its expected state. A re-measured base-1 sweep (39,000 runs) exercised 24,196 partial log recoveries (449–499 out of 500 per `-torn` cell), with a worst case of 5.58 s (`copy` fail-mid-compensation torn) against `MatrixBound` = 20 s.
- **Nemesis chaos.** Across 1,508 runs starting with 8 objects, the suite ran 6,787 migrations (5,306 Completed, 1,481 Compensated; 2–9 per run) and settled within 2.85 s of the final heal (mean 0.93 s, bound 20 s), with a mean of 17.9 acknowledged writes, 0 lost, and per-step `Do` counts of 8,051 / 8,179 / 5,973 / 9,234 / 12,449. In a post-fix 500-seed sweep starting with 40 objects (ending at 41–64, mean 57.9), it ran 2,245 migrations (1,781 Completed, 464 Compensated), settled within 2.85 s (mean 0.94 s), acknowledged a mean of 17.8 writes with 0 lost, and recorded `Do` counts of 2,657 / 2,643 / 2,004 / 3,072 / 4,220.
- **Dueling migrations.** All 1,508 runs converged to one live location with agreed pointers and an empty loser target (`b` 761, `c` 747; one saga exited `moved`, the other `superseded`). In the base-1 500-seed sweep (`b` 254, `c` 246), duels finished in ≤ 3.34 s after heal (mean 1.71 s, bound 10 s).
- **Properties, fuzz, race, canary, coverage.** Three `rapid` properties (`TestPropTerminalState`, covering pre-pivot exhaustion and post-pivot `ErrPermanent`; `TestPropRecoveryIdempotent`; and `TestPropNoStepAfterTerminal`) passed 2,000 checks each in 2.4 s, and `FuzzSagaLogRecover` ran cleanly for 30 s. `go test -race` passed (`internal/saga` in 9.0 s, `sagasim` in 8.9 s), the check-suite 500-seed sweep finished in 73.5 s (`internal/saga`) and 2.4 s (`sagasim`), coverage was 95.5% (`internal/saga`) and 91.3% (`sagasim`), and `TestCanarySkippedCompensation` caught skipped `allocate` and `copy` compensations.
- **Defects fixed.** Nemesis caught promote-before-retire in ~2.6% of seeds (39/500 when reintroduced; pinned as seeds 13, 16, 26, and 53 in `testdata/seeds.txt`). Audits also fixed a 32-object codec cliff in `sagasim.Store` (enforcing `MaxObjects` = 4,096 on writes, which raised nemesis runs to 40 objects), absolute timestamps and unfired-fault checks in `sagasim.Run`, a spurious `env.ErrNotFound` during `Begin` cleanup, `Resume` accepting `RecAbort` without an open intent, aliased `Call` slices, a missing 1,024-byte cap in `MigrationInput.Validate`, and an unfenced two-hop `opCopy`.
- **Adversarial testing.** An independent 125-check-group harness — covering log decoding, transitions, all 78 matrix cells on fresh seeds, chaos, duels, the canary, wire codes, and copy fencing — held 125/125 with zero broken checks. An early interrupted run hit the 32-object cliff before that fix; the finished harness uses ≤ 32 objects, so buckets with > 32 objects are covered by `sagasim` regression tests.

### Narrowed claims

None.

### What the tests do not prove

- **Model cluster vs real components.** `sagasim.Store` serializes each region's source registration and sealing in a single node. [The Object Store and Sync Engine](07-object-store-and-sync-engine.md) runs the same 78-cell matrix on real SWIM membership, erasure-coded storage, Merkle anti-entropy, and OCC metadata across a 500-seed sweep (577 runs total: all 78 cells on base and pinned seeds, with the rest spread across cells). All 577 reached their expected state, taking a p50 of 11.4 s and a max of 18.9 s from begin to terminal against the 20 s bound. That chapter also runs 500-seed live-traffic migrations with non-coordinator PUT, overwrite, and DELETE traffic (p50 45 acknowledged writes, 12 during migration, max 27.6 s) and duels (max 19.9 s). A full 78 × 500 real-component sweep remains unrun.
- **Permanent coordinator loss.** A dead coordinator's `saga/<id>` log stays readable offline via `saga.DecodeLog` and `saga.Resume`, but no other node takes over. Any held source registration blocks competing seals (`ErrBusy` forever).
- **Log corruption and disk wipes.** Corruption returns `ErrLogCorrupt` and leaves the log untouched, and nemesis excludes `FaultBitRot`, `FaultWipeDisk`, and `FaultWipeRejoin`.
- **Unbounded retries and caller obligations.** Perpetual post-pivot or compensation failures keep retrying at `MaxDelay` until the `2^31 - 1` attempt cap suspends the saga. Callers must supply unique saga IDs across coordinators, respect `Key.Saga` versus full `Key` scoping in `MigrationOps`, fence relayed copies, and clean up terminal logs externally.

Next, [The Object Store and Sync Engine](07-object-store-and-sync-engine.md) assembles all five protocols into one node behind real sockets, files, and the object API.

## Go deeper in the repo

- **Engine and workflow (`internal/saga/`):** [`log.go`](../../internal/saga/log.go), [`resume.go`](../../internal/saga/resume.go), [`engine.go`](../../internal/saga/engine.go), [`policy.go`](../../internal/saga/policy.go), [`errors.go`](../../internal/saga/errors.go), [`migration.go`](../../internal/saga/migration.go).
- **Model cluster (`internal/saga/sagasim/`):** [`store.go`](../../internal/saga/sagasim/store.go), [`codec.go`](../../internal/saga/sagasim/codec.go), [`ops.go`](../../internal/saga/sagasim/ops.go), [`cluster.go`](../../internal/saga/sagasim/cluster.go), [`matrix.go`](../../internal/saga/sagasim/matrix.go), [`scenarios.go`](../../internal/saga/sagasim/scenarios.go).
- **Tests and fuzz target:** [`log_test.go`](../../internal/saga/log_test.go), [`engine_test.go`](../../internal/saga/engine_test.go), [`migration_test.go`](../../internal/saga/migration_test.go), [`prop_test.go`](../../internal/saga/prop_test.go) (`FuzzSagaLogRecover`), [`dst_test.go`](../../internal/saga/dst_test.go) (`TestMigrationFailurePointsDST`, `TestMatrixCellsCoverEveryFailurePoint`, `TestCanarySkippedCompensation`, `TestMigrationUnderNemesisDST`, `TestDuelingMigrationsDST`, [`testdata/seeds.txt`](../../internal/saga/testdata/seeds.txt)), [`repair_test.go`](../../internal/saga/repair_test.go), [`sagasim_test.go`](../../internal/saga/sagasim/sagasim_test.go), [`sagasim/repair_test.go`](../../internal/saga/sagasim/repair_test.go), [`sagasim/review2_test.go`](../../internal/saga/sagasim/review2_test.go).

```sh
docker compose run --rm dev go test ./internal/saga -run '^TestMigrationFailurePointsDST$' -seed=1 -count=1
docker compose run --rm dev go test ./internal/saga -run '^TestMigrationUnderNemesisDST$' -seed=13 -count=1
```

## Sources and further reading

- **Hector Garcia-Molina and Kenneth Salem, "Sagas" (ACM SIGMOD, 1987).** Local subtransactions paired with reverse-order compensations.
- **Jim Gray, "The Transaction Concept: Virtues and Limitations" (VLDB, 1981).** Compensating transactions when locks cannot span steps.
- **Pat Helland, "Life Beyond Distributed Transactions: an Apostate's Opinion" (CIDR, 2007).** Idempotent messages and tentative state replacing two-phase commit.
- **Brandur Leach, "Implementing Stripe-like Idempotency Keys in Postgres" (2017).** Durable intent before side effects and safe retries on lost replies.
- **Temporal Architecture Documentation (Durable Execution and Event History).** Append-only event history rebuilt by deterministic replay.

## The C4 diagrams this chapter adds

- **[Diagram 8 — Component: saga (`internal/saga`)](../../docs/c4/08-component-saga.md):** adds the Level 3 view of `internal/saga` and its six components — `Orchestrator`, `Saga log`, `Recovery`, `Bucket-migration workflow`, `Step interfaces` (`MigrationOps`), and `Model cluster (internal/saga/sagasim)` — showing how `Orchestrator` runs the workflow over `Step interfaces` (2, 6), shares the `Resume` state machine with `Recovery` (5, 12), encodes and decodes per-saga logs (3–4), and calls `Disk`, `Clock`, and `Rand` on `internal/env` (7–8), how `Model cluster` runs `MigrationOps` against the `DST harness` (13–17), and where `Node core` registers the workflow and binds `MigrationOps` (1, 9–11).
- **[Diagram 2 — Container, domain view](../../docs/c4/02-container.md)** and **[Diagram 3 — Container, runtime and environment view](../../docs/c4/03-container-runtime.md):** add the `Saga engine (internal/saga)` container, its `internal/env` dependency (Diagram 3, relationship 19), per-saga logs on `Node disk`, and its edges with `Node core` (Diagram 2, relationships 7 and 14; Diagram 3, relationship 14).
