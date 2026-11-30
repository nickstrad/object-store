# Optimistic Concurrency Control

Earlier chapters built deterministic simulation, gossip membership, erasure-coded storage, and Merkle-tree anti-entropy. This chapter adds replicated metadata—objects, manifests, tags, ACLs, routes, and quotas—without locks. Optimistic concurrency control (OCC) uses conditional writes: a reader fetches a value along with an opaque **ETag** (version tag), and a writer sends `If-Match: <etag>` or `If-None-Match: *` (requiring the key to be absent or deleted). On a single replica that check is atomic, so when two writers present the same ETag, one wins and the other gets `ErrPreconditionFailed` without changing anything.

A precondition guards only against writes that replica has seen. Across a partition, both sides validate locally and acknowledge writes. On reconnect, **last-writer-wins (LWW)** settles conflicts: each replica keeps **one version per key**, either a live value or a tombstone. A **hybrid logical clock (HLC)** pairs physical time with a logical counter so causal successors advance; the higher HLC stamp wins, node ID breaks ties, and the SHA-256 version ID breaks any remainder. Replicas pick the same winner without coordination and converge byte for byte, creating a **discarded write** for the loser.

**An acknowledged write can be lost to a concurrent write under partition; the system guarantees convergence and a loss record, not preservation.** In the contested 500-seed sweeps below, ~27.4% of acknowledged writes ended discarded on record under multi-region chaos, and ~14.5% did under a 60 s offline region. Two roads were not taken: **CRDTs**, which add per-type merge complexity and growing removal metadata, and **sibling versions** (Dynamo/Riak), which expose co-equal values to callers expecting one value or `ErrNotFound`.

Every concurrent discard is counted and emitted (as both a log line and a callback) with crash replay from a persisted outbox, whether a node replaces a held version or rejects an incoming loser. **Version vectors** (per-writer causal counters) only classify a replacement or rejection as a causal overwrite (or old news) versus a discard; they never pick the winner.

## How optimistic concurrency control maps to this repository

Package [`internal/occ`](../../internal/occ/store.go) implements versions, hybrid logical clocks, version vectors, canonical encoding, transactions, discard recording, quota CAS, typed keys, and a push-pull replicator over `internal/env`, running under deterministic simulation testing ([Deterministic Simulation Testing](01-deterministic-simulation.md)).

### One version per key, last-writer-wins order, and hybrid logical clocks

In [`hlc.go`](../../internal/occ/hlc.go), [`version.go`](../../internal/occ/version.go), [`record.go`](../../internal/occ/record.go), and [`doc.go`](../../internal/occ/doc.go), `Doc` maps each key to one `Version` and caches sorted keys, wire bytes, and a SHA-256 digest. A `Version` holds `Dot{Actor, Counter}`, a `VersionVector` context, `Tombstone`, value bytes, an HLC `Stamp{Wall, Logical, Node}`, and a 32-byte `VersionID` (the SHA-256 of actor, counter, and a hash of context, tombstone, stamp, and value).

`Version.Compare` orders versions by `Stamp` (`Wall`, `Logical`, `Node`) and then `VersionID`. `Record.Merge` takes the maximum, which is commutative, associative, idempotent, and total. Tombstones compete identically with live values, and scalars (`SetScalar`, `SetRoute`, `SetContentType`) are unconditional puts. `ETag` is `Version.ID()`: identical across replicas, unique per write, present on tombstones (returned with `ErrNotFound` on `Get`), and zero when absent.

Local writes set context to `held.v.Clock()` and stamp to `max(HLC.Now(), successor(held.stamp))` without advancing the node's HLC to `successor`. `HLC.Observe` checks stamps in sorted key order, refusing any past `MaxClockLead` (1 h) ahead (`AheadStamps++`) without hiding others; only `(MaxInt64, MaxUint32)` returns `ErrClockExhausted`.

### Version vectors as classifier and actor epoch retirement

In [`vv.go`](../../internal/occ/vv.go), [`version.go`](../../internal/occ/version.go), and [`store.go`](../../internal/occ/store.go), an `Actor` is `(NodeID, Epoch)` and a version's event set is `downset(ctx) ∪ {dot}`. After LWW picks winner and loser, `Version.Supersedes` tests strict inclusion via a linear two-pointer `descends` scan:

```mermaid
graph TD
  CMP[LWW compare: stamp, node, ID] --> WIN[Pick winner and loser]
  WIN --> SUP[Winner Supersedes loser?]
  SUP -->|yes| CAUSAL[Causal overwrite or old news]
  SUP -->|no| GAP[Held gap in own actor dots?]
  GAP -->|yes| ROT[Retire actor epoch]
  GAP -->|no| REC[Record discard if unseen]
  ROT --> REC
```

<!-- draw-visual: diagrams/05-merge-classify.mmd -->
```text
┌────────────────────────────┐
│LWW compare: stamp, node, ID│
└──────────────┬─────────────┘
               ▼
┌────────────────────────────┐
│   Pick winner and loser    │
└──────────────┬─────────────┘
               ▼
┌────────────────────────────┐
│  Winner Supersedes loser?  │
└──────────────┬─────────────┘
               │
               ├──────────────────────────────────┐
               │                                  │
              yes                                no
               │                                  │
               ▼                                  ▼
┌────────────────────────────┐      ┌───────────────────────────┐
│Causal overwrite or old news│   yes┤Held gap in own actor dots?│
└────────────────────────────┘   │  └─────────────┬─────────────┘
                                 │                │
               ┌─────────────────┘               no
               ▼                                  ▼
┌────────────────────────────┐      ┌───────────────────────────┐
│     Retire actor epoch     ├─────►│  Record discard if unseen │
└────────────────────────────┘      └───────────────────────────┘
```

Strict inclusion means a causal overwrite (when a held version is replaced) or old news (when an incoming version is rejected), so nothing is recorded. Concurrent writes, equal event sets, or a forged winner causally below its loser all record a discard.

Plain version vectors encode contiguous downsets `1..N` per actor, which creates two hazards:

1. **Gap inflation after a discard.** If node `a` writes `(a@e, 2)`, loses it, and then writes `(a@e, 3)` and `(a@e, 4)`, `(a@e, 4)`'s context carries `a@e:3`, falsely claiming `(a@e, 2)` and silencing discards on peers holding `(a@e, 2)`. When a concurrent replacement drops a held version with `loser.clockAt(s.actor) > winner.clockAt(s.actor)`, the store retires its epoch—drawing a fresh random epoch, resetting the counter to 0, and incrementing `Rotations++`.
2. **Wiped or corrupted disk.** When `occ/state` is missing or corrupt, the store draws a fresh random epoch from `env.Rand` so post-wipe writes never impersonate pre-wipe successors. On read errors (`env.ErrIO`), the node never guesses: it stays `ErrNotReady` and retries every `LoadRetry` (100 ms).

### Transactions, crash-safe outbox, and encoding

In [`store.go`](../../internal/occ/store.go), [`doc.go`](../../internal/occ/doc.go), and [`encoding.go`](../../internal/occ/encoding.go), mutations run as snapshot-and-restore transactions (`begin`, `touch`, `end`, `rollback`). Each transaction saves touched keys, actor, counter, rotations, ahead and discard counts, HLC state, and (on the first discard) `tail`, `outbox`, and `seen`.

```mermaid
graph TD
  MUT[Apply mutation + append outbox] --> SYNC[Persist OCS2 blob to Disk]
  SYNC -->|error| ROLL[Rollback doc, clock, counters]
  SYNC -->|ok| EMIT[Emit Log + OnDiscard]
  EMIT --> DRAIN[Drain outbox: second persist]
  EMIT -->|crash before drain| REPLAY[OpenStore replays outbox]
```

<!-- draw-visual: diagrams/05-persist-outbox.mmd -->
```text
┌──────────────────────────────┐
│Apply mutation + append outbox│
└───────────────┬──────────────┘
                ▼
┌──────────────────────────────┐
│  Persist OCS2 blob to Disk   │
└───────────────┬──────────────┘
                │
                ├───────────────────────────────┐
                │                               │
              error                            ok
                │                               │
                ▼                               ▼
┌──────────────────────────────┐   ┌────────────────────────┐
│Rollback doc, clock, counters │   │  Emit Log + OnDiscard  │
└──────────────────────────────┘   └────────────┬───────────┘
                                                │
                ┌───────────────────────────────┤
                │                               │
                │                      crash before drain
                │                               │
                ▼                               ▼
┌──────────────────────────────┐   ┌────────────────────────┐
│ Drain outbox: second persist │   │OpenStore replays outbox│
└──────────────────────────────┘   └────────────────────────┘
```

Discards append to `outbox`, `tail` (64 entries), and the 16-byte-hash `seen` FIFO (256 entries) *before* `Persist` syncs `OCS2` (`"OCS2" || SHA-256(payload) || payload`). Failed persists roll back everything and emit nothing. After sync, `emit` logs `occ: lww discard key="..." loser=... loser_stamp=... loser_writer=... winner=... winner_stamp=...` and calls `OnDiscard`. Then `drain` clears the outbox in a second write, keeping up to `DiscardOutboxLen` = 1,024 emitted records if that drain fails. On restart, `OpenStore` and `Node.Start` replay undrained records (**at-least-once** across crashes, never double-counting `LWWDiscards`).

Wire documents (`OCC\x02`) require strictly increasing keys and contexts. `Decode` bounds counts by remaining bytes, rejects duplicates, stops on error, and requires `Encode(doc) == input`.

### Typed metadata, quotas, and the replicator

[`meta.go`](../../internal/occ/meta.go) defines seven length-prefixed key kinds (`KindTag`, `KindACL`, `KindQuota`, `KindObject`, `KindManifest`, `KindRoute`, `KindContentType`), read-only `Reader` accessors, and durable broadcasting writes on `*Node` (which never exposes `*Store`).

[`quota.go`](../../internal/occ/quota.go) enforces CAS on `Usage{Bytes, Objects}`: `WriteQuota` refuses unconditional writes, `UpdateQuota` retries only `ErrPreconditionFailed`, and `AddUsage` and `Reader.RecountObjects` use checked 64-bit math (`ErrUsageOverflow`). After a partition, quota `OnDiscard` drives `RecountQuota`. When recounted usage matches stored usage, `RecountQuota` re-reads the key to verify its version held—retrying if stale and skipping writes if unchanged—which settles concurrent recounts in two rounds.

[`node.go`](../../internal/occ/node.go), [`node_merge.go`](../../internal/occ/node_merge.go), [`wire.go`](../../internal/occ/wire.go), and [`errors.go`](../../internal/occ/errors.go) implement `Node` (`env.Process`). Writes broadcast single-key `msgDelta` messages (`DefaultMaxDelta` = 60,000 B) to `DefaultFanout` (2) random peers. Every `DefaultPeriod` (500 ms ±50%), `Node` sends its 32-byte `msgDigest` to a random peer from sorted, deduplicated `Membership.Peers()`. On mismatch, the peer returns its document; the caller merges it and sends `msgPush` if digests still differ. Wire codes occupy `128–143` (`occ.Codes()`), and `131` is unassigned.

### Design choices and what each costs

- **LWW with discard recording over CRDTs or siblings.** LWW gives a simple total-order merge and single-value reads, at the cost of lost partitioned writes and local, at-least-once records that can over-count.
- **Epoch retirement over gap-aware dotted vectors.** Retiring an epoch preserves plain downsets, the wire format, and linear `descends`, at the cost of one context entry per gap-creating discard on the writer's node.
- **Undo log plus outbox drain.** Logging edits gives `O(changed keys)` rollback instead of an `O(doc)` copy, at the cost of a second persist to drain the outbox after discards.
- **Permanent tombstones and full-state push-pull.** Tombstones are never collected (safe GC needs membership history), and standalone anti-entropy sends full documents (`O(doc)`). [The Object Store and Sync Engine](07-object-store-and-sync-engine.md) wires [SWIM Gossip Membership](02-swim-gossip.md), [Merkle-Tree Anti-Entropy](04-merkle-anti-entropy.md), and recount scheduling around `occ.Node`.

### Testing on the simulator

Five suites run `Node` on `internal/sim`. `TestMultiRegionConvergenceDST` simulates 6 nodes across 3 regions with ±400 ms skew, ±2,000 ppm drift, 2% packet drop, 5% duplication, 3 nemesis phases, blind and stale `If-Match` writes, and 3 disk losses per run (wipe, state bit-rot, and permanent crash+wipe). `TestWriterLostAfterDeliveryDST` simulates 4 nodes in 2 regions with a writer 3 s behind across 6 rounds, losing its disk after peers receive its deltas. `TestOfflineRegionDST` takes region `c` offline for 60 s using conditional writes only. `TestConditionalWriteRaceDST` races writers sharing an ETag on one node versus across a partition, and `TestQuotaOvershootUnderPartitionDST` runs 4 writers against a 1,000 B limit with 100 B objects, using `OnDiscard` recounts. A seen-set oracle tracks ancestry and receiving incarnations, and three canaries catch silent discards, silent incoming-loser drops, and arrival-order merges.

## Key pieces in code

Local preconditions check the held record in [`internal/occ/record.go`](../../internal/occ/record.go):

```go
func (p Precondition) Holds(r Record) bool {
	switch p.kind {
	case preIfMatch:
		return r.ok && r.ETag() == p.etag
	case preIfNoneMatch:
		return !r.Live()
	}
	return true
}
```

Merging two records is the LWW maximum under `Version.Compare` (`Stamp` then `VersionID`), in [`internal/occ/record.go`](../../internal/occ/record.go):

```go
func (r Record) Merge(o Record) Record {
	switch {
	case !o.ok:
		return r
	case !r.ok:
		return o
	case o.v.Compare(r.v) > 0:
		return o
	}
	return r
}
```

`Store.replaced` in [`internal/occ/store.go`](../../internal/occ/store.go) checks causality on replacement, retires the actor epoch on a dot gap, and records the discard (`Store.rejected` checks incoming losers):

```go
func (s *Store) replaced(u *undo, key string, winner, loser Version) {
	causal, ops := winner.supersedes(loser)
	s.work += ops
	if causal {
		return
	}
	// Retiring the actor epoch prevents a later local write from issuing a higher
	// counter whose downset would falsely claim the discarded dot.
	if loser.clockAt(s.actor) > winner.clockAt(s.actor) {
		s.actor.Epoch = s.freshEpoch()
		s.counter = 0
		s.rotations++
	}
	if canaryUnrecordedDiscard {
		return
	}
	s.record(u, key, winner, loser)
}
```

`Store.end` in [`internal/occ/store.go`](../../internal/occ/store.go) rolls back on persist error and emits then drains the outbox after sync:

```go
func (s *Store) end(u *undo, err error) error {
	if err == nil && u.changed && s.persist != nil {
		err = s.persist(s.EncodeState())
	}
	if err != nil {
		s.rollback(u)
		return err
	}
	if len(u.pending) > 0 {
		s.emit(u.pending)
		s.drain()
	}
	return nil
}
```

## What the tests show, and what they do not

Measurements ran in the 4-core Docker container:

- **500-seed sweeps (`DST_SEEDS=500`, base 1, 241.8 s; 239 s in the check suite):**
  - *Multi-region* (1,500 disk losses): across 51,161 acknowledged writes, 3,959 stayed current, 32,452 were superseded, 13,999 were discarded (~27.4%), and 751 were lost with a disk (~0.5 per loss). Discard events per seed ran p50 100, p99 145, max 152 (distinct losses: p50 36, p99 50, max 54). Convergence took p50 2.25 s, p99 4.32 s, max 4.69 s (bound 15 s), and state blobs measured p50 4,799 B, max 7,896 B.
  - *Offline region*: across 74,443 acknowledged writes, 2,000 stayed current, 61,645 were superseded, 10,798 were discarded (~14.5%), and 0 were unexplained. Discard events ran p50 60, p99 90, max 100 (distinct: p50 24, p99 35, max 39). Region `c` won 834 keys (1–3 per seed) and lost 3,296 writes (2–14 per seed), and convergence took p50 0.77 s, p99 1.65 s, max 1.79 s.
  - *Writer-loss* (3,000 disk losses): across 62,175 acknowledged writes, 3,878 stayed current, 41,007 were superseded, 17,287 were discarded, and 3 were lost with a disk before reaching a peer. Discard events ran p50 81, max 111 (distinct: p50 41, max 51), and convergence took p50 0.81 s, p99 3.02 s, max 3.97 s.
  - *Race and quota*: `TestConditionalWriteRaceDST` passed 500/500 seeds (≤10 s). In `TestQuotaOvershootUnderPartitionDST`, overshoot ran p50 1,400 B, p99 2,100 B, max 2,300 B (bound 3,000 B), recounts finished in 2 rounds (bound 6), discard events ran p50 16, max 27 (distinct: p50 8, max 14), and convergence took p50 0.51 s, max 1.42 s. Counter sums (live nodes plus lost disks) matched callbacks and oracle logs on every seed.
- **Epoch-retirement cost.** Disabling retirement shrank maximum contexts from p50 9→6 (max 15→9) in multi-region runs, 11→4 (16→4) in offline-region runs, and 10→6 (16→8) in writer-loss runs. Doing so broke `TestDiscardGapNeverClaimed`, `TestDotsAreNeverReused`, and `TestPropClassificationMatchesOracle` (failing 5/8 runs at 100 checks and failing reliably at 2,000 checks, e.g. check 96 on seed 117).
- **Properties, fuzz, race, coverage, benchmarks, hostile inputs.** `rapid` properties passed 2,000 checks in 45.3 s. The 30 s fuzz targets had 0 crashers and 0 skipped seeds (`FuzzOCCConditionalWrite`: 11,740 executions; `FuzzOCCMergeLaws`: 17,659; `FuzzOCCDecode`: 263,594). `go test -race` passed in 34.0 s, coverage reached 98.5% (`store.go` at 100%), and all 3 canaries failed on 3/3 seeds. In `BenchmarkMergeDoc` (10% concurrent, 20×), doc merge took 2.1 ms / 0.21 MB (1k keys) and 18 ms / 2.0 MB (10k keys); store merge took 4.1 ms / 0.32 MB (1k) and 21 ms / 3.4 MB (10k); encode+decode took 8.1 ms (1k) and 71 ms (10k). Under `TestHostileMessagesBoundedWork` (16 MiB), the many-keys payload (16,777,138 B) decoded in 31.2 M ops (1.86/B) and merged in 1.6 M ops, while the big-contexts payload (16,776,993 B) decoded in 25.2 M ops (1.50/B) and merged in 11.2 M ops.
- **Adversarial testing.** An independent 61-check harness scored 59 held and 2 broken initially (`recount-overflow`, wrapping `MaxUint64 + 1`, and `recount-stale-noop`, skipping the version re-check on a matching read). Both were fixed and held in run 2 (60 held, 1 broken). The remaining check (`partition-two-writer`) asserts `hooks == 1` globally, predating incoming-loser recording: all 10 seeds have 1 distinct lost version, firing 1 hook (`1,0`) on 4 seeds (4701, 4703, 4707, 4708) and 2 hooks (`1,1`) on 6 seeds (4702, 4704, 4705, 4706, 4709, 4710).

### Narrowed claims

1. **Emission vs archive and disk loss.** Discards are counted and emitted at least once with crash replay. Those records are local observations rather than a replicated or permanent archive (`DiscardTail` holds 64 entries), and a version whose every holder loses its disk before passing it on leaves no record.
2. **Counters and de-duplication.** `LWWDiscards` counts local discard events within the 256-entry FIFO, not cluster-wide distinct losses. Over-counting is possible across nodes or after FIFO eviction, though under-counting is not; join on `loser=<version ID>`.
3. **Skew and far-future stamps.** "Last" means the highest HLC stamp, not real time. Stamps beyond `MaxClockLead` (1 h) increment `AheadStamps` without moving the HLC, pinning only their key; `(MaxInt64, MaxUint32)` bricks only that key (`ErrClockExhausted`).
4. **Epoch-retirement scope.** Epoch retirement is supported by the induction invariant, directed tests, and 2,000-check oracle runs rather than exhaustive enumeration; the simulator suites alone do not trigger the two-write gap.

### What the tests do not prove

Tests run on simulated `env.Disk` and `env.Transport`, not on real filesystems, sockets, goroutines, or crashes between `fsync` and log sinks. Tombstones are never collected. Because `Version` is a ~150-byte value type, a 16 MiB hostile message allocates linearly in hundreds of megabytes. Standalone tests also omit live SWIM membership, Merkle-tree sync, recount scheduling, and multi-step bucket moves—those combine with [Reed-Solomon Erasure Coding](03-reed-solomon-erasure-coding.md) and [Sagas](06-sagas.md) in [The Object Store and Sync Engine](07-object-store-and-sync-engine.md). Next, [Sagas](06-sagas.md) coordinates multi-step bucket migration without distributed locks.

## Go deeper in the repo

- **Core (`internal/occ/`):** [`errors.go`](../../internal/occ/errors.go), [`vv.go`](../../internal/occ/vv.go), [`hlc.go`](../../internal/occ/hlc.go), [`version.go`](../../internal/occ/version.go), [`record.go`](../../internal/occ/record.go), [`doc.go`](../../internal/occ/doc.go), [`encoding.go`](../../internal/occ/encoding.go), [`store.go`](../../internal/occ/store.go), [`quota.go`](../../internal/occ/quota.go), [`meta.go`](../../internal/occ/meta.go), [`wire.go`](../../internal/occ/wire.go), [`node.go`](../../internal/occ/node.go), [`node_merge.go`](../../internal/occ/node_merge.go).
- **Tests (`internal/occ/`):** [`store_test.go`](../../internal/occ/store_test.go), [`hlc_test.go`](../../internal/occ/hlc_test.go), [`vv_test.go`](../../internal/occ/vv_test.go), [`quota_test.go`](../../internal/occ/quota_test.go), [`meta_test.go`](../../internal/occ/meta_test.go), [`node_test.go`](../../internal/occ/node_test.go), [`node_merge_test.go`](../../internal/occ/node_merge_test.go), [`lww2_test.go`](../../internal/occ/lww2_test.go), [`lww2_node_test.go`](../../internal/occ/lww2_node_test.go), [`prop_test.go`](../../internal/occ/prop_test.go) (`FuzzOCCConditionalWrite`, `FuzzOCCMergeLaws`), [`lww2_prop_test.go`](../../internal/occ/lww2_prop_test.go), [`dst_test.go`](../../internal/occ/dst_test.go), [`lww2_dst_test.go`](../../internal/occ/lww2_dst_test.go), [`encoding_test.go`](../../internal/occ/encoding_test.go) (`TestHostileMessagesBoundedWork`, `FuzzOCCDecode`), [`bench_test.go`](../../internal/occ/bench_test.go) (`BenchmarkMergeDoc`).

```sh
docker compose run --rm dev go test ./internal/occ -run '^TestMultiRegionConvergenceDST$' -seed=1 -v -count=1
docker compose run --rm dev go test ./internal/occ -run '^$' -bench BenchmarkMergeDoc -benchmem -benchtime 20x
```

## Sources and further reading

- **H. T. Kung and John T. Robinson, "On Optimistic Methods for Concurrency Control" (ACM TODS, 1981).** Commit-time validation replacing locks.
- **D. Stott Parker Jr. et al., "Detection of Mutual Inconsistency in Distributed Systems" (IEEE TSE, 1983).** Version vectors for causal vs. concurrent updates.
- **Sandeep S. Kulkarni et al., "Logical Physical Clocks and Consistent Snapshots in Globally Distributed Databases" (OPODIS, 2014).** Hybrid logical clocks.
- **Roy Fielding, Mark Nottingham, and Julian Reschke, RFC 9110 (IETF, 2022).** ETags and `If-Match` / `If-None-Match`.
- **Giuseppe DeCandia et al., "Dynamo" (ACM SOSP, 2007).** The sibling-versioning road not taken.
- **Marc Shapiro et al., "Conflict-Free Replicated Data Types" (SSS, 2011).** The CRDT road not taken.
- **Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017).** Chapter 5's critique of last-writer-wins.

## The C4 diagrams this chapter adds

- **[Diagram 7 — Component: occ (`internal/occ`)](../../docs/c4/07-component-occ.md):** adds the Level 3 view of `internal/occ` and its eleven components — `Hybrid logical clock`, `Version vectors and dots`, `Version and record`, `Document, last-writer-wins merge`, `Canonical encoding`, `Store`, `Discard record`, `Quota check-and-set and recount`, `Typed metadata document`, `Replicating node`, and `Membership interface` — along with their internal relationships (1, 3–4, 6–14, 17–19), their `internal/env` dependencies (`Replicating node` on `Clock`, `Rand`, `Transport`, and `Disk` for `occ/state` in 2; `Hybrid logical clock` on `Clock` in 15; `Store` on `Rand` in 16), and the `Node core` entry points and `Membership` implementation (5, 20–22).
- **[Diagram 2 — Container, domain view](../../docs/c4/02-container.md)** and **[Diagram 3 — Container, runtime and environment view](../../docs/c4/03-container-runtime.md):** add the `OCC metadata (internal/occ)` container, its `internal/env` dependency (Diagram 3, relationship 18), the `occ/state` blob on `Node disk`, and its edges with `Node core` (Diagram 2, relationships 6 and 12; Diagram 3, relationship 13).
- **[Diagram 1 — System Context](../../docs/c4/01-system-context.md):** adds peer metadata replication (digest checks, full-document sync, and per-write deltas) to relationship 3 between `Object Store` and `Peer objnode nodes`.
