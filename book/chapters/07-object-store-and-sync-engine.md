# The Object Store and Sync Engine

Earlier chapters built gossip, erasure coding, Merkle anti-entropy, optimistic concurrency control, and sagas in isolation. Wiring them together creates cross-layer failures. Because metadata and shards replicate on separate schedules, naive GC deletes live shards whose manifest is still crossing a partition. Purging a migration source before seeing live peers' pre-flip writes destroys acknowledged data. Real sockets, timers, and files add concurrency, cancellation, DNS stalls, and crash bugs a simulator never hits.

One deterministic, single-threaded `*node.Node` over `internal/env` owns all storage, metadata, membership, repair, and migration logic. Deterministic simulation testing ([Deterministic Simulation Testing](01-deterministic-simulation.md)) drives that core under virtual time and faults. In production, a thin runtime wraps the same core in an event loop fed by UDP, TCP, timers, a crash-safe file disk, and the object API.

## How the integrated node maps to this repository

Four layers make up a node:

- [`internal/node`](../../internal/node/node.go) is the deterministic core (passing determinism lint), paired with a small `Node.Merge` wrapper in [`internal/occ/node_merge.go`](../../internal/occ/node_merge.go).
- [`internal/noderuntime`](../../internal/noderuntime/runtime.go) bridges that core to real I/O.
- [`internal/storage/api.go`](../../internal/storage/api.go) and [`internal/storage/httpapi`](../../internal/storage/httpapi/http.go) serve the object API.
- [`cmd/objnode/main.go`](../../cmd/objnode/main.go) runs `objnode`, and [`compose.yaml`](../../compose.yaml) defines the three-node Docker cluster (`cluster` profile).

```mermaid
graph TD
  HTTP[httpapi.Server HTTP] --> RT[noderuntime.Runtime loop]
  SIM[internal/sim engine] --> ENV[env.Env: Clock, Net, Disk, Rand]
  RT --> ENV
  ENV --> NODE[node.Node core + chanNet]
  NODE --> META[gossip, OCC, merkle worker]
  NODE --> DATA[storage, inventory, migration saga]
```

<!-- draw-visual: diagrams/07-node-wiring.mmd -->
```text
┌───────────────────────────────┐   ┌──────────────────────────────────┐
│      httpapi.Server HTTP      │   │       internal/sim engine        │
└───────────────┬───────────────┘   └─────────────────┬────────────────┘
                ▼                                     │
┌───────────────────────────────┐                     │
│    noderuntime.Runtime loop   │                     │
└───────────────┬───────────────┘                     │
                ▼                                     │
┌───────────────────────────────┐                     │
│env.Env: Clock, Net, Disk, Rand│◄────────────────────┘
└───────────────┬───────────────┘
                ▼
┌───────────────────────────────┐
│    node.Node core + chanNet   ├─────────────────────┐
└───────────────┬───────────────┘                     │
                ▼                                     ▼
┌───────────────────────────────┐   ┌──────────────────────────────────┐
│   gossip, OCC, merkle worker  │   │storage, inventory, migration saga│
└───────────────────────────────┘   └──────────────────────────────────┘
```

### Wiring, metadata, and last-writer-wins

`chanNet` ([`mux.go`](../../internal/node/mux.go)) multiplexes `env.Transport` by leading byte across five channels: gossip (`1`), storage (`2`), OCC (`3`), metadata Merkle diffs (`4`), and node RPCs (`5`: metadata fetch, pointer view, shard purge, and shard verify from [End-to-End Tests and Hardening](08-end-to-end-and-hardening.md)). `AllCodeEntries` ([`codes.go`](../../internal/node/codes.go)) joins all five protocol error blocks, object API codes (`160–163`), and node codes (`176–185`) into one `env.CodeTable` of 37 app codes and 8 `env` codes.

`gossipView` adapts live (`alive` and `suspect`) members for upper layers, while `regionView` filters membership to one region for routed buckets. New writes place shards using current membership, whereas existing manifests keep their placement: returning holders rebuild missing shards, and gone nodes stay unreplaced.

In [`objects.go`](../../internal/node/objects.go), [`records.go`](../../internal/node/records.go), and [`meta.go`](../../internal/node/meta.go), each object sits under one OCC key (`ManifestKey(bucket, key)`) bundling content type and manifest so concurrent PUTs never mix metadata and bytes. One `merkle.Worker` (`metaRepairer`, depth 3, 1 s period) syncs the full OCC document — tombstones and `~` system keys (`~bucket`, `~live`, `~reg/`, `~retired`, `~flip`, `~claim/`, `~stage/`, `~cv/`, `~gc/`, `~orphan/`, `~absent/`, `~lost/`) — and discovers buckets automatically. `metaRepairer.Put` merges entries via `occ.Node.Merge` and refuses losers (`ErrStale`), with OCC push-pull (3 s) as the backstop. Tombstones and markers stay indefinitely.

Conflicts settle by **last-writer-wins (LWW)** ([Optimistic Concurrency Control](05-optimistic-concurrency-control.md)), with no siblings, `300` responses, or conflict listings. Discards are counted, logged, and exposed on `/_health` (`Discards`, `RecentDiscards`). `OnDiscard` defers `handleDiscard`: manifest discards record the loser, write `~gc/<version>`, and schedule a quota recount `RecountSettle` (3 s) out; quota discards schedule the same recount.

A periodic audit (`AuditBatch = 4` buckets per 500 ms tick) has the lowest-ID live node recount any bucket whose recorded usage disagrees with its live manifests after `RecountSettle` with an unchanged quota version and manifest digest. This fixes partition-era causal recounts that did not produce discards.

### Shard collection and loss declaration

In [`inventory.go`](../../internal/node/inventory.go), each node keeps a per-bucket Merkle tree (`InventoryDepth = 2`) of verified shard checksums, updated at start, on `OpPutShard`, and by scrubbing `InventoryScrub` (16) shards per tick. On each tick, the node compares expected manifests (live and staged) against disk and rebuilds missing, corrupt, or unreadable shards (`MaxRebuilds = 8`). Wire `OpDeleteShard` requests are refused (`ErrMalformed`).

Shards are deleted through three paths:

1. **Dead version:** a shard is unreferenced with death evidence (`~gc/<version>` or a local LWW loser) for `GCGrace` (10 min default, from first sight), including corrupt shards. Death evidence is written on overwrites, deletes, discards, failed PUTs, migration `Retire` or `Discard`, and loss declarations.
2. **Orphan:** a shard is unreferenced without death evidence for `OrphanGrace` (1 h default). Before deleting it, the holder writes `~orphan/<version>/<stripe>.<index>/<holder>` and aborts on error. Orphan records never decide loss.
3. **Migration purge:** `Retire` (once live peers hold the swapped manifests) or `Discard` (for copy intents) sends an explicit `~gc/` dead list with no grace period. Holders refuse to purge live versions (`purge_refused`).

Because PUTs acknowledge at `k + 1`, unwritten shards, orphan collection, or bit-rot can drop a stripe below `k`. Loss declaration relies on binding **absence records**, never timers or orphan counts:

```mermaid
graph TD
  MISS[Missing or rotted live shard] --> REB[Fetch other stripe holders]
  REB -->|k valid| FIX[Rebuild and store shard]
  REB -->|< k valid| ALL[Every holder answered?]
  ALL -->|no: timeout/err| WAIT[No record; stay unreadable]
  ALL -->|yes| ABS[Write binding ~absent record]
  ABS --> CNT[> m holders absent on stripe?]
  CNT -->|yes| LOST[Write ~lost, tombstone, ~gc]
```

<!-- draw-visual: diagrams/07-loss-declaration.mmd -->
```text
┌─────────────────────────────┐
│ Missing or rotted live shard│
└──────────────┬──────────────┘
               ▼
┌─────────────────────────────┐
│  Fetch other stripe holders │
└──────────────┬──────────────┘
               │
               ├─────────────────────────────────┐
               │                                 │
            k valid                          < k valid
               │                                 │
               ▼                                 ▼
┌─────────────────────────────┐   ┌────────────────────────────┐
│   Rebuild and store shard   │   │   Every holder answered?   │
└─────────────────────────────┘   └──────────────┬─────────────┘
                                                 │
               ┌─────────────────────────────────┤
               │                                 │
        no: timeout/err                         yes
               │                                 │
               ▼                                 ▼
┌─────────────────────────────┐   ┌────────────────────────────┐
│  No record; stay unreadable │   │Write binding ~absent record│
└─────────────────────────────┘   └──────────────┬─────────────┘
                                                 │
┌─────────────────────────────┐                  │
│> m holders absent on stripe?│◄─────────────────┘
└──────────────┬──────────────┘
               │
              yes
               ▼
┌─────────────────────────────┐
│ Write ~lost, tombstone, ~gc │
└─────────────────────────────┘
```

Holder `H` of `(v, s, i)` writes the bucket-scoped record `~absent/<v>/<s>.<i>/<H>` only when three conditions hold in one step: `v` is live (not staged, purged, or dead); `H`'s read returns `not found`, `corrupt`, or checksum mismatch (never a disk read error); and rebuild got `shard`, `not found`, or `corrupt` from **every** other holder with `< k` valid. Timeouts, unreachable or not-ready peers, and read errors write nothing, and GET returns `ErrUnavailable` (503).

The record binds across restarts: `H` skips rebuilds, drops in-flight rebuilds on absence, death, or unloaded metadata, and refuses wire writes with `ErrFenced` (`absent_refused`), including pre-load writes. At `> m` holder absence records on a stripe, the lowest-ID live node writes `~lost/<v>`, tombstones the object (`If-Match`), marks `~gc/<v>`, decrements usage, increments `LostDeclared`, and logs the loss. GET then returns 404, and remaining shards collect after `GCGrace`.

### Bucket migration on real components

`migrator` ([`migrate.go`](../../internal/node/migrate.go)) implements `saga.MigrationOps` ([Sagas](06-sagas.md)). Routed buckets (`?region=`) accept writes only when `route == ~live`, while unrouted buckets refuse migration with `ErrNoMigration` (400). Registration keys (`~reg/<saga>`) commute under LWW. `Copy` writes `~cv/<saga>/<version>` intents before storing shards and staging under `~stage/<saga>`. `Flip` writes `~flip = <saga>|<to>` and then calls `SetRoute`, repairing `route` on retry if `~flip` won.

`Pointer` waits until live peers, after `ViewSettle` (5 s), agree on `(route, flip owner, bucket manifest digest)`, confirming that live pre-flip writes arrived. `Retire` swaps manifests (`If-Match`), marks replaced versions and non-live intents dead, re-checks peer agreement, and purges that dead list. Absent peers keep their pre-flip writes unpurged in the old region.

### Real runtime, the object API, and Docker cluster

[`internal/noderuntime`](../../internal/noderuntime/runtime.go) runs `*node.Node` on one lock-free `Runtime.loop` (`NodeID` = `host:port`, over shared UDP and TCP). `readDatagrams` feeds a bounded queue (`datagrams_dropped`), and `accept` caps TCP at `MaxConns` (256, `connections_refused`), reading one frame ≤ `MaxFrame` (16 MiB) per connection. Dials and DNS lookups (`ResolveTimeout = 5 s`; numeric addresses inline) run off-loop, UDP uses a 100 ms `SendTimeout`, and `realTimer` posts generation-checked closures onto the loop.

`fileDisk.Write` (and the first `Append`) writes under `<data>/.tmp/`, loops short writes, calls `fsync`, closes the file, and renames it into place; `Sync` fsyncs the file, directory, and new ancestors (`syncChain`). `service.go` uses a five-state CAS (`callQueued`..`callLeft`): requests cancelled before dequeue never run, whereas requests cancelled after dequeue run once, return `ErrOutcomeUnknown` with the cause, and count toward `abandoned_calls`. Loop panics set `ErrPanicked`, close sockets and `Done()`, and exit `objnode` with code 1.

[`http.go`](../../internal/storage/httpapi/http.go) serves `/{bucket}` (`?quota`, `?acl=`), `/{bucket}/{key}` (`?tag=`, `?tags`, `?meta`), `/_migrations`, `/_cluster/members`, and `/_health`, emitting a quoted `ETag`, `X-Object-Version`, and `X-Content-Sha256`. Limits cap headers at 16 KiB, objects at 32 MiB, small bodies at 64 KiB, header reads at 5 s, and contexts at 30 s. `StatusTable` (24 base plus 10 `node.StatusRows()`) maps sentinels to HTTP statuses, and `parseEntityTags` scans RFC 9110 lists — handling quoted commas, empty elements, and `W/` strong comparison — so preconditions never degrade. [`compose.yaml`](../../compose.yaml)'s `cluster` profile runs `node-a1`, `node-b1`, and `node-c1` (`a`, `b`, `c`, `2+1`) on ephemeral loopback ports.

### Design choices and what each costs

- **Synchronous `env.Disk` on the loop.** This preserves a lock-free core across simulator and production. *Cost:* disk I/O blocks the loop, and every metadata write triggers a whole-document OCC `fsync` that dominates PUT latency.
- **Indefinite tombstones and markers; whole-object buffering; one TCP connection per RPC; no auth.** These choices keep recovery and framing simple. *Cost:* metadata grows over time, buffering takes up to 32 MiB of RAM per object, every RPC pays dial cost, and the boundary is open.
- **In-memory `recountDue` and `losers`.** A crash drops pending recounts, which the quota audit fixes afterward (`~gc/` stays durable).

### Testing on the simulator

Ten full-node suites in `internal/node` run on `internal/sim` with four oracles (`ackOracle` via `CommitSink`, `gcOracle`/`watchDisk`, the converse loss oracle, and `checkLiveReadableOrLost`) and three canaries (`TestCanaryDeleteResurrected`, `TestCanaryNodeSkipsDiscardRecount`, and `TestCanaryNodeSkipsQuotaAudit`). In `internal/noderuntime`, four conformance scenarios run on simulator and loopback, `TestFileDiskCrashLeavesOldOrNewBytes` faults POSIX steps of `fileDisk`, `synctest` checks lifecycle, cancellation, and once-only callbacks, and `internal/testutil/leakcheck` enforces zero goroutine leaks (`TestCanaryShutdownLeak`).

## Key pieces in code

`chanNet` ([`internal/node/mux.go`](../../internal/node/mux.go)) shares `env.Transport` across five protocols via a leading byte:

```go
type chanNet struct {
	net env.Transport
	ch  byte
}

func withChannel(ch byte, msg []byte) []byte {
	out := make([]byte, 1+len(msg))
	out[0] = ch
	copy(out[1:], msg)
	return out
}

func (c chanNet) Send(to env.NodeID, msg []byte) error {
	return c.net.Send(to, withChannel(c.ch, msg))
}

func (c chanNet) Request(to env.NodeID, req []byte, timeout time.Duration, cb func([]byte, error)) {
	c.net.Request(to, withChannel(c.ch, req), timeout, cb)
}
```

`unrecoverableStripe` ([`internal/node/inventory.go`](../../internal/node/inventory.go)) declares loss only when `> m` stripe holders recorded absence:

```go
func (n *Node) unrecoverableStripe(man *storage.Manifest) (int, int, bool) {
	byShard := n.absent[man.Version]
	if len(byShard) == 0 {
		return 0, 0, false
	}
	for s := range man.Stripes {
		c := 0
		for i, ref := range man.Stripes[s].Shards {
			if byShard[[2]int{s, i}][ref.Node] {
				c++
			}
		}
		if c > man.Layout.M {
			return s, c, true
		}
	}
	return 0, 0, false
}
```

`realTimer.arm` and `fire` ([`internal/noderuntime/realenv.go`](../../internal/noderuntime/realenv.go)) post generation-checked timers to the loop:

```go
func (tm *realTimer) arm(d time.Duration) {
	tm.gen++
	g := tm.gen
	tm.pending = true
	if tm.t != nil {
		tm.t.Stop()
	}
	rt := tm.rt
	tm.t = time.AfterFunc(max(d, 0), func() { rt.post(func() { tm.fire(g) }) })
}

func (tm *realTimer) fire(g uint64) {
	if g != tm.gen || !tm.pending {
		return
	}
	tm.pending = false
	delete(tm.rt.timers, tm)
	tm.fn()
}
```

## What the tests show, and what they do not

Measurements ran in the 4-core Docker container:

- **500-seed sweeps (`DST_SEEDS=500`, 1,345 s standalone / 1,726 s whole-module):** all ten suites (including late-flip, isolated-peer, manifest-discard quota) passed with zero winner shards collected:

| Scenario (500 seeds unless noted) | Measured (virtual time / counts) |
|---|---|
| Put/Get (21 nodes, 3 regions, 1% loss, split, crash) | Every ack read; converge p50 3.27 s, max 10.96 s |
| Partition heal (21 nodes, 800 B quota) | Converge p50 7.09 s, max 12.01 s; discards p50 435 (238–611), losers p50 54 (27–81); oracle p50 16/9/7; overshoot p50 500 B, max 700 B; settled p50 8.62 s, max 12.75 s; loser shards collected p50 23 (11–37) |
| Crash/restart/wipe (21 nodes) | Converge p50 2.04 s, max 4.38 s; restarted p50 6.04 s, max 8.38 s; wiped refilled p50 15.0 s, max 17.4 s; 4 deletes stay deleted |
| Bit-rot (21 nodes, ≤ `m` rotted/stripe) | 9–33 rotted/run; repaired p50 153 ms, max 159 ms; rebuilt/rotted 1.000 |
| 78-cell matrix (577 runs: base/pinned + spread) | All 577 expected; terminal p50 11.4 s, max 18.9 s (bound 20 s) |
| Migration under traffic (9 nodes, 2% loss) | Acked p50 45 (12 mid-migration); oracle p50 19/17/15/6; max 27.6 s |
| Dueling migrations (9 nodes, 3 sagas) | One duel winner; terminal p50 14.0 s, max 19.9 s |

- **Loopback (`MEASURE_RUNTIME=1`, 3 nodes, `2+1`, 1 MiB stripes):** 1 MiB PUT ran at 5.7 MiB/s (p50 174 ms, max 241 ms; down from 9.9 MiB/s before temp-file `fsync`), and 1 MiB GET ran at 48.0 MiB/s (p50 16 ms, max 39 ms). 32 MiB PUT ran at 11.5 MiB/s (p50 2.70 s, max 3.32 s), and 32 MiB GET ran at 61.2 MiB/s (p50 522 ms, max 538 ms). Idle nodes held 11 goroutines (96 peak under 16 concurrent 1 MiB puts) and a 0.6 MiB heap.
- **Docker smoke:** finished in ~7 s warm across 3 alive regions, including two overlapping runs. It exercised a 1,500,000 B PUT on `node-a1`, a GET on `node-c1`, `If-None-Match: *` → 412, `If-Match` current → 200, stale → 412, and 0 discards.
- **Properties, fuzz, race, lint, and coverage:** both `rapid` properties passed 2,000 checks; `FuzzFrame` and `FuzzObjectAPI` passed 30 s checks (with 60 s / 379,052 execs on `FuzzObjectAPI`); `go test -race` passed repo-wide; determinism lint passed 72 files in 11 packages (`internal/node` included). Coverage was 86.2% (`node`), 87.7% (`noderuntime`), 97.8% (`storage`), 87.8% (`httpapi`), 82.5% (`objnode`), and 80.6% (`leakcheck`).
- **Adversarial testing:** the adversarial suite passed 284/284 on run 1 before audits caught pre-flip purge and other flaws (small clean samples do not prove absence). Run 2 scored 658/662 after finding 4 quoted-comma `If-Match` bugs, and run 3 passed 662/662. Twenty loss-declaration tests (`internal/node/secondeyes_*_test.go`) caught 3 defects before repair: treating read errors as absence, an in-flight rebuild storing after absence, and the loss oracle missing migrated manifests.

### Narrowed claims

**Loss declaration and wiped-holder residual.** "Every key listed live is readable, or declared lost on record" holds only once every holder of every stripe below `k` is up, holds the manifest, reaches peers, and reads without disk error. Until then — or forever if a holder is permanently removed — the key stays live and unreadable (`ErrUnavailable`, 503). Repeated disk read errors (not `not found` or `corrupt`) block declaration like an unreachable holder until the disk answers or a rebuild rewrites the shard.

Binding refusal also assumes the holder keeps its absence metadata. A wiped disk (`WipeRejoin`) loses that metadata until sync returns it, letting a pre-wipe shard request reach the new incarnation. The simulator addresses nodes rather than incarnations, and in `internal/noderuntime/runtime.go`, `Request` carries no destination incarnation and dials after scheduling, so a queued, resolving, or dialing request can hit the restarted holder before its deadline (an established TCP connection cannot survive restart).

Two cases follow:

- **Case (a), already declared lost:** metadata sync brings the death marker and the shard collects after `GCGrace`, leaving `k` shards briefly (`TestAStaleShardWriteToAWipedHolderOfADeclaredLostVersionIsCollected`).
- **Case (b), not yet declared:** with `k - 1` good shards, the stripe is readable and rebuilt — or, if `> m` records existed, the version is declared lost while `k` shards exist (independently reproduced; not closed).

### What the tests do not prove

- **Simulator vs real runtime.** Full 21-node chaos, partitions, bit-rot, migrations, and loss suites run on `internal/sim`. Real sockets and files are checked by 4 conformance scenarios, loopback shutdown, panic, and cancellation tests, `synctest`, Docker smoke, and `TestFileDiskCrashLeavesOldOrNewBytes` (POSIX model only, not hardware caches or power loss). [End-to-End Tests and Hardening](08-end-to-end-and-hardening.md) adds multi-process fault injection; a full 78 × 500 real-component sweep remains unrun.
- **Unbuilt bounds.** Vanished holders are not re-placed, permanent coordinator loss strands a saga, and absent peers' pre-flip writes stay readable as strays in the old region until the next migration.

Next, [End-to-End Tests and Hardening](08-end-to-end-and-hardening.md) exercises the cluster on simulated and real tiers and attacks the suite itself.

## Go deeper in the repo

- **Core (`internal/node/`):** [`node.go`](../../internal/node/node.go), [`mux.go`](../../internal/node/mux.go), [`objects.go`](../../internal/node/objects.go), [`records.go`](../../internal/node/records.go), [`meta.go`](../../internal/node/meta.go), [`inventory.go`](../../internal/node/inventory.go), [`migrate.go`](../../internal/node/migrate.go), [`codes.go`](../../internal/node/codes.go), [`status.go`](../../internal/node/status.go); [`internal/occ/node_merge.go`](../../internal/occ/node_merge.go).
- **Runtime/HTTP/CLI:** [`runtime.go`](../../internal/noderuntime/runtime.go), [`realenv.go`](../../internal/noderuntime/realenv.go), [`vfs.go`](../../internal/noderuntime/vfs.go), [`frame.go`](../../internal/noderuntime/frame.go), [`service.go`](../../internal/noderuntime/service.go) (`internal/noderuntime/`); [`internal/storage/api.go`](../../internal/storage/api.go), [`internal/storage/httpapi/service.go`](../../internal/storage/httpapi/service.go), [`internal/storage/httpapi/http.go`](../../internal/storage/httpapi/http.go); [`cmd/objnode/main.go`](../../cmd/objnode/main.go); [`compose.yaml`](../../compose.yaml).
- **Tests:** `internal/node/` ([`dst_putget_test.go`](../../internal/node/dst_putget_test.go), [`dst_partition_test.go`](../../internal/node/dst_partition_test.go), [`dst_crash_test.go`](../../internal/node/dst_crash_test.go), [`dst_bitrot_test.go`](../../internal/node/dst_bitrot_test.go), [`dst_migration_test.go`](../../internal/node/dst_migration_test.go), [`dst_migtraffic_test.go`](../../internal/node/dst_migtraffic_test.go), [`dst_duel_test.go`](../../internal/node/dst_duel_test.go), [`dst_lateflip_test.go`](../../internal/node/dst_lateflip_test.go), [`dst_quota_test.go`](../../internal/node/dst_quota_test.go), [`gc_test.go`](../../internal/node/gc_test.go), [`lost_test.go`](../../internal/node/lost_test.go), [`absent_internal_test.go`](../../internal/node/absent_internal_test.go), `secondeyes_*_test.go`, [`flip_test.go`](../../internal/node/flip_test.go), [`oracle_test.go`](../../internal/node/oracle_test.go), [`prop_test.go`](../../internal/node/prop_test.go)); `internal/noderuntime/` ([`conformance_test.go`](../../internal/noderuntime/conformance_test.go), [`crashfs_test.go`](../../internal/noderuntime/crashfs_test.go), [`hazards_test.go`](../../internal/noderuntime/hazards_test.go), [`request_once_test.go`](../../internal/noderuntime/request_once_test.go), [`frame_test.go`](../../internal/noderuntime/frame_test.go) `FuzzFrame`, [`measure_test.go`](../../internal/noderuntime/measure_test.go)); [`internal/storage/httpapi/http_test.go`](../../internal/storage/httpapi/http_test.go) (`FuzzObjectAPI`); [`cmd/objnode/main_test.go`](../../cmd/objnode/main_test.go).

```sh
docker compose run --rm dev go test ./internal/noderuntime -run '^TestConformance' -v -count=1
docker compose run --rm dev go test ./internal/node -run '^TestClusterPartitionHealDST$' -seed=1 -v -count=1
```

## Sources and further reading

- **Giuseppe DeCandia et al., "Dynamo" (ACM SOSP, 2007).** Leaderless anti-entropy vs. sibling versions.
- **Avinash Lakshman and Prashant Malik, "Cassandra" (ACM SIGOPS OSR, 2010).** Gossip, storage, Merkle anti-entropy.
- **Amazon S3 Conditional Requests and RFC 9110 (IETF, 2022).** `If-Match`, `If-None-Match: *`, strong comparison.
- **Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017).** Lost-update cost of last-writer-wins.
- **Will Wilson, "Testing Distributed Systems w/ Deterministic Simulation" (2014).** One core under simulator and real I/O.
- **TigerBeetle simulation write-ups.** Explicit I/O boundaries, single-threaded state machines, crash durability.

## The C4 diagrams this chapter adds

- **[Diagram 1 — System Context](../../docs/c4/01-system-context.md):** completes the external boundary with `Object API client`, `Operator`, `Peer objnode nodes`, and relationships 1–3 (path-style HTTP object operations, CLI/HTTP node and migration control, and inter-node UDP/TCP traffic).
- **[Diagram 2 — Container, domain view](../../docs/c4/02-container.md):** adds `Object API (internal/storage/httpapi)`, `Node runtime (internal/noderuntime)`, and `Node core (internal/node)`, together with client and operator HTTP calls (1–2), the `Service` interface from API to runtime to node core (3–4), and all binding edges where `Node core` calls the five protocol packages (5–9) and implements the `Membership`, `Repairer`, and `MigrationOps` interfaces they declare (11–14).
- **[Diagram 3 — Container, runtime and environment view](../../docs/c4/03-container-runtime.md):** adds `cmd/objnode`, `Object API`, `Node runtime`, `Node core`, `Node disk`, and `Peer objnode nodes` — showing `cmd/objnode` starting the runtime and HTTP server (1–3), `Object API` calling `Node runtime` (4), `Node runtime` implementing `internal/env` over real UDP/TCP sockets, files, and wall time (5–8), `Node core` multiplexing `env.Transport` across five channels for the protocol packages (9–14), and the `DST harness` running the same `Node core` (21).
- **Component diagrams 4, 6, 7, 8, and 9:** supplies the external `Node core (internal/node)` neighbour and its edges in [Diagram 4 — Component: gossip](../../docs/c4/04-component-gossip.md) (10–11), [Diagram 6 — Component: merkle](../../docs/c4/06-component-merkle.md) (4–5, 8, 11–12), [Diagram 7 — Component: occ](../../docs/c4/07-component-occ.md) (5, 20–22), [Diagram 8 — Component: saga](../../docs/c4/08-component-saga.md) (1, 9–11), and [Diagram 9 — Component: storage](../../docs/c4/09-component-storage.md) (1, 5, 11–12, 16–17).
