# End-to-End Tests and Hardening

[The Object Store and Sync Engine](07-object-store-and-sync-engine.md) wired gossip, erasure coding, Merkle anti-entropy, optimistic concurrency control, and sagas behind the object API, sockets, and disk. Per-layer tests miss cross-layer bugs, and even an end-to-end suite stays blind when an unplaceable layout, a loose error check, or a short fault window hides data loss.

End-to-end hardening closes both gaps. Shared scenarios run in two tiers: under deterministic simulation testing (Tier S) with continuous oracles and exact replay, and on real `objnode` processes (Tier R) over HTTP with `-race`, signals, and `fsync`. Fuzzing, sweeps, canaries, and adversarial suites attack the harness itself, fixing checks that pass when their guarantee breaks.

## How end-to-end testing maps to this repository

The suite lives in `test/e2e/` (`package e2e`, [`e2e.go`](../../test/e2e/e2e.go)) and shares `Lineage` ([`internal/nodetest/lineage.go`](../../internal/nodetest/lineage.go)) with `internal/node`.

```mermaid
graph TD
  SCEN[Shared scenarios E1-E4, E6, E8] --> CLUS[Cluster interface + Ledger]
  CLUS --> TIERS[Tier S: 21 sim nodes + apiNode]
  CLUS --> TIERR[Tier R: 9 -race procs]
  TIERS --> ORAC[Oracles: RequireDeterministic; fuzz s.Verify]
  TIERR --> HTTP[HTTP API + e2efault]
  NEM[E7 nemesis + Fuzz] --> TIERS
```

<!-- draw-visual: diagrams/08-two-tier-harness.mmd -->
```text
┌──────────────────────────────────────────────┐     ┌───────────────────────┐
│                                              │     │                       │
│        Shared scenarios E1-E4, E6, E8        │  ┌──┤   E7 nemesis + Fuzz   │
│                                              │  │  │                       │
└───────────────────────┬──────────────────────┘  │  └───────────────────────┘
                        │                         │
                        │                         │
                        │                         │
                        │                         │
                        ▼                         │
┌──────────────────────────────────────────────┐  │
│                                              │  │
│          Cluster interface + Ledger          ├──┼──────────────┐
│                                              │  │              │
└───────────────────────┬──────────────────────┘  │              │
                        │                         │              │
                        │                         │              │
                        ├─────────────────────────┘              │
                        │                                        │
                        ▼                                        ▼
┌──────────────────────────────────────────────┐     ┌───────────────────────┐
│                                              │     │                       │
│        Tier S: 21 sim nodes + apiNode        │     │ Tier R: 9 -race procs │
│                                              │     │                       │
└───────────────────────┬──────────────────────┘     └───────────┬───────────┘
                        │                                        │
                        │                                        │
                        │                                        │
                        │                                        │
                        ▼                                        ▼
┌──────────────────────────────────────────────┐     ┌───────────────────────┐
│                                              │     │                       │
│ Oracles: RequireDeterministic; fuzz s.Verify │     │  HTTP API + e2efault  │
│                                              │     │                       │
└──────────────────────────────────────────────┘     └───────────────────────┘
```

### Two tiers behind one interface

Scenarios E1–E4, E6, and E8 run against `Cluster` ([`cluster_test.go`](../../test/e2e/cluster_test.go)), sharing `Ledger` to hash PUT attempts and verify GETs against ETags or prior attempts:

- **Tier S ([`simcluster_test.go`](../../test/e2e/simcluster_test.go)).** Runs 21 `*node.Node` instances across three regions (`4+2`, 64 KiB stripes) on the simulator ([Deterministic Simulation Testing](01-deterministic-simulation.md)). Clients call `apiNode` on channel `0xA0`, subjecting traffic to latency, splits, and lost replies without mocks. Scenarios use `simtest.RequireDeterministic`, and fuzz runs end with `s.Verify()`.
- **Tier R ([`realcluster_test.go`](../../test/e2e/realcluster_test.go)).** Builds `cmd/objnode -race -tags e2efault` once and runs 9 processes (3 per region, `4+2`; E4 and E5 use `2+1` so routed buckets fit in one region). Port collisions retry the cluster, startup fails closed with logs if any node exits, and `Pdeathsig: SIGKILL` along with `TestTierRHarnessLeavesNothingBehindWhenATestFails` prevent leaks.

Four test hooks preserve default behavior while exposing state for verification: `ManifestOfRecord` and `ManifestOfStaged` ([`records.go`](../../internal/node/records.go)); `Health.MetaDigest`, `MetaRoot`, and `rebuilt_bytes` ([`api.go`](../../internal/storage/api.go), [`objects.go`](../../internal/node/objects.go)); the `//go:build e2efault` blocklist ([`e2efault.go`](../../internal/noderuntime/e2efault.go)) behind `outboundFilter` ([`runtime.go`](../../internal/noderuntime/runtime.go), checked absent by `TestDefaultBuildCarriesNoFaultInjection`); and `leakReport` ([`main.go`](../../cmd/objnode/main.go)).

### Two product defects found by adversarial testing

The initial suite found no defects, but stricter checks and adversarial testing uncovered two:

1. **Live reads short of `k` shards returned 404 instead of 503.** Per-op allowlists in `(*nemesis).settle` failed on E7 seed `1` (`get w/k15 via n017`). `storage.Node.Get` joins `storage.ErrUnavailable` with shard causes (`ErrNotFound`, `ErrCorrupt`), and first-match tables listed those shard causes ahead of `ErrUnavailable`, returning wire code 96 (404) or 97 (500) instead of 99 (503). Moving `ErrUnavailable` first in [`internal/storage/errors.go`](../../internal/storage/errors.go) and [`internal/storage/httpapi/http.go`](../../internal/storage/httpapi/http.go) fixed the mapping without changing codes, pinned by seed `1` and 8-cause tests.
2. **A coordinator paused past `OrphanGrace` completed and lost acknowledged objects.** E7 and fuzz faults lasted only 4 s before `FaultHealAll`. Pausing a coordinator for 70 s starting 100 ms into a migration (past the 60 s `OrphanGrace`) lost objects on 6/12 seeds (5/6 with no lost reply; 0/12 at 15 s or 30 s). `Copy` wrote shards before staging manifests, destination inventory orphan-collected them during the pause, verify checked manifest-only roots, and `Retire` swapped live manifests onto deleted versions.

```mermaid
sequenceDiagram
  participant C as Coordinator
  participant H as Dest Holder
  C->>H: Put shard (Copy)
  Note over C: Stalls > OrphanGrace
  C->>H: opVerifyShards(rec, shards)
  H->>H: Merge staged rec durably
  H->>H: Verify blob checksum
  H-->>C: Verified bitmap
  Note over C: >= k+1 -> Flip/Retire
  Note over C: < k -> Drop, abort/recopy
```

<!-- draw-visual: diagrams/08-verify-shards.mmd -->
```text
       ┌─────────────┐     ┌─────────────┐
       │ Coordinator │     │ Dest Holder │
       └──────┬──────┘     └──────┬──────┘
              │                   │
              │ Put shard (Copy)  │
              ├──────────────────►│
              │                   │
   ┌──────────────────────┐       │
   │ Stalls > OrphanGrace │       │
   └──────────────────────┘       │
              │                   │
              │ opVerifyShards(rec, shards)
              ├──────────────────►│
              │                   │
              │                   │ Merge staged rec durably
              │                   ├──┐
              │                   │  │
              │                   │◄─┘
              │                   │
              │                   │ Verify blob checksum
              │                   ├──┐
              │                   │  │
              │                   │◄─┘
              │                   │
              │ Verified bitmap   │
              │◄┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┤
              │                   │
  ┌───────────────────────┐       │
  │ >= k+1 -> Flip/Retire │       │
  └───────────────────────┘       │
              │                   │
┌───────────────────────────┐     │
│ < k -> Drop, abort/recopy │     │
└───────────────────────────┘     │
              │                   │
```

[`meta.go`](../../internal/node/meta.go), [`migrate.go`](../../internal/node/migrate.go), and [`inventory.go`](../../internal/node/inventory.go) add `opVerifyShards` (op 4), establishing this guarantee:

> A migration never routes a bucket to, or swaps a manifest onto, a copied version unless the destination holders have confirmed, and from then on keep, at least the write quorum of every stripe's shards — however long any node, the coordinator included, was stalled.

Verification runs after copy, during verify and catch-up (`Root`), and inside `Retire` before swapping. Each holder durably merges the staged or live record first — so its inventory expects the shard — before checking checksums. Stripes require `AckQuorum` (`k+1` default): below quorum, the step retries; with `< k` verified-plus-unreachable holders, the coordinator drops the staged version (compensating before flip, or re-copying after flip).

`Retire` deletes staged records after peers hold the swapped manifests and reports swaps to `CommitSink`. Four 3-seed tests in [`dst_migstall_test.go`](../../internal/node/dst_migstall_test.go) (`TestMigrationVerifyBelowKCompensates`, `TestMigrationVerifyBelowQuorumWaitsForRebuild`, `TestMigrationRetireBelowQuorumWaitsForRebuild`, and `TestMigrationRetireBelowKRecopiesAndNeverGoesLive`) fail if the threshold drops or the retire re-check is removed.

### Coverage holes, replay, and canaries

Auditing and mutation exposed three suite holes, each pinned by a canary:

1. **Fuzzed migrations moved nothing.** `fuzzOptions` ran 9 nodes (3 per region) at `4+2`, so routed bucket `m` could not place 6-shard stripes; all 234 initial fuzz runs migrated an empty bucket. Switching to 12 nodes (4 per region) at `2+1`, writing two warm-up objects before cycle 1, requiring `>= k` destination shards per pre-existing key, and keeping `TestCanaryFuzzRoutedBucketCannotPlaceShards` closed the hole.
2. **Timed-out starts treated as "nothing started."** `finishMigration` returned `nil` on `env.ErrTimeout`, leaving a started saga untracked. It now checks `coord.Engine().IDs()` after heal, awaits started sagas, and refreshes `n.region`, guarded by `TestNemesisAmbiguousMigrationStartIsTracked` and `TestCanaryNemesisForgottenAmbiguousMigrationFails`.
3. **Partition test required no successes.** E2 passed even when every split PUT and GET returned `ErrUnavailable`. It now requires surviving-side PUTs (`len(side) >= k+m`) and GETs (`>= k` pre-cut shards, including early reads) to succeed, guarded by `TestCanaryE2ObjectOpsUnavailableDuringSplitFails`.

Every repaired check keeps a canary: 15 Tier S canaries in [`canary_test.go`](../../test/e2e/canary_test.go), Tier R's E9 canary, `checkCanaryFailure`, and [`oracle_self_test.go`](../../test/e2e/oracle_self_test.go). Anti-vacuity guards stay exact per event or start at a seed floor: a sweep heuristic false-failed E7 `-seed=102` and was replaced by per-migration checks plus 10/20-seed totals; `checkE7AvailabilityFloor` starts at 10 seeds; and `internal/merkle`'s `TestLyingPeerDST` (seed `214339956433005`, 1/1,503 seeds) switched to exact per-seed checks plus a 10-seed floor.

Every failed individual `RequireDeterministic` Tier S scenario prints a replay line (aggregate sweep checks require rerunning the sweep):

```text
REPLAY: go test ./test/e2e -run '^TestE7NemesisHealingCyclesS$/^shard=1$/^seed=1$' -seed=1 -count=1
```

Sharding by `i mod 4` sent single-seed replays to `shard=0`, letting shards 1–3 pass empty. [`harness_test.go`](../../test/e2e/harness_test.go) now shards by `uint64(seed) % 4` and fails closed on zero subtests, and `TestReplayCommandsReproduceEverySeed` ([`replay_test.go`](../../test/e2e/replay_test.go)) re-runs every printed line across `DST_SEEDS=8` and E5 cells.

### Design choices and what each costs

- **Fast CI vs on-demand sweeps.** Sweeping all scenarios at 500 seeds took ~2.8 h before tuning. `seedsFor` ([`harness_test.go`](../../test/e2e/harness_test.go)) assigns shares of `DST_SEEDS` (`3/5` for E7 down to `1/25` for multi-MB E1) plus pinned seeds from [`testdata/seeds.txt`](../../test/e2e/testdata/seeds.txt). Setting `E2E_FULL_SEEDS=1` or `-seed` bypasses those shares, and `-race` runs 1 unpinned seed and every 8th E5 cell. Push CI ([`.github/workflows/ci.yml`](../../.github/workflows/ci.yml)) runs the build, static checks, and `go test -short` — trimming E5 from 78 to 10 cells on 1 seed and cutting `test/e2e` from 351 s to 73 s — while the full check suite, fuzzing, sweeps, and Tier R (`E2E_TIER_R=1`) run on demand in Docker. *Cost:* push CI covers only a fixed-seed slice.
- **Post-flip vs pre-existing metrics.** `dest_objects` and `dest_shards` count live objects and verified destination shards afterwards (including post-flip writes). `moved_objects` and `moved_shards` count only pre-existing objects that were live on the coordinator at migration start, along with their destination shards.
- **Tier S breadth vs Tier R OS boundaries.** Simulator sweeps test hundreds of seeds deterministically, while real processes test sockets, `-race`, signals, and `fsync` at lower concurrency.

### Testing on the simulator

On Tier S ([`simoracle_test.go`](../../test/e2e/simoracle_test.go)), four oracles run on every event: `Ledger` (`e2e/no-get-returns-wrong-bytes`), `watchDisk` (no deletion of winnable shards or commits after deletion), loss-declaration validity (checking `~lost/<v>` against holders' disks), and regional spread (`<= m` shards per region when capacity allows).

At heals and at the end of a run, `nodetest.Lineage` (`CommitSink`/`DiscardSink`) checks that every acknowledged write is current, migrated, superseded, or a discard loser. `Converged`, `checkLiveReadableOrLost`, and `checkOrphans` (no stray shard past `OrphanGrace + GCGrace + 10 s`) run after heal or grace. Both tiers check `RecentDiscards` and `len(RecentDiscards) == min(Discards, 64)` via `checkContests`.

[`nemesis_test.go`](../../test/e2e/nemesis_test.go) and [`e7_test.go`](../../test/e2e/e7_test.go) run two chaos drivers. `TestE7NemesisHealingCyclesS` drives 21 nodes through 4 cycles of 4 s chaos with 20 s `OrphanGrace`, 5 s `GCGrace`, and 2–5 faults per cycle beside 250 ms traffic. `FuzzClusterNemesis` runs 12 nodes (`2+1`), skipping inputs `> 64 KiB`; it takes its simulation seed from an 8-byte prefix (or uses seed `1` with the whole input if shorter than 8 bytes) and decodes the rest as the plan with `planFromBytes`, capping plans at ≤3 cycles and ≤8 ops. Nemesis plans are explicit data drawn from their own random stream (`e2e/nemesis-plan`), so a seed plus an explicit plan fully determines a run; mutating plan bytes leaves workload, network, and disk rolls unchanged and keeps a mutated input close to its parent. The fault budget keeps `k` verifiable shards per live stripe on untouched up holders, caps down or paused nodes at 3, and never wipes an active coordinator or sole metadata holder (`metadataElsewhere`).

`shrinkPlan` (`test/e2e/shrink_test.go`) is a delete-one shrinker that removes single chaos ops while a failure still reproduces, leaving a 1-minimal plan; `test/e2e/pinned_schedules_test.go` pins two shrunk schedules as Go literals (`pinnedMigrationUnderCrash` and `pinnedLoneWipe`). A separate, smaller fuzz target, `FuzzNodeOps` (`internal/node/dst_fuzz_test.go`), decodes the fuzz input into client operations (put, conditional put, delete, get), faults (crash/restart, pause/resume, link cut/heal), and time advances on a 6-node `2+1` cluster under a fixed seed, and checks the lineage and garbage-collection oracles, live-key readability, and last-writer-wins convergence after the heal.

## Key pieces in code

`availabilityReadClean` ([`test/e2e/nemesis_test.go`](../../test/e2e/nemesis_test.go)) voids a read only if it ended at or after the cycle's first network fault or node touch:

```go
func (n *nemesis) availabilityReadClean(k *Call) bool {
	if k.Size != -1 {
		return false
	}
	if n.netFault && k.Ended >= n.netFaultAt {
		return false
	}
	id := env.NodeID(k.At.ID)
	if n.touched[id] && k.Ended >= n.touchedAt[id] {
		return false
	}
	return true
}
```

`CodeEntries` ([`internal/storage/errors.go`](../../internal/storage/errors.go)) puts `CodeUnavailable` first so short-of-`k` reads encode as 99 (HTTP 503):

```go
func CodeEntries() []env.CodeEntry {
	return []env.CodeEntry{
		{Code: CodeUnavailable, Err: ErrUnavailable},
		{Code: CodeNotFound, Err: ErrNotFound},
		{Code: CodeCorrupt, Err: ErrCorrupt},
		{Code: CodeExists, Err: ErrExists},
		{Code: CodeInvalid, Err: ErrInvalid},
	}
}
```

`e5CellSeeds` ([`test/e2e/e5sim_test.go`](../../test/e2e/e5sim_test.go), `e5TrimStride = 8`) trims E5 to 10 cells under `-short` unless `-seed` or `E2E_FULL_SEEDS=1` is set:

```go
func e5CellSeeds(cell, cells int, short, race, explicitSeed, fullSeeds bool, seeds, pinned []int64) []int64 {
	trimShort := short && !explicitSeed && !fullSeeds
	if (race || trimShort) && cell%e5TrimStride != 0 {
		return nil
	}
	mine := e5Seeds(seeds, pinned, cell, cells)
	if trimShort && len(mine) > 1 {
		return mine[:1:1]
	}
	return mine
}
```

## What the tests show, and what they do not

Measured in the Docker `dev` container (Tier S virtual time; Tier R wall time, `-race` `objnode`).

| Scenario | Verified (Tier S / Tier R) | Not shown here |
|---|---|---|
| **E1** Put/get | **S** (100 seeds): 33 objects, 660 reads, ≤168 ms; multi-MB (20 seeds, 2 MiB+29): ≤1.18 s. **R**: 36 objects (incl. 3 MiB+29), 288 reads, 3 MiB put 1.96–2.22 s | Faulted reads (E2/E3/E7); missing-region spread; permanent-loss re-placement |
| **E2** Partition | **S**: 125 seeds: detect ≤10.0 s, converge ≤11.6 s, 9 PUTs ok, 13 discards, 0 lost; 126 seeds: 15 GETs ok. **R**: detect 21.8 s, converge 5.7 s, 5 PUTs, 15–16 GETs ok, 10 discards, 0 lost | Cuts past `OrphanGrace` ([The Object Store and Sync Engine](07-object-store-and-sync-engine.md)); asymmetric cuts (E7); read-your-writes while split |
| **E3** Bit-rot | **S** (125 seeds): 20–28 rotted/seed, repair p50 1.24 s (reads)/2.0 s (idle), rebuilt/damaged 1.000, moved/damaged ≤5.02; `scenarioAbsenceShortOfLoss`. **R**: 23 shards, 1.4 s, 148,302 B rebuilt | Metadata/saga-log rot; rot `> m`; wire repair bytes on Tier R |
| **E4** Migration | **S**: 52 seeds at 500; 25-seed baseline p50 24.8 s/max 26.9 s, source-empty check; stalled-coordinator test (`OrphanGrace`+10 s). **R** (`2+1`): 10.5 s, 97 calls, 13 objects | Dueling migrations ([Sagas](06-sagas.md), [The Object Store and Sync Engine](07-object-store-and-sync-engine.md)); stalled coordinator on Tier R |
| **E5** Rollback | **S** (78 cells): 202 runs at 500 seeds (280 with seed 1 pinned), p50 11.4 s/max 16.9 s. **R** (`2+1`, 24 objects): kill target 7.4 s, kill coordinator 5.2 s | Unreturned coordinator; organic copy failures on Tier R (blocklist-forced) |
| **E6** Crash/wipe | **S** (125 seeds): 24 writes acked, rejoin p50 5.1 s, refill p50 2.2 s, 0 lost. **R**: incarnation 0→2, rejoin 3.4 s, 18-shard refill 2.3 s | Tier R catch-up checked only against prior shards (manifests unread over HTTP); torn crashes (E5) |
| **E7** Nemesis | **S**: 300 seeds (1,200 heals): 7–18 faults/seed, converge p50 7.6 s/max 26.2 s; 301 seeds: `availability_gets` 6–42 (p50 20, floor 10/seed), `dest_objects` 0–19 (`dest_shards` 0–114), `moved_objects` 0–15 (`moved_shards` 0–90); 0 lost | Mid-run clock steps; faults past budget; metadata/saga-log rot |
| **E8** Metadata | **S** (250 seeds, ±2 s skew): 25 split edits, 15 current, 8 discards, 6 stale ETags refused, converge ≤10.6 s. **R**: 22 acked (15 current, 7 logged), converge 4.5 s, 6 refused | Matching quota writes to discards (`QuotaInfo` lacks ETag) |
| **E9** Shutdown | **R** only: SIGTERM under load; exit 1.28–1.57 s (status 0, `goroutines left at exit: 0`), 7–8 in-flight finished, 0 failed, 24–34 acked read back | Internal cancellation ([The Object Store and Sync Engine](07-object-store-and-sync-engine.md)); stalled-disk shutdown |

- **Fuzz, sweeps, and checks.** All 15 fuzz targets passed with 0 crashers: four headline targets ran for 15 min (up to 1.64 M execs; `FuzzClusterNemesis` hit 234 pre-repair and 287–384 in 120 s post-repair, with its 18-input corpus exercising `dest_objects=5`, `dest_shards=15`, `moved_objects=4`, and `moved_shards=12`), and the remaining targets ran for 5 min. An on-demand sweep (base `9000001`) ran eight simulator packages cleanly (332–5,000 seeds; 199 E7 seeds); `internal/saga/sagasim` has no seed-sweeping tests. Tier R (13 tests, 242 s) passed standalone five times and after a 10-minute preload, but hit 1 s shard-timeout 503s after an hour-long sweep (cause unestablished), so the full check suite runs Tier R first (`-race` `test/e2e` needs `-timeout 20m`+).
- **Adversarial suites.** Independent passes — covering long schedules, a 30-wave soak, `ENOSPC` tmpfs, malformed inputs, and the startup contract — caught two harness bugs (nemesis settle accepted any non-PUT error, and the real cluster accepted a failed node), plus the stalled-coordinator defect and replay-sharding bug, leaving 0 broken claims.

### Narrowed claims

None.

### What the tests do not prove

- **Single-disk metadata ack.** Metadata and manifests acknowledge after one local `fsync` ([Optimistic Concurrency Control](05-optimistic-concurrency-control.md)). Losing that disk before anti-entropy copies the write loses it unrecorded. Two canaries cover this case with the lone-holder wipe guard disabled: `TestCanaryE7WipingTheOnlyCopyOfAnAcknowledgedWriteIsCaught` replays the hand-shaped 2-op schedule `pinnedLoneWipe` under seed `11` (a manifest write after cutting a region), while `TestCanaryE7OrganicLoneWipeTrajectoryIsCaught` keeps the fuzzer's original 15-op organic trajectory from E7 seed `166963932986536` (a tag write under the pre-split run-stream scheme, checked against drift by `organicLoneWipePlan`).
- **Unreturned coordinator and frame cap.** A coordinator that never returns leaves its saga unfinished; the guarantee covers returning coordinators only. Whole-bucket migration messages cap at 16 MiB.
- **Real-process write concurrency.** Tier R caps in-flight PUTs at 1 per cluster outside E9 (4). Running 4 concurrent PUTs across 9 `-race` processes on a small machine hits `objnode`'s fixed 1 s `RequestTimeout` (503) until a timeout flag exists.
- **Static clocks and partition reads.** The simulator models static skew and drift only, not mid-run clock steps. While split, E2 promises valid bytes, `ErrUnavailable`, or `ErrNotFound`, with no read-your-writes promise during a partition.

## Go deeper in the repo

- **Harness/oracles:** [`cluster_test.go`](../../test/e2e/cluster_test.go), [`api_test.go`](../../test/e2e/api_test.go), [`simcluster_test.go`](../../test/e2e/simcluster_test.go), [`simoracle_test.go`](../../test/e2e/simoracle_test.go), [`harness_test.go`](../../test/e2e/harness_test.go), [`realcluster_test.go`](../../test/e2e/realcluster_test.go), [`internal/nodetest/lineage.go`](../../internal/nodetest/lineage.go), [`internal/noderuntime/e2efault.go`](../../internal/noderuntime/e2efault.go).
- **Scenarios/fuzz/canaries/replay (`test/e2e/`):** [`scenario_e1_test.go`](../../test/e2e/scenario_e1_test.go)–[`scenario_e4_test.go`](../../test/e2e/scenario_e4_test.go), [`scenario_e6_test.go`](../../test/e2e/scenario_e6_test.go), [`e5sim_test.go`](../../test/e2e/e5sim_test.go), [`nemesis_test.go`](../../test/e2e/nemesis_test.go), [`e7_test.go`](../../test/e2e/e7_test.go), [`migstall_test.go`](../../test/e2e/migstall_test.go), [`absence_test.go`](../../test/e2e/absence_test.go), [`tiers_test.go`](../../test/e2e/tiers_test.go), [`tierr_test.go`](../../test/e2e/tierr_test.go), [`canary_test.go`](../../test/e2e/canary_test.go), [`oracle_self_test.go`](../../test/e2e/oracle_self_test.go), [`replay_test.go`](../../test/e2e/replay_test.go), [`testdata/seeds.txt`](../../test/e2e/testdata/seeds.txt).
- **Fixes/CI:** [`internal/storage/errors.go`](../../internal/storage/errors.go), [`internal/storage/httpapi/http.go`](../../internal/storage/httpapi/http.go), [`internal/node/codes_test.go`](../../internal/node/codes_test.go), [`internal/node/meta.go`](../../internal/node/meta.go), [`internal/node/migrate.go`](../../internal/node/migrate.go), [`internal/node/inventory.go`](../../internal/node/inventory.go), [`internal/node/dst_migstall_test.go`](../../internal/node/dst_migstall_test.go), [`.github/workflows/ci.yml`](../../.github/workflows/ci.yml).

```sh
docker compose run --rm dev go test -short -count=1 ./test/e2e
docker compose run --rm -e E2E_TIER_R=1 dev go test ./test/e2e -run 'R$|TierR|DefaultBuild|CanaryE9' -count=1 -v -timeout 40m
docker compose run --rm dev go test ./test/e2e -run '^$' -fuzz '^FuzzClusterNemesis$' -fuzztime 120s -fuzzminimizetime 5s
```

## Sources and further reading

- **Kyle Kingsbury, Jepsen analyses.** Nemesis schedules and what passing runs do and do not prove.
- **Will Wilson (2014) and Jingyu Zhou et al., "FoundationDB" (SIGMOD, 2021).** Full-store simulation, replay, sweeps.
- **TigerBeetle VOPR write-ups.** Fault-budgeted simulation with continuous oracles.
- **Ding Yuan et al., "Simple Testing Can Prevent Most Critical Failures" (OSDI, 2014).** Error-handling outages and untested fault combinations.
- **Go documentation, "Go Fuzzing" (`testing.F`).** Coverage-guided mutation, minimization, structured plans from bytes.

## The C4 diagrams this chapter adds

This chapter adds no new containers or component diagrams; it extends existing relationships in six diagrams:

- **[Diagram 3 — Container, runtime and environment view](../../docs/c4/03-container-runtime.md)** and **[Diagram 1 — System Context](../../docs/c4/01-system-context.md):** add the end-to-end suite (`test/e2e`, running the same scenarios on the simulator and on real `objnode` processes over HTTP) as part of `DST harness -> Node core` in Diagram 3 (relationship 21) and the 21-node, three-region simulated cluster scenarios in Diagram 1 (relationship 5).
- **Migration shard verification (`opVerifyShards`):** adds peer shard verification during migration to relationship 3 of [Diagram 1 — System Context](../../docs/c4/01-system-context.md), relationship 14 of [Diagram 2 — Container, domain view](../../docs/c4/02-container.md), relationship 20 of [Diagram 7 — Component: occ](../../docs/c4/07-component-occ.md) (merging the record carried by a shard check), relationship 9 of [Diagram 8 — Component: saga](../../docs/c4/08-component-saga.md) (write-quorum holder checks before staging a copy, before building the target root, and inside `Retire`), and relationship 12 of [Diagram 9 — Component: storage](../../docs/c4/09-component-storage.md) (reading blobs from `ChunkStore` to verify copied shard checksums).
