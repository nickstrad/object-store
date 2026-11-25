# 11 — DST fuzz follow-ups (test-only)

Build seat: Opus 5.5, 2026-11-25. Branch `work/dst-fuzz-followups`, based on main
`94d2b21`. Source: section A (proposals 1–3) of
`/root/runs/video-yMYBCxrRJyo-dst-analysis.md`.

All changes are `_test.go` files under `test/e2e/` and `internal/node/`. There are no
product-code changes and nothing under `internal/sim/` (freeze-0b) changed. Not merged
or pushed.

| Commit | Item | Subject |
| --- | --- | --- |
| `291205a` | 1 | e2e: Seed FuzzClusterNemesis from an 8-byte input prefix |
| `83726be` | 2 | node: Add FuzzNodeOps with client ops and faults in the fuzz input |
| `aaac792` | 3b | e2e: Add a delete-one shrinker for nemesis plans |
| `f3b6c06` | 3a | e2e: Draw nemesis plans from their own stream |
| `ea0316b` | 3c | e2e: Pin a shrunk migration-under-crash schedule as explicit data |

Each intermediate commit was checked out in a scratch worktree and passed `go vet ./test/e2e`.

## Item 1 — FuzzClusterNemesis seed prefix (complete)

Changed: `test/e2e/e7_test.go`.

- `fuzzInput(data) (seed, planBytes)` is the single place the mapping lives. If
  `len(data) >= 8`, the seed is `int64(binary.LittleEndian.Uint64(data[:8]) >> 1)` and
  the plan is `data[8:]`. A shorter input gets seed 1 and the whole input as its plan.
  `runFuzzInput`, `checkFuzzCorpus` (failure message) and the `FuzzClusterNemesis`
  failure message all go through it and print the derived seed. `fuzzSeed` and the
  `hash/fnv` import are gone.
- `fuzzSeeded(seed, plan...)` builds an input with an explicit prefix. It is used by the
  corpus and by `TestFuzzInputSeedPrefix`, a new unit test. That test checks the
  round-trip, that mutating a plan byte keeps the seed, and that short inputs get seed 1.
- I checked the analysis's claim: there is no `test/e2e/testdata/fuzz/` directory
  (`testdata/` holds only `seeds.txt`), and the corpus is built in code (`fuzzCorpus()`).
  The other `fuzzSeed` symbols in the repo are unrelated helpers with the same name in
  other packages (`internal/occ/encoding_test.go`, `internal/erasure/fuzzseeds_test.go`).
  The ones under `agent_work/adversarial/07-e2e/fixture/` are a frozen copy that is not
  compiled into the package. No committed crasher depended on the old FNV mapping.

Corpus adjustments:

- The three entries shorter than 8 bytes (`{}`, `{0}`, `{2,0xff,0,0,0}`) are unchanged
  and now run under seed 1.
- Every other entry keeps its exact `planFromBytes` bytes behind an explicit 8-byte
  prefix: the 12 per-kind entries use seeds 4..15, and the three crafted multi-op
  entries use seeds 16, 17 and 18. Without the prefix, the 9-byte per-kind entries would
  have spent 8 bytes on the seed and kept only one plan byte.

`TestFuzzClusterNemesisCorpusMovesShards`, before → after:

| Measure | Before | After |
| --- | --- | --- |
| warm_m_ok | 36 | 36 |
| puts_m | 23 | 36 |
| puts_m_ok | 17 | 28 |
| migrations_completed | 2 | 2 |
| dest_shards | 15 | 18 |
| moved_objects | 4 | 4 |
| moved_shards | 12 | 12 |

The corpus also runs in `TestCanaryFuzzRoutedBucketCannotPlaceShards` (both subtests
pass).

## Item 2 — FuzzNodeOps (complete; rate below the "hundreds" goal)

Changed: new file `internal/node/dst_fuzz_test.go` (package `node_test`).

Design:

- **Harness.** It reuses `newHarness` from `helpers_test.go`, which already takes a node
  count and a config. So there is no separate lean runner, and the Lineage ack oracle,
  the gcOracle invariant (`node/no-shard-of-a-possible-winner-deleted`) and the
  `onCommitLoss` oracle all come along unchanged.
- **Cluster.** 6 nodes in 3 regions with `smallLayout()` (K=2, M=1, 4 KiB stripes) and
  `partitionConfig()` gossip timings. The seed is fixed at 1 (`fzSeed`). I tried 3 nodes
  first. A put needs all k+m=3 shards durable, so with 3 nodes any single fault made
  every write fail. Six nodes leave three holders while one node is faulted.
- **Vocabulary.** 3 bytes per op (kind, node, arg), at most 32 ops; trailing bytes are
  ignored, so decoding is total and modulo-based like `ScheduleFromBytes`.
  - Client ops: put, cond-put (If-None-Match, or If-Match on the last acknowledged etag
    when `arg&0x80`; `storage.Condition` is the mechanism the node API and unit tests
    use), delete and get. They go through the chosen node, on 4 keys, with payloads of
    1, 64, 700 or 4097 bytes. Each op's body starts with its op index, so contents are
    distinct.
  - Faults: crash/restart toggle, pause/resume toggle, and a two-way link cut/heal
    toggle (`SetLinkLoss` both directions). These are the fault kinds
    dst_crash/dst_partition inject, minus wipe; wipe is outside the no-budget oracle
    this target uses.
  - Advance: runs the sim for (1 + arg%16) × 100 ms.
- **Timing.** Ops apply at the current virtual time and only advance moves the clock,
  so "put, then crash its entry node" puts the fault on top of the in-flight write.
- **Abandoned calls.** A call whose entry node crashes never calls back, because the
  process is gone. The runner tracks in-flight calls per entry node and abandons them on
  crash. A pause only delays them.
- **Per-op checks.** Errors are checked against an allow-list (`allowedFzError`);
  `storage.ErrCorrupt` is never allowed. Every successful get must return bytes that
  some put wrote to that key.
- **Post-heal checks.** After `HealAll`, the runner waits until all calls have completed
  and all 6 nodes have converged on metadata and membership, then checks:
  - `h.acks.Check` over the bucket's manifest keys.
  - LWW convergence (`checkFzWinners`): the converged record of each key must be the
    one committed version that no other committed version covers or follows in LWW
    order. This is the same "beaten" rule the gcOracle uses. Every node is then read:
    a live winner must return exactly the winner's bytes, and a tombstone or
    never-committed key must read as not found.
  - `h.checkLiveReadableOrLost`.
- **Fuzz loop.** Each input runs once followed by `Verify`, to keep the rate up.
- **Seed corpus.** Seven `f.Add` entries. Between them they cover every op kind, an
  If-None-Match race on k1 from n000 and n003 (both acknowledged, then resolved by LWW
  with discards), an If-Match refused on the etag of a key deleted just before, a crash of the entry node during
  its put (abandoned), and pause plus link cut overlapping writes to one key from both
  ends.
- **Plain tests.** `TestNodeOpsCorpus` runs the corpus with `RequireDeterministic` (two
  runs, digests compared). It asserts that every kind decoded and that each outcome
  occurred at least once: acked, cond-acked, cond-refused, deleted, getOK, faults,
  abandoned, discards, final-live and final-absent. `TestFzOpsFromBytesTotal` checks
  that decoding is bounded and in range.
- **Mutation check.** A temporary run (not committed) inverted the winner rule;
  `TestNodeOpsCorpus` then failed with "k1 did not converge to its last-writer-wins
  winner".

Measured rate (4-core droplet, 4 fuzz workers, nothing else running):

| Run | Executions | Seconds | Rate |
| --- | --- | --- | --- |
| `-fuzz '^FuzzNodeOps$' -fuzztime 60s` (gate command) | 5,371 | 60 | ≈ 89/s average |
| same, plus `-fuzzminimizetime 10x` | 5,673 | 60 | ≈ 95/s |
| first 15 s probe during development | 2,880 | 15 | ≈ 190/s |

In the gate run, the 3-second windows ranged from 0 to 361/s. The 0/s windows are the
engine minimizing new-interesting inputs (21 new). With minimization capped, the rate
stayed at about 95/s while 331 new-interesting inputs were found.

**The analysis's goal of hundreds of executions per second is not met on this machine.**
The sustained rate is about 90–95/s, roughly 350× the FuzzClusterNemesis rate below.
Short corpus inputs cost about 10 ms each on one core. Mutated inputs run longer, since
up to 32 ops with advances of up to 1.6 s add up to longer virtual windows. I did not
tune the target toward empty inputs. The levers, if the rate matters more than reach,
are fewer max ops, a smaller advance cap, or 3 nodes (which loses writes under any
fault).

## Item 3 — explicit plans and a delete-one shrinker (complete)

No stop line was hit. Nothing needed changes to `internal/sim` or to non-test code, and
no existing assertion was weakened. Two canaries had their input (seed or schedule)
changed so they keep their assertions; details under (a).

### (a) Decoupling plan generation from the run stream

Changed: `test/e2e/nemesis_test.go`, `e7_test.go`, `canary_test.go`.

- **Stream usage before the change.** `newNemesis` made one stream `r` =
  `sim.NewStream(seed, "e2e/nemesis")`. `traffic()` draws keys, op mix, payload sizes and
  entry nodes from it. `apply()` draws from it through `n.entry()` (the migration
  coordinator). `run()` uses it only through those two; its warm-up has its own stream,
  `e2e/nemesis-warm`. The `randomPlan(n.r, ...)` call sites ran inside the `runNemesis`
  plan callback, after `newNemesis` and before `n.run`, so generating a plan advanced
  `r` before any traffic.
- **Change.** The nemesis gains `planR = sim.NewStream(seed, "e2e/nemesis-plan")`. All
  four `randomPlan(n.r, ...)` call sites (E7 sweep, and three in canary_test.go) now use
  `n.planR`. `r` is untouched by plan generation, so (seed, explicit plan) determines a
  run.
- **Proof.** `TestNemesisPlanStreamLeavesRunStreamAlone` runs seed 5 two ways: with
  `randomPlan(n.planR, 2, e7Chaos)` generated inside the run, and with the same plan
  drawn from the stream outside and passed in as explicit data (under
  `RequireDeterministic`). It requires the two plans to be equal and the event and state
  digests to be identical. Under the old scheme the digests would differ.
- **Stats.** `nemesisStats.appliedKind [opKinds]int` now counts applied ops per kind.
- **Pinned seeds** in `test/e2e/testdata/seeds.txt` (left untouched; the file is never
  pruned). Both seeds still run in every E7 sweep and pass, but their trajectories have
  changed:
  - `166963932986536`: a wipe destroyed the only copy of an acknowledged write. It no
    longer replays that schedule. The defect is covered by the canary
    `TestCanaryE7WipingTheOnlyCopyOfAnAcknowledgedWriteIsCaught`. That canary itself
    replayed this seed, and under the new stream it passed with the planted fault on, so
    it had to be repinned (below). Its control is the new
    `TestPinnedLoneWipeIsSkippedByTheGuard`.
  - `1`: the stricter C7 settle caught `ErrUnavailable`+`ErrNotFound` misencoded as
    `CodeNotFound`. This is covered seed-independently by
    `TestJoinedUnavailablePrecedesEveryShardCause` (`internal/node/codes_test.go`, the
    regression test for the code-table precedence fix) and by
    `TestNemesisSettleValidatesTerminalErrorsForEveryOp` (the settle contract).
- **Canaries whose input decayed, and what I did.** In both, the assertion strings and
  checks are unchanged.
  - `TestCanaryE7WipingTheOnlyCopyOfAnAcknowledgedWriteIsCaught`. Seeds 1..199 with
    `randomPlan` produced no hit. I wrote a 20-op source plan, `cutThenWipePlan` (each
    cycle cuts region ci%3 at 0 s and wipes four of its nodes at 3.5 s). With the guard
    off it hit at seed 11 (seeds 1..12 tried). I shrank it against the canary's own
    failure match to 2 ops in 22 runs: cut r0 at 0 s, then wipe node index 6 (n006, in
    r0) at 3.502 s. The canary now replays `pinnedLoneWipe` under seed 11 and still
    catches "acknowledged version … of m001 (written on n006) … on no discard record".
    The guard-on control passes with the wipe skipped by the budget (0 wipes applied).
  - `TestCanaryE7CompletedMigrationMissingPreExistingShardsFails`. Seed 2's new plan no
    longer completes a migration. I moved it to seed 1; seeds 1, 3, 4, 6, 7, 9, 10, 16
    and 17 of 1..24 all reproduce. The comment records why.

### (b) Delete-one shrinker

Changed: new file `test/e2e/shrink_test.go` (package `e2e`, like every file there).

- `shrinkPlan(p, holds)` follows mini-gateway's `sim.Shrink`. It works on a deep copy
  (`clonePlan`) over the flattened op list (cycle by cycle, plan order) and deletes
  single ops while `holds` is true, until a full pass removes nothing.
- Cycles and their chaos windows always stay, so a cycle may end up empty. Relative op
  order within a cycle is preserved; `run()` stable-sorts by `at` anyway.
- `planLiteral` prints a plan as a Go literal.
- `TestShrinkPlanIsOneMinimal` uses two synthetic predicates: a monotone one (24 ops
  down to 2) and a non-monotone one (an even, non-zero number of rots plus a pause;
  24 ops down to 7). For each, it asserts that the predicate still holds, that the
  result is 1-minimal (every single deletion breaks the predicate), the exact expected
  size, that cycles and chaos windows are kept, and that the input is unmutated (deep
  compare against a snapshot).

### (c) End-to-end pinned schedules

Changed: new file `test/e2e/pinned_schedules_test.go`.

- **`pinnedMigrationUnderCrash`** (seed 7). The predicate is `migrationUnderCrash`: on
  the 12-node 2+1 fuzz cluster with warm-up, every invariant holds (`Verify`), a
  migration of bucket m completes, it moves more than 0 pre-existing shards, and at
  least one node crash is applied (`appliedKind`).
  - Source: `paddedMigrationUnderCrashPlan`, which is seed 7's three cycles from the
    plan stream, each padded with a migration, a crash, a later restart and a pause:
    28 ops.
  - Shrunk to 2 ops in 30 runs (about 80 s): cycle 2 migrates at 500 ms and crashes
    node index 3 at 1 s; cycles 0 and 1 are empty.
  - `TestPinnedMigrationUnderCrash` replays the literal under `RequireDeterministic` and
    asserts the predicate: crashes=1, migrated=1, moved_shards=18.
- **`pinnedLoneWipe`** (seed 11), described under (a). It is the schedule behind the
  repinned canary.
- **Provenance and regeneration.** Each literal's comment records its source, seed,
  predicate and shrink counts. `TestShrinkPinnedSchedules` reruns both shrinks from
  their source plans. It is gated by `E2E_SHRINK_DEMO=1` because it takes about 90 s,
  and it fails if the result differs from the pinned literal. Last run: both reproduced
  exactly (28→2 in 30 runs, 20→2 in 22 runs).

## Gates

All gates pass.

| Gate | Result |
| --- | --- |
| `go build ./...` | pass |
| `go vet ./...` | pass |
| `gofmt -l internal test cmd` | empty |
| `go test ./internal/sim/... ./internal/node/ -count=1` | pass (sim 17.7 s, simtest 0.04 s, node 127 s) |
| `go test ./test/e2e/ -count=1 -run 'TestFuzzClusterNemesisCorpus\|TestFuzzInputSeedPrefix\|TestE7\|TestCanary\|TestNemesis\|Shrink\|Pinned\|Deterministic'` | pass, 56 s; every canary, E7 (default 3 seeds), and the new tests. `TestShrinkPinnedSchedules` skipped (gated); `TestCanaryE9A…` skip is pre-existing |
| Wider E7 sweep, `DST_SEEDS=60 -run '^TestE7NemesisHealingCyclesS$'` | pass: 37 seeds (2 pinned + 3/5 of 60), 0 failures, sweep floors held; migrations_completed p50 1, max 4 |
| `E2E_SHRINK_DEMO=1 -run '^TestShrinkPinnedSchedules$'` | pass, both literals reproduced |
| detlint, gate-equivalent package set (`detlint_dirs` from gate.sh: 12 packages, 81 files, non-test) | clean (exit 0). The gate excludes `_test.go` by design, and every change here is a test file, so the gate does not cover them |
| detlint `-tests` on `internal/node` (informational) | no finding in `dst_fuzz_test.go`. 25 pre-existing findings in other node test files (e.g. `prop_test.go:164` maprange) |

Fuzz measurements (4 workers, run serially with nothing else on the machine):

| Target | Command | Executions | Rate |
| --- | --- | --- | --- |
| `FuzzClusterNemesis` (after the seed fix) | `-fuzz '^FuzzClusterNemesis$' -fuzztime 120s` | 61 (+18 baseline) | ≈ 0.5/s |
| `FuzzNodeOps` | `-fuzz '^FuzzNodeOps$' -fuzztime 60s` | 5,371 | ≈ 89/s |

FuzzClusterNemesis with `-fuzzminimizetime 5s`, matching the knowledge entry's earlier
figure of 384 executions in 120 s:

- First attempt: stopped at 51 s with "fuzzing process hung or terminated unexpectedly:
  exit status 2" and wrote `testdata/fuzz/FuzzClusterNemesis/5d51b328825395d7`. That input
  (seed prefix plus a 9-byte plan) passes when replayed alone, in 1.19 s. No panic text
  appeared. Go's fuzz engine starts workers without stdout/stderr. The review (Fable)
  identified the likelier mechanism: the engine's 10-second per-execution watchdog
  (`panic("deadlocked!")`, never printed) - a ~1.2 s execution under heavy concurrent
  load can cross 10 s of wall time; a kernel out-of-memory kill would surface as
  `signal: killed`, not exit status 2. The droplet had 7.9 GB, no swap, and about
  3.8 GB in use by other processes. The cause is unconfirmed (nobody captured the
  worker's stderr), but it is consistent with machine contention, not this change. The input was not
  committed; it is kept at `/tmp/dst-fuzz-followups/saved-fuzz-input/`.
- Second attempt: passed, with 143 executions in 120 s (≈ 1.2/s) and 55 new-interesting
  inputs.

I did not run the old code at the same settings, so the drop from 384 executions has no
cause I can show. It is consistent with minimization taking most of the time (55 new
inputs × up to 5 s each, across 4 workers), but that is not established.

For comparison, the Chunk 7 hardening run of FuzzClusterNemesis recorded 0.26/s. The
seed fix makes mutations local; it was not expected to make a run cheaper, and it
didn't. Most of the 120 s went to the engine minimizing its 5 new-interesting inputs, as
the long 0/s stretches in the log show. The FuzzNodeOps runs used the fuzz cache left by
the development probe (11 cached inputs plus the 7 seeds, hence 18 baseline).

## Knowledge

`docs/knowledge/chunk-07-e2e.md` was updated in its own commit with the fuzz seed prefix,
the plan stream and pinned schedules, FuzzNodeOps, the decayed pinned seeds and the
repinned canary, the new fuzz rates, and a pitfall about silent fuzz-worker deaths.

## Follow-ups (not done, outside this brief)

- `book/chapters/08-end-to-end-and-hardening.md:240` still ties
  `TestCanaryE7WipingTheOnlyCopyOfAnAcknowledgedWriteIsCaught` to seed `166963932986536`.
  The canary now replays `pinnedLoneWipe` under seed 11. This is reader-facing prose, so it
  is left for the owner.

- If the FuzzNodeOps rate matters more than its reach, try a 16-op cap or a smaller
  advance cap and measure again.
- `TestShrinkPinnedSchedules` is the template for turning any future failing E7 seed into
  an explicit pinned schedule: build a source plan, shrink it against the failure match,
  and pin the literal beside a control test.

## Review outcome

Fable review: PASS (`agent_work/11-dst-fuzz-followups/review.md`). Five nits; the two
factual ones (the fuzz-worker watchdog mechanism; the refused If-Match description)
are corrected above and in `docs/knowledge/chunk-07-e2e.md`, and the seeds claim there
is scoped to the sweep. The rest are recorded in the review for the owner, including
whether to keep the pre-change wipe trajectory as a second canary.
