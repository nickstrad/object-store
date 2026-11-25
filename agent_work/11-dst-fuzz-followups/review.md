PASS

# Review: DST fuzz follow-ups (`work/dst-fuzz-followups`, 94d2b21..411542e)

Review seat: Fable (`claude-fable-5-2`), 2026-11-25. Builder: Opus 5.5.

All three items do what the brief asked, the scope constraints hold, and every gate I
ran passed. Five nits follow at the end; none blocks landing.

The machine was busy throughout (load average 10–14 on 4 cores, from mini-gateway
scenario tests and other agents), so my timings are pessimistic.

## Scope

- **Changed files:** eight, all `_test.go`, the notes, or `docs/knowledge/chunk-07-e2e.md`.
  No product code, nothing under `internal/sim/`, no `go.mod` change.
- **Assertions:** no existing assertion was weakened. The only edits to existing tests
  are the stream switch (`n.r` → `n.planR`), an additive `appliedKind` counter, and
  the two repinned canaries.
- **`TestCanaryE7WipingTheOnlyCopyOfAnAcknowledgedWriteIsCaught`:** only the input changed.
  - It still runs `e7Options()` with `n.loneWipe = true` through `runNemesis` and
    `expectCanaryFailure`.
  - The match string is now the constant `loneWipeCaught`, whose value is
    `"on no discard record"`, the same string as before. So "byte-identical" is true of
    the value, not of the source line.
  - The schedule is the explicit `pinnedLoneWipe` under seed 11 instead of
    `randomPlan` under seed 166963932986536.
- **`TestCanaryE7CompletedMigrationMissingPreExistingShardsFails`:** the diff is
  `seed = 2` → `seed = 1`, `n.r` → `n.planR`, and a comment. The assertion
  `"left pre-existing object"` is untouched.
- **Decay claims:** both confirmed with temporary probes, since removed.
  - Seed 2 on the new stream gives "the scenario passed with the planted fault on".
  - Seed 166963932986536 with `planR` and the guard off also passes, so the repin was
    needed.

## Item 1: seed prefix

- `fuzzInput` (`test/e2e/e7_test.go:159`) is the single helper and matches the brief
  exactly: 8 or more bytes give `int64(LE64(data[:8]) >> 1)` and `data[8:]`; fewer give
  seed 1 and the whole input.
- `runFuzzInput`, `checkFuzzCorpus` and the `FuzzClusterNemesis` failure message all go
  through it and print the derived seed. `fuzzSeed` and the FNV import are gone.
- Every corpus entry of 8+ bytes keeps its plan bytes unchanged behind `fuzzSeeded`; the
  three short entries are untouched.
- The thresholds in `checkFuzzCorpus` are not in the diff, so they are unchanged.
- My corpus run: warm_m_ok 36, puts_m_ok 28, migrations 2, dest_shards 18,
  moved_shards 12, matching the notes.

## Item 2: FuzzNodeOps

- **Decoder:** `fzOpsFromBytes` is total and bounded: 3 bytes per op, kind and node
  taken modulo, at most 32 ops, trailing bytes ignored.
- **Vocabulary:** put, conditional put (If-None-Match, or If-Match on the last
  acknowledged etag), delete, get, crash/restart, pause/resume, two-way link cut/heal
  and advance are all present.
- **Seed:** fixed at `fzSeed = 1`; only the op list varies.
- **Oracles:** it reuses `newHarness`, so the Lineage ack oracle, the gcOracle invariant
  and `onCommitLoss` come along unchanged, plus `checkLiveReadableOrLost`.
- **Convergence:** `checkFzWinners` requires the converged record to be the unbeaten
  committed version, then reads every key from all six nodes for exact bytes or
  not-found.
- **Gets:** every successful mid-run get must return bytes some put wrote to that key.
- **Plain test:** `TestNodeOpsCorpus` runs each entry under `RequireDeterministic` and
  fails unless every kind decoded and ten outcome counters are all non-zero.
- **Not vacuous:** my run shows real outcomes, for example corpus[3] with 3
  acknowledged conditional puts and 8 discards, corpus[4] with an abandoned put, and
  corpus[6] with a refused conditional put and 20 discards.

**Rate.** My 30 s run made 1,778 executions with no failures.

| Measure | Value |
| --- | --- |
| Baseline (370 cached inputs) | 7 s, about 53/s |
| Fuzzing phase | about 24 s, about 74/s |
| Whole run | about 59/s |
| 3-second windows | 0 to 281/s |

- The builder's 89/s on an idle machine is credible. The corpus test costs about
  12 ms per run on one core, and my contended figure sits a little below theirs.
- The analysis's goal of hundreds per second is not met as a sustained rate. The notes
  say so plainly and the target was not hollowed out to inflate it.
- Execution alone does reach hundreds per second in bursts; the 0/s windows are the
  engine minimizing new inputs.
- The analysis said to drop the proposal if the rate could not be reached, and the
  brief said to land with an honest flag. Whether about 90/s is worth keeping is the
  owner's call; it is roughly 350 times the cluster target's rate.

## Item 3: plan stream, shrinker, pinned schedules

- **Decoupling:** `planR` is `sim.NewStream(seed, "e2e/nemesis-plan")` and all four
  `randomPlan` call sites use it.
- **Proof:** `TestNemesisPlanStreamLeavesRunStreamAlone` compares in-callback
  generation against the same plan passed as explicit data, under
  `RequireDeterministic`, and requires equal plans and equal digests.
- **Proof is not vacuous:** two temporary probes showed the digests are sensitive.
  - One extra draw on `n.r` before the run changes the digests.
  - The old scheme (`randomPlan(n.r)` in the callback versus the same plan explicit)
    gives different digests, so the test would fail on the old code.
- **Shrinker:** `shrinkPlan` is a faithful delete-one-until-fixpoint over the flattened
  op list. It works on a deep copy and keeps every cycle and chaos window.
- **Unit test:** `TestShrinkPlanIsOneMinimal` checks every single deletion of the
  result, the exact expected size, and the input against a snapshot, for a monotone
  and a non-monotone predicate (24 → 2 and 24 → 7).
- **Pinned literals:** both carry provenance, and each is replayed by a test asserting
  the predicate it was shrunk against.
  - `TestPinnedMigrationUnderCrash`: crashes=1, migrated=1, moved_shards=18.
  - The wipe canary, with its control `TestPinnedLoneWipeIsSkippedByTheGuard`.
- **Provenance reproduced:** I ran `E2E_SHRINK_DEMO=1 TestShrinkPinnedSchedules`. Both
  shrinks reproduced the committed literals exactly (28 → 2 in 30 runs, 20 → 2 in
  22 runs; 92 s).
- **Pinned-seed story:** accurate. `seeds.txt` is untouched, and
  `TestJoinedUnavailablePrecedesEveryShardCause` (`internal/node/codes_test.go:70`) and
  `TestNemesisSettleValidatesTerminalErrorsForEveryOp`
  (`test/e2e/oracle_self_test.go:281`) both exist.

## Gates I ran

| Gate | Result |
| --- | --- |
| `go build ./...`, `go vet ./...` | pass |
| `gofmt -l` on the changed test files | empty |
| `go test ./internal/node/ -run 'TestNodeOpsCorpus\|TestFzOpsFromBytesTotal' -count=1` | pass, 0.18 s |
| `go test ./test/e2e/ -count=1 -run 'TestFuzzClusterNemesisCorpus\|TestFuzzInputSeedPrefix\|TestCanary\|TestNemesis\|Shrink\|Pinned'` | pass, 44 s; the two skips are the gated shrink demo and the pre-existing E9 skip |
| `go test ./internal/node/ -run '^$' -fuzz '^FuzzNodeOps$' -fuzztime 30s` | pass, 1,778 executions |
| `E2E_SHRINK_DEMO=1 ... -run TestShrinkPinnedSchedules` | pass, both literals reproduced |

I did not rerun the full `internal/sim` and `internal/node` suites, the wider E7 sweep,
or `FuzzClusterNemesis`.

## The silent fuzz-worker death

The evidence is consistent with machine contention, not a defect in this change, but
the notes and the knowledge entry name the wrong mechanism.

- Go's fuzz worker arms a 10-second watchdog around every execution
  (`internal/fuzz/worker.go:492`, `panic("deadlocked!")`, commented "this error message
  won't be printed"). An execution that takes over 10 s of wall time kills the worker
  with exit status 2 and no output, which is exactly the symptom.
- A kernel out-of-memory kill would show as `signal: killed`, not exit status 2, so the
  notes' guess is the less likely one.
- A `FuzzClusterNemesis` execution takes about 1.2 s alone. With four workers plus
  concurrent builds on four cores and memory tight, crossing 10 s is plausible.
- The simulator is deterministic and the saved input replays cleanly, which rules out
  an input-dependent failure. A panic inside the fuzz function would also have been
  reported with output, not as a silent exit.
- The seed-prefix change does not alter per-execution cost.

This is not proven, since nobody captured the worker's stderr. It is a standing hazard
for any fuzz target at about 1 s per execution on a shared machine.

## Nits

1. **Knowledge entry, worker death** (`docs/knowledge/chunk-07-e2e.md`, the new pitfall
   bullet). It says exit status 2 with no stack "means the worker died of a runtime
   fatal error, for example out of memory, outside the fuzz function". Name the
   10-second watchdog as the first suspect, and advise running slow targets alone or
   with `-parallel` lowered. The same wording is in the notes.
2. **The original wipe trajectory was not lost.** Seed 166963932986536 with
   `randomPlan(n.r, ...)` and the guard off still reproduces the original failure (an
   acknowledged tag write on `w/k06` via n000). The canary could have kept that
   organic schedule by staying on `n.r`. The builder followed the brief in switching
   every call site, and the new canary exercises the same guard with the same
   assertion, though on a manifest write to `m001`, not a tag write. The owner may
   want the old trajectory kept as a second canary; the knowledge entry's "neither
   seed replays its original failure any more" is true only of the sweep.
3. **Notes, corpus description.** The notes describe corpus[3] as including "If-Match
   on a losing etag (refused)". In my run corpus[3] acknowledged all three conditional
   puts. The one refusal is in corpus[6], an If-Match on the etag of a key deleted just
   before.
4. **`pinnedMigrationUnderCrash` name.** The predicate only requires that a crash was
   applied in the same run as a completed migration, as the brief allowed. Nothing
   asserts that the crash overlaps the migration or hits a participant.
5. **Mid-run get check** (`internal/node/dst_fuzz_test.go:266`). It accepts the bytes of
   any put issued to that key, including puts that were refused or failed. The
   post-heal winner check is exact, so this is only a looser mid-run check than it
   could be.

Already flagged by the builder and still open: `book/chapters/08-end-to-end-and-hardening.md:240`
ties the wipe canary to the old seed.
