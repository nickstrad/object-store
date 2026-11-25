package e2e

import (
	"reflect"
	"testing"
	"time"

	"github.com/nickstrad/object-store/internal/sim"
	"github.com/nickstrad/object-store/internal/sim/simtest"
)

// TestNemesisPlanStreamLeavesRunStreamAlone proves plan generation draws only
// from the e2e/nemesis-plan stream: a plan generated inside the run via
// n.planR equals the plan drawn from the stream outside it, and running that
// plan as explicit input yields the same event and state digests as
// generating it in the run, so (seed, explicit plan) determines the run.
func TestNemesisPlanStreamLeavesRunStreamAlone(t *testing.T) {
	const seed = 5
	want := randomPlan(sim.NewStream(seed, "e2e/nemesis-plan"), 2, e7Chaos)
	var got nemesisPlan
	var stGen, stExp nemesisStats
	gen := runNemesis(seed, fuzzOptions(), func(n *nemesis) nemesisPlan {
		n.noGrace = true
		got = randomPlan(n.planR, 2, e7Chaos)
		return got
	}, &stGen)(seed)
	if err := gen.Verify(); err != nil {
		simtest.Report(t, gen)
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("plan drawn inside the run differs from the plan stream:\n%s\nwant\n%s", planLiteral(got), planLiteral(want))
	}
	exp := simtest.RequireDeterministic(t, seed, runNemesis(seed, fuzzOptions(), func(n *nemesis) nemesisPlan {
		n.noGrace = true
		return clonePlan(want)
	}, &stExp))
	if gen.Digests() != exp.Digests() {
		t.Fatalf("explicit plan replayed to %s, generating it in the run gave %s", exp.Digests(), gen.Digests())
	}
	if stGen.applied+stGen.skipped == 0 || stGen.puts == 0 {
		t.Fatalf("run applied %d and skipped %d ops with %d puts, want a non-trivial run", stGen.applied, stGen.skipped, stGen.puts)
	}
}

// pinnedMigrationUnderCrashSeed is the seed both the padded source plan and
// the pinned shrunk plan run under.
const pinnedMigrationUnderCrashSeed = 7

// migrationUnderCrash runs plan on the 12-node 2+1 fuzz cluster (warm-up puts
// to bucket m, no grace wait) under seed and returns nil only if every
// invariant held, a migration of bucket m completed moving pre-existing shards,
// and at least one node crash was applied.
func migrationUnderCrash(seed int64, plan nemesisPlan) (nemesisStats, error) {
	var st nemesisStats
	s := migrationUnderCrashRun(plan, &st)(seed)
	if err := s.Verify(); err != nil {
		return st, err
	}
	return st, checkMigrationUnderCrash(st)
}

func checkMigrationUnderCrash(st nemesisStats) error {
	switch {
	case st.migrated == 0:
		return failf("no migration of bucket %s completed", bucketM)
	case st.movedShards == 0:
		return failf("%d completed migrations of bucket %s moved 0 pre-existing shards", st.migrated, bucketM)
	case st.appliedKind[opCrashNode] == 0:
		return failf("no node crash was applied")
	}
	return nil
}

func migrationUnderCrashRun(plan nemesisPlan, st *nemesisStats) func(int64) *sim.Sim {
	return func(seed int64) *sim.Sim {
		return runNemesis(seed, fuzzOptions(), func(n *nemesis) nemesisPlan {
			n.noGrace = true
			n.warmM = fuzzWarmM
			return clonePlan(plan)
		}, st)(seed)
	}
}

// paddedMigrationUnderCrashPlan is the over-complete source plan of
// pinnedMigrationUnderCrash: three cycles drawn from the e2e/nemesis-plan
// stream of pinnedMigrationUnderCrashSeed, each padded with a migration, a
// crash and later restart, and a pause.
func paddedMigrationUnderCrashPlan() nemesisPlan {
	p := randomPlan(sim.NewStream(pinnedMigrationUnderCrashSeed, "e2e/nemesis-plan"), 3, e7Chaos)
	for ci := range p.cycles {
		p.cycles[ci].ops = append(p.cycles[ci].ops,
			chaosOp{kind: opMigrate, b: ci, at: 500 * time.Millisecond},
			chaosOp{kind: opCrashNode, a: ci + 1, at: time.Second},
			chaosOp{kind: opRestartNode, a: ci + 1, at: 3 * time.Second},
			chaosOp{kind: opPauseNode, a: ci + 4, at: 1500 * time.Millisecond},
		)
	}
	return p
}

// pinnedMigrationUnderCrash is an explicit schedule pinning a completed
// migration of bucket m, with pre-existing shards moved, in a run that also
// crashes a node.
//
// Provenance: paddedMigrationUnderCrashPlan (seed 7's three generated cycles,
// padded with redundant migrations, crashes, restarts and pauses: 28 ops)
// shrunk by shrinkPlan against migrationUnderCrash under seed 7 to 2 ops in
// 30 runs: cycle 2 starts a migration at 500 ms and crashes node index 3 at
// 1 s; cycles 0 and 1 keep their chaos windows (traffic only)
// so the warm-up and cycle-2 timing stay as shrunk. Rerun the shrink with
// E2E_SHRINK_DEMO=1 go test ./test/e2e -run '^TestShrinkPinnedSchedules$'.
// The literal is kept as data so the schedule survives changes to randomPlan.
func pinnedMigrationUnderCrash() nemesisPlan {
	return nemesisPlan{cycles: []cycle{
		{chaos: 4000 * time.Millisecond, ops: []chaosOp{}},
		{chaos: 4000 * time.Millisecond, ops: []chaosOp{}},
		{chaos: 4000 * time.Millisecond, ops: []chaosOp{{kind: opMigrate, a: 0, b: 2, at: 500 * time.Millisecond}, {kind: opCrashNode, a: 3, b: 0, at: 1000 * time.Millisecond}}},
	}}
}

// TestPinnedMigrationUnderCrash replays the pinned explicit schedule and
// proves it still completes a migration of bucket m moving pre-existing
// shards while a node crash is applied, deterministically and with every
// invariant verified.
func TestPinnedMigrationUnderCrash(t *testing.T) {
	plan := pinnedMigrationUnderCrash()
	var st nemesisStats
	simtest.RequireDeterministic(t, pinnedMigrationUnderCrashSeed, migrationUnderCrashRun(plan, &st))
	if err := checkMigrationUnderCrash(st); err != nil {
		t.Fatal(err)
	}
	t.Logf("ops=%d applied=%d crashes=%d migrated=%d moved_shards=%d", planOpCount(plan), st.applied, st.appliedKind[opCrashNode], st.migrated, st.movedShards)
}

// pinnedLoneWipeSeed is the seed the lone-holder wipe schedules run under.
const pinnedLoneWipeSeed = 11

// loneWipeCaught is the lineage oracle's report of an acknowledged write lost
// without a discard record.
const loneWipeCaught = "on no discard record"

func loneWipeRun(plan nemesisPlan, loneWipe bool, st *nemesisStats) func(int64) *sim.Sim {
	return runNemesis(pinnedLoneWipeSeed, e7Options(), func(n *nemesis) nemesisPlan {
		n.loneWipe = loneWipe
		return clonePlan(plan)
	}, st)
}

// cutThenWipePlan is the over-complete source plan of pinnedLoneWipe: each E7
// cycle cuts off region ci%3 at the start and wipes four of its nodes 3.5 s
// later, while writes entering the cut region are acknowledged on a single
// holder.
func cutThenWipePlan() nemesisPlan {
	var p nemesisPlan
	for ci := range e7Cycles {
		r := ci % 3
		cy := cycle{chaos: e7Chaos, ops: []chaosOp{{kind: opCutRegion, a: r}}}
		for j := range 4 {
			cy.ops = append(cy.ops, chaosOp{kind: opWipeNode, a: r + 3*(j+ci), at: 3500*time.Millisecond + time.Duration(j)*time.Millisecond})
		}
		p.cycles = append(p.cycles, cy)
	}
	return p
}

// pinnedLoneWipe is an explicit schedule on which, with the lone-holder wipe
// guard off, the wipe destroys the only copy of an acknowledged write: region
// r0 is cut off, a write to bucket m enters through n006 inside the cut and is
// acknowledged after its single local fsync, and n006 is wiped before anti-
// entropy can copy the metadata out.
//
// Provenance: it replaces pinned seed 166963932986536 (testdata/seeds.txt),
// whose trajectory changed when plan generation moved to its own stream. With
// the guard off, cutThenWipePlan (20 ops) failed with loneWipeCaught under
// seeds 1..12 only at seed 11; shrinkPlan against that canary failure under
// seed 11 reduced it to 2 ops in 22 runs. Rerun the shrink with
// E2E_SHRINK_DEMO=1 go test ./test/e2e -run '^TestShrinkPinnedSchedules$'.
func pinnedLoneWipe() nemesisPlan {
	return nemesisPlan{cycles: []cycle{
		{chaos: 4000 * time.Millisecond, ops: []chaosOp{{kind: opCutRegion, a: 0, b: 0, at: 0}, {kind: opWipeNode, a: 6, b: 0, at: 3502 * time.Millisecond}}},
		{chaos: 4000 * time.Millisecond, ops: []chaosOp{}},
		{chaos: 4000 * time.Millisecond, ops: []chaosOp{}},
		{chaos: 4000 * time.Millisecond, ops: []chaosOp{}},
	}}
}

// TestPinnedLoneWipeIsSkippedByTheGuard is the control for
// TestCanaryE7WipingTheOnlyCopyOfAnAcknowledgedWriteIsCaught: with the
// lone-holder wipe guard on, the pinned schedule's wipe is skipped by the
// budget and the run passes every check.
func TestPinnedLoneWipeIsSkippedByTheGuard(t *testing.T) {
	var st nemesisStats
	simtest.RequireDeterministic(t, pinnedLoneWipeSeed, loneWipeRun(pinnedLoneWipe(), false, &st))
	if st.appliedKind[opWipeNode] != 0 || st.skipped == 0 {
		t.Fatalf("guard on: applied %d wipes and skipped %d ops, want the wipe skipped", st.appliedKind[opWipeNode], st.skipped)
	}
}
