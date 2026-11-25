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
