package e2e

import (
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nickstrad/object-store/internal/sim"
)

// clonePlan deep-copies p so a shrink candidate never aliases the caller's ops.
func clonePlan(p nemesisPlan) nemesisPlan {
	out := nemesisPlan{cycles: make([]cycle, len(p.cycles))}
	for i, cy := range p.cycles {
		out.cycles[i] = cycle{chaos: cy.chaos, ops: slices.Clone(cy.ops)}
	}
	return out
}

func planOpCount(p nemesisPlan) int {
	n := 0
	for _, cy := range p.cycles {
		n += len(cy.ops)
	}
	return n
}

// withoutPlanOp returns a copy of p without the i-th op of its flattened op
// list (cycle by cycle, ops in plan order). Every cycle and its chaos window
// stay, so a cycle may end up with no ops.
func withoutPlanOp(p nemesisPlan, i int) nemesisPlan {
	out := clonePlan(p)
	for c := range out.cycles {
		if i < len(out.cycles[c].ops) {
			out.cycles[c].ops = slices.Delete(out.cycles[c].ops, i, i+1)
			return out
		}
		i -= len(out.cycles[c].ops)
	}
	return out
}

// shrinkPlan repeatedly deletes single chaos ops from a copy of p while holds
// is true, stopping only after a full pass over the flattened op list removes
// nothing (modeled on mini-gateway's sim.Shrink). The result still satisfies
// holds and is 1-minimal even for non-monotone predicates; the cycle count
// and chaos windows are kept, and the caller's plan is never mutated.
func shrinkPlan(p nemesisPlan, holds func(nemesisPlan) bool) nemesisPlan {
	cur := clonePlan(p)
	for {
		removed := false
		for i := 0; i < planOpCount(cur); {
			cand := withoutPlanOp(cur, i)
			if holds(cand) {
				cur = cand
				removed = true
				continue
			}
			i++
		}
		if !removed {
			return cur
		}
	}
}

var opIdents = [...]string{"opCrashNode", "opPauseNode", "opWipeNode", "opRestartNode", "opCutRegion", "opCutOneWay", "opIsolateNode", "opLossyLink", "opClogLink", "opRotShard", "opReadErrors", "opMigrate"}

// planLiteral formats p as a Go composite literal for pinning a shrunk plan in
// pinned_schedules_test.go.
func planLiteral(p nemesisPlan) string {
	var b strings.Builder
	b.WriteString("nemesisPlan{cycles: []cycle{\n")
	for _, cy := range p.cycles {
		fmt.Fprintf(&b, "\t{chaos: %s, ops: []chaosOp{", durLiteral(cy.chaos))
		for i, op := range cy.ops {
			if i > 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "{kind: %s, a: %d, b: %d, at: %s}", opIdents[op.kind], op.a, op.b, durLiteral(op.at))
		}
		b.WriteString("}},\n")
	}
	b.WriteString("}}")
	return b.String()
}

func durLiteral(d time.Duration) string {
	if d != 0 && d%time.Millisecond == 0 {
		return fmt.Sprintf("%d * time.Millisecond", d.Milliseconds())
	}
	return fmt.Sprintf("%d", int64(d))
}

// TestShrinkPlanIsOneMinimal proves shrinkPlan, under monotone and
// non-monotone synthetic predicates, returns a plan that still satisfies the
// predicate, from which no single op can be deleted without breaking it, with
// every cycle and chaos window kept and the input plan unmutated.
func TestShrinkPlanIsOneMinimal(t *testing.T) {
	in := randomPlan(sim.NewStream(9, "e2e/nemesis-plan"), 4, e7Chaos)
	in.cycles[1].ops = append(in.cycles[1].ops, chaosOp{kind: opCrashNode, a: 5, at: time.Second}, chaosOp{kind: opMigrate, b: 1, at: 2 * time.Second})
	in.cycles[3].ops = append(in.cycles[3].ops,
		chaosOp{kind: opRotShard, a: 1}, chaosOp{kind: opPauseNode, a: 2}, chaosOp{kind: opRotShard, a: 3}, chaosOp{kind: opRotShard, a: 4}, chaosOp{kind: opRotShard, a: 5})
	count := func(p nemesisPlan, keep func(ci int, op chaosOp) bool) int {
		n := 0
		for ci, cy := range p.cycles {
			for _, op := range cy.ops {
				if keep(ci, op) {
					n++
				}
			}
		}
		return n
	}
	isRot := func(_ int, op chaosOp) bool { return op.kind == opRotShard }
	if count(in, isRot)%2 == 1 {
		in.cycles[0].ops = append(in.cycles[0].ops, chaosOp{kind: opRotShard, a: 6})
	}
	rots := count(in, isRot)
	snapshot := clonePlan(in)
	preds := []struct {
		name  string
		holds func(nemesisPlan) bool
		want  int
	}{
		{"crash of node 5 and a migration in cycle 1", func(p nemesisPlan) bool {
			return count(p, func(_ int, op chaosOp) bool { return op.kind == opCrashNode && op.a == 5 }) > 0 &&
				count(p, func(ci int, op chaosOp) bool { return ci == 1 && op.kind == opMigrate }) > 0
		}, 2},
		// Deleting any single rot makes the count odd, so every rot stays
		// and only the other ops (but one pause) can go.
		{"an even non-zero number of rots and a pause (non-monotone)", func(p nemesisPlan) bool {
			n := count(p, isRot)
			return n > 0 && n%2 == 0 && count(p, func(_ int, op chaosOp) bool { return op.kind == opPauseNode }) > 0
		}, rots + 1},
	}
	for _, pr := range preds {
		t.Run(pr.name, func(t *testing.T) {
			if !pr.holds(in) {
				t.Fatal("predicate does not hold on the input plan")
			}
			calls := 0
			got := shrinkPlan(in, func(p nemesisPlan) bool { calls++; return pr.holds(p) })
			if !reflect.DeepEqual(in, snapshot) {
				t.Fatal("shrinkPlan mutated its input plan")
			}
			if !pr.holds(got) {
				t.Fatalf("shrunk plan no longer satisfies the predicate:\n%s", planLiteral(got))
			}
			if planOpCount(got) != pr.want {
				t.Fatalf("shrunk to %d ops, want %d:\n%s", planOpCount(got), pr.want, planLiteral(got))
			}
			for i := range planOpCount(got) {
				if pr.holds(withoutPlanOp(got, i)) {
					t.Fatalf("not 1-minimal: deleting op %d still satisfies the predicate:\n%s", i, planLiteral(got))
				}
			}
			if len(got.cycles) != len(in.cycles) {
				t.Fatalf("shrunk plan has %d cycles, want %d", len(got.cycles), len(in.cycles))
			}
			for i, cy := range got.cycles {
				if cy.chaos != in.cycles[i].chaos {
					t.Fatalf("cycle %d chaos window %v, want %v", i, cy.chaos, in.cycles[i].chaos)
				}
			}
			t.Logf("%d ops shrunk to %d in %d predicate calls", planOpCount(in), planOpCount(got), calls)
		})
	}
}

// TestShrinkPinnedSchedules regenerates the provenance of each schedule in
// pinned_schedules_test.go: it runs the over-complete source plan, shrinks it
// against the schedule's predicate and prints the result as a Go literal. It
// runs the cluster dozens of times, so it is skipped unless E2E_SHRINK_DEMO=1.
func TestShrinkPinnedSchedules(t *testing.T) {
	if os.Getenv("E2E_SHRINK_DEMO") != "1" {
		t.Skip("set E2E_SHRINK_DEMO=1 to rerun the shrinks that produced the pinned schedules")
	}
	cases := []struct {
		name   string
		source nemesisPlan
		pinned nemesisPlan
		holds  func(nemesisPlan) bool
	}{
		{"migration under crash", paddedMigrationUnderCrashPlan(), pinnedMigrationUnderCrash(), func(p nemesisPlan) bool {
			_, err := migrationUnderCrash(pinnedMigrationUnderCrashSeed, p)
			return err == nil
		}},
		{"lone-holder wipe", cutThenWipePlan(), pinnedLoneWipe(), func(p nemesisPlan) bool {
			return checkCanaryFailure(loneWipeRun(p, true, &nemesisStats{})(pinnedLoneWipeSeed).Err(), loneWipeCaught) == nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !tc.holds(tc.source) {
				t.Fatal("predicate does not hold on the source plan")
			}
			calls := 0
			got := shrinkPlan(tc.source, func(p nemesisPlan) bool { calls++; return tc.holds(p) })
			t.Logf("source plan of %d ops shrunk to %d in %d runs:\n%s", planOpCount(tc.source), planOpCount(got), calls, planLiteral(got))
			if planLiteral(got) != planLiteral(tc.pinned) {
				t.Errorf("shrunk plan differs from the pinned literal; repin it with the literal above")
			}
		})
	}
}
