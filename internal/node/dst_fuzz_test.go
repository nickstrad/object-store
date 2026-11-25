package node_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nickstrad/object-store/internal/env"
	"github.com/nickstrad/object-store/internal/node"
	"github.com/nickstrad/object-store/internal/nodetest"
	"github.com/nickstrad/object-store/internal/occ"
	"github.com/nickstrad/object-store/internal/sim"
	"github.com/nickstrad/object-store/internal/sim/simtest"
	"github.com/nickstrad/object-store/internal/storage"
)

const (
	fzBucket = "fz"
	fzNodes  = 6
	fzKeys   = 4
	fzMaxOps = 32
	fzSeed   = 1
	fzOpLen  = 3
)

type fzKind uint8

const (
	fzPut fzKind = iota
	fzCondPut
	fzDelete
	fzGet
	fzCrash
	fzPause
	fzCutLink
	fzAdvance
	fzKinds
)

var fzNames = [...]string{"put", "cond-put", "delete", "get", "crash", "pause", "cut-link", "advance"}

func (k fzKind) String() string {
	if k < fzKinds {
		return fzNames[k]
	}
	return fmt.Sprintf("fz(%d)", k)
}

// fzSizes are the payload sizes a put may draw: tiny, sub-stripe, and one just
// over a 4 KiB stripe so a two-stripe object is in the vocabulary.
var fzSizes = [...]int{1, 64, 700, dstStripe + 1}

// fzOp is one decoded FuzzNodeOps operation. node picks the entry node for a
// client op, the faulted node for crash and pause, and one end of a cut link;
// arg picks the key, payload size, condition, link peer or time step.
type fzOp struct {
	kind fzKind
	node int
	arg  byte
}

func (o fzOp) key() string { return fmt.Sprintf("k%d", int(o.arg)%fzKeys) }

// fzOpsFromBytes decodes arbitrary bytes into at most fzMaxOps operations of
// fzOpLen bytes each (kind, node, arg), modulo the vocabulary, the node count
// and the key set; trailing bytes that do not fill an operation are ignored, so
// every input decodes to a valid bounded operation list.
func fzOpsFromBytes(data []byte) []fzOp {
	var ops []fzOp
	for i := 0; i+fzOpLen <= len(data) && len(ops) < fzMaxOps; i += fzOpLen {
		ops = append(ops, fzOp{kind: fzKind(data[i] % byte(fzKinds)), node: int(data[i+1]) % fzNodes, arg: data[i+2]})
	}
	return ops
}

// fzBody is the payload of operation i: its first byte is i, so every put in
// one run writes distinct content and a read names the put it came from.
func fzBody(i int, arg byte) []byte {
	b := make([]byte, fzSizes[int(arg>>2)%len(fzSizes)])
	for j := range b {
		b[j] = byte(i + j*31)
	}
	b[0] = byte(i)
	return b
}

func fzContent(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]) + fmt.Sprintf(":%d", len(data))
}

func fzConfig() node.Config {
	c := partitionConfig()
	c.Layout = smallLayout()
	return c
}

type fzResult struct {
	ops               [fzKinds]int
	skipped, faults   int
	abandoned         int
	discards          int
	errs              []string // allowed client errors, logged by TestNodeOpsCorpus
	acked, condAcked  int
	condRefused       int
	deleted, getOK    int
	finalLive, absent int
	converge          time.Duration
	end               env.Time
}

// allowedFzError is the per-operation error contract under faults: transport,
// readiness and availability errors are expected, a failed precondition is
// expected only for a conditional put, not-found only for get and delete, and
// storage.ErrCorrupt is never allowed.
func allowedFzError(kind fzKind, err error) bool {
	if errors.Is(err, storage.ErrCorrupt) {
		return false
	}
	if errors.Is(err, env.ErrTimeout) || errors.Is(err, env.ErrUnreachable) || errors.Is(err, occ.ErrNotReady) ||
		errors.Is(err, node.ErrNotReady) || errors.Is(err, storage.ErrUnavailable) || errors.Is(err, storage.ErrNoSuchBucket) {
		return true
	}
	switch kind {
	case fzCondPut:
		return errors.Is(err, occ.ErrPreconditionFailed)
	case fzGet, fzDelete:
		return errors.Is(err, occ.ErrNotFound)
	}
	return false
}

// nodeOpsRun boots a 6-node 2+1 cluster (two nodes per region, so k+m=3 shard
// holders remain while one node is faulted) under a fixed seed, applies ops in
// order at the current virtual time (only advance moves the clock, so a fault
// right after a write lands while the write is in flight), then heals and
// checks the lineage ack oracle, the gcOracle invariant, live-key readability
// and that every key converged to its last-writer-wins winner.
func nodeOpsRun(ops []fzOp, res *fzResult) func(seed int64) *sim.Sim {
	return func(seed int64) *sim.Sim {
		*res = fzResult{}
		h, err := newHarness(seed, fzNodes, fzConfig(), sim.DefaultNetConfig())
		if err != nil {
			h.s.Fail(err)
			return h.s
		}
		s := h.s
		ready := func() bool { return len(h.up()) == fzNodes && h.converged() }
		if err := s.RunUntilConverged(env.Time(20*time.Second), ready); err != nil {
			s.Fail(fmt.Errorf("cluster never converged after boot: %w", err))
			return s
		}
		if err := h.node(h.ids[0]).CreateBucket(storage.BucketSpec{Name: fzBucket}); err != nil {
			s.Fail(fmt.Errorf("create bucket %s: %w", fzBucket, err))
			return s
		}
		if err := s.RunUntilConverged(s.Now().Add(20*time.Second), ready); err != nil {
			s.Fail(fmt.Errorf("bucket %s never converged before the first op: %w", fzBucket, err))
			return s
		}
		bodies := map[string]map[string][]byte{}
		etags := map[string]string{}
		// inflight holds the open client calls per entry node: a crash takes
		// the calling process down with it, so its calls are abandoned and
		// never complete, while a pause only delays them.
		pending := 0
		inflight := map[env.NodeID]map[int]bool{}
		start := func(id env.NodeID, i int) func() bool {
			if inflight[id] == nil {
				inflight[id] = map[int]bool{}
			}
			inflight[id][i] = true
			pending++
			return func() bool {
				if !inflight[id][i] {
					return false
				}
				delete(inflight[id], i)
				pending--
				return true
			}
		}
		paused := map[env.NodeID]bool{}
		cut := map[[2]env.NodeID]bool{}
		fail := func(kind fzKind, what string, err error) {
			res.errs = append(res.errs, fmt.Sprintf("%s: %v", what, err))
			if !allowedFzError(kind, err) {
				s.Fail(fmt.Errorf("%s: disallowed error: %w", what, err))
			}
		}
		for i, op := range ops {
			res.ops[op.kind]++
			id := h.ids[op.node]
			n := h.node(id)
			switch op.kind {
			case fzPut, fzCondPut:
				if n == nil {
					res.skipped++
					continue
				}
				key, body := op.key(), fzBody(i, op.arg)
				if bodies[key] == nil {
					bodies[key] = map[string][]byte{}
				}
				bodies[key][fzContent(body)] = body
				req := storage.PutRequest{Bucket: fzBucket, Key: key, Data: body}
				if op.kind == fzCondPut {
					req.Cond = storage.Condition{IfNoneMatch: true}
					if op.arg&0x80 != 0 {
						req.Cond = storage.Condition{IfMatch: etags[key]}
						if req.Cond.IfMatch == "" {
							req.Cond.IfMatch = "none"
						}
					}
				}
				what := fmt.Sprintf("op %d %s %s via %s", i, op.kind, key, id)
				done := start(id, i)
				n.PutObject(req, func(oi storage.ObjectInfo, err error) {
					if !done() {
						return
					}
					switch {
					case err == nil:
						res.acked++
						etags[key] = oi.ETag
						if op.kind == fzCondPut {
							res.condAcked++
						}
					case errors.Is(err, occ.ErrPreconditionFailed) && op.kind == fzCondPut:
						res.condRefused++
					default:
						fail(op.kind, what, err)
					}
				})
			case fzDelete:
				if n == nil {
					res.skipped++
					continue
				}
				if _, err := n.DeleteObject(fzBucket, op.key(), storage.Condition{}); err == nil {
					res.deleted++
				} else {
					fail(op.kind, fmt.Sprintf("op %d delete %s via %s", i, op.key(), id), err)
				}
			case fzGet:
				if n == nil {
					res.skipped++
					continue
				}
				key := op.key()
				what := fmt.Sprintf("op %d get %s via %s", i, key, id)
				done := start(id, i)
				n.GetObject(fzBucket, key, func(_ storage.ObjectInfo, got []byte, err error) {
					if !done() {
						return
					}
					switch {
					case err != nil:
						fail(op.kind, what, err)
					case bodies[key][fzContent(got)] == nil:
						s.Fail(fmt.Errorf("%s returned %d bytes no put ever wrote", what, len(got)))
					default:
						res.getOK++
					}
				})
			case fzCrash:
				var err error
				if s.Status(id).Up {
					delete(paused, id)
					pending -= len(inflight[id])
					res.abandoned += len(inflight[id])
					delete(inflight, id)
					err = s.Crash(id)
				} else {
					err = s.Restart(id)
				}
				if err != nil {
					s.Fail(fmt.Errorf("op %d crash/restart %s: %w", i, id, err))
					return s
				}
				res.faults++
			case fzPause:
				if !s.Status(id).Up {
					res.skipped++
					continue
				}
				var err error
				if paused[id] {
					err = s.Resume(id)
				} else {
					err = s.Pause(id)
				}
				if err != nil {
					s.Fail(fmt.Errorf("op %d pause/resume %s: %w", i, id, err))
					return s
				}
				paused[id] = !paused[id]
				res.faults++
			case fzCutLink:
				peer := h.ids[(op.node+1+int(op.arg)%(fzNodes-1))%fzNodes]
				link := [2]env.NodeID{min(id, peer), max(id, peer)}
				ppm := uint32(sim.PPM)
				if cut[link] {
					ppm = 0
				}
				if err := errors.Join(s.SetLinkLoss(id, peer, ppm), s.SetLinkLoss(peer, id, ppm)); err != nil {
					s.Fail(fmt.Errorf("op %d cut/heal link %s-%s: %w", i, id, peer, err))
					return s
				}
				cut[link] = !cut[link]
				res.faults++
			case fzAdvance:
				if err := s.RunFor(time.Duration(1+int(op.arg)%16) * 100 * time.Millisecond); err != nil {
					return s
				}
			}
			if s.Err() != nil {
				return s
			}
		}
		heal := s.Now()
		s.HealAll()
		if err := s.RunUntilConverged(heal.Add(40*time.Second), func() bool { return pending == 0 && ready() }); err != nil {
			s.Fail(fmt.Errorf("%d client ops pending or cluster unconverged after the heal: %w", pending, err))
			return s
		}
		res.converge = s.Now().Sub(heal)
		rd, err := h.up()[0].OCC().Reader()
		if err != nil {
			s.Fail(err)
			return s
		}
		if _, err := h.acks.Check(rd, func(k string) bool {
			kind, parts, err := occ.ParseKey(k)
			return err == nil && kind == occ.KindManifest && parts[0] == fzBucket
		}); err != nil {
			s.Fail(err)
			return s
		}
		res.discards = len(h.discards)
		h.checkFzWinners(s, rd, bodies, res)
		if s.Err() != nil {
			return s
		}
		h.checkLiveReadableOrLost(s)
		res.end = s.Now()
		return s
	}
}

// checkFzWinners requires every key's converged record to be the one committed
// version no other committed version of that key covers or follows in LWW
// order, then reads every key from every node: a live winner must return the
// winner's content, and a tombstone winner or a never-committed key must read
// as not found.
func (h *harness) checkFzWinners(s *sim.Sim, rd occ.Reader, bodies map[string]map[string][]byte, res *fzResult) {
	commits := map[string][]occ.Version{}
	for _, c := range h.acks.Commits() {
		commits[c.Key] = append(commits[c.Key], c.Version)
	}
	pending := 0
	for k := range fzKeys {
		key := fmt.Sprintf("k%d", k)
		mk := occ.ManifestKey(fzBucket, key)
		var winner *occ.Version
		for i, x := range commits[mk] {
			beaten := slices.ContainsFunc(commits[mk], func(y occ.Version) bool {
				return y.ID() != x.ID() && (nodetest.Covers(y, x) || nodetest.LWWAfter(y, x))
			})
			if !beaten {
				winner = &commits[mk][i]
				break
			}
		}
		final, ok := rd.Record(mk).Version()
		switch {
		case winner == nil && ok:
			s.Fail(fmt.Errorf("%s converged to version %v that no node committed", key, final.Stamp()))
			return
		case winner != nil && (!ok || final.ID() != winner.ID()):
			s.Fail(fmt.Errorf("%s did not converge to its last-writer-wins winner (stamp %v, tombstone %v)", key, winner.Stamp(), winner.Tombstone()))
			return
		}
		want := ""
		if winner != nil && !winner.Tombstone() {
			want = nodetest.ContentOf(mk, *winner)
			res.finalLive++
		} else {
			res.absent++
		}
		for _, id := range h.ids {
			n := h.node(id)
			if n == nil {
				s.Fail(fmt.Errorf("%s is not up after the heal", id))
				return
			}
			pending++
			n.GetObject(fzBucket, key, func(_ storage.ObjectInfo, got []byte, err error) {
				pending--
				switch {
				case want == "" && !errors.Is(err, occ.ErrNotFound):
					s.Fail(fmt.Errorf("get %s from %s after heal: want not found, got %d bytes, %v", key, id, len(got), err))
				case want != "" && err != nil:
					s.Fail(fmt.Errorf("get %s from %s after heal: %w", key, id, err))
				case want != "" && (fzContent(got) != want || !bytes.Equal(got, bodies[key][want])):
					s.Fail(fmt.Errorf("get %s from %s after heal returned %d bytes, not the winner's content", key, id, len(got)))
				}
			})
		}
	}
	if err := s.RunUntilConverged(s.Now().Add(10*time.Second), func() bool { return pending == 0 }); err != nil {
		s.Fail(fmt.Errorf("%d post-heal reads never completed: %w", pending, err))
	}
}

// fzOps encodes operations as FuzzNodeOps input bytes.
func fzOps(ops ...fzOp) []byte {
	var b []byte
	for _, o := range ops {
		b = append(b, byte(o.kind), byte(o.node), o.arg)
	}
	return b
}

// nodeOpsCorpus is the FuzzNodeOps seed corpus. Between them the entries use
// every operation kind, race two If-None-Match puts on one key from two nodes,
// and crash, pause or cut the entry node while its write is in flight.
func nodeOpsCorpus() [][]byte {
	adv := func(arg byte) fzOp { return fzOp{kind: fzAdvance, arg: arg} }
	return [][]byte{
		{},
		{0, 0},
		fzOps(fzOp{fzPut, 0, 0}, adv(15), fzOp{fzGet, 1, 0}, adv(4)),
		// Two nodes race If-None-Match creates of k1; then an If-Match put
		// on the last acknowledged etag, reads, a delete and a read of the
		// deleted key.
		fzOps(fzOp{fzCondPut, 0, 1}, fzOp{fzCondPut, 3, 1}, adv(15), fzOp{fzCondPut, 2, 0x81}, adv(15), fzOp{fzGet, 4, 1}, fzOp{fzDelete, 1, 1}, adv(15), fzOp{fzGet, 5, 1}),
		// The entry node crashes while its put is in flight and restarts;
		// another node writes the same key and a third reads it.
		fzOps(fzOp{fzPut, 0, 2 | 4}, fzOp{fzCrash, 0, 0}, adv(6), fzOp{fzPut, 1, 2}, fzOp{fzCrash, 0, 0}, adv(15), fzOp{fzGet, 2, 2}),
		// A pause and a cut link overlap writes to one key from both ends.
		fzOps(fzOp{fzPut, 1, 3 | 8}, fzOp{fzPause, 1, 0}, fzOp{fzPut, 2, 3}, fzOp{fzCutLink, 0, 0}, adv(10), fzOp{fzPause, 1, 0}, fzOp{fzPut, 0, 3 | 12}, adv(15), fzOp{fzCutLink, 0, 0}, fzOp{fzGet, 4, 3}),
		// Every kind once, then a delete racing a conditional put on k0.
		fzOps(fzOp{fzPut, 0, 0}, fzOp{fzCondPut, 1, 1}, fzOp{fzPut, 3, 2}, adv(15), fzOp{fzDelete, 2, 2}, fzOp{fzGet, 4, 0}, fzOp{fzCrash, 2, 0}, fzOp{fzPause, 1, 0}, fzOp{fzCutLink, 0, 1}, adv(3),
			fzOp{fzDelete, 0, 0}, fzOp{fzCondPut, 5, 0x80}, adv(3), fzOp{fzCrash, 2, 0}, fzOp{fzPause, 1, 0}, adv(12)),
	}
}

// TestNodeOpsCorpus runs the FuzzNodeOps seed corpus deterministically without
// -fuzz and proves that between them the entries apply every operation kind,
// acknowledge writes, resolve a conditional-put race, apply faults and read
// back live and absent keys after the heal.
func TestNodeOpsCorpus(t *testing.T) {
	var tot fzResult
	for i, data := range nodeOpsCorpus() {
		var res fzResult
		simtest.RequireDeterministic(t, fzSeed, nodeOpsRun(fzOpsFromBytes(data), &res))
		if t.Failed() {
			t.Fatalf("corpus[%d] failed", i)
		}
		for k := range fzKinds {
			tot.ops[k] += res.ops[k]
		}
		tot.acked += res.acked
		tot.condAcked += res.condAcked
		tot.condRefused += res.condRefused
		tot.deleted += res.deleted
		tot.getOK += res.getOK
		tot.faults += res.faults
		tot.skipped += res.skipped
		tot.finalLive += res.finalLive
		tot.absent += res.absent
		tot.abandoned += res.abandoned
		tot.discards += res.discards
		t.Logf("corpus[%d]: ops=%d acked=%d cond=%d/%d refused deleted=%d getOK=%d faults=%d abandoned=%d discards=%d skipped=%d live=%d absent=%d converge=%v end=%v errs=%q",
			i, len(fzOpsFromBytes(data)), res.acked, res.condAcked, res.condRefused, res.deleted, res.getOK, res.faults, res.abandoned, res.discards, res.skipped, res.finalLive, res.absent, res.converge, time.Duration(res.end), res.errs)
	}
	for k := range fzKinds {
		if tot.ops[k] == 0 {
			t.Errorf("corpus never decoded a %s op", k)
		}
	}
	if tot.acked == 0 || tot.condAcked == 0 || tot.condRefused == 0 || tot.deleted == 0 || tot.getOK == 0 || tot.faults == 0 || tot.abandoned == 0 || tot.discards == 0 || tot.finalLive == 0 || tot.absent == 0 {
		t.Fatalf("corpus left an outcome unexercised: %+v", tot)
	}
}

// TestFzOpsFromBytesTotal proves decoding is total and bounded: any input
// yields at most fzMaxOps operations, each with an in-range kind and node.
func TestFzOpsFromBytesTotal(t *testing.T) {
	for _, data := range [][]byte{nil, {0xff}, {0xff, 0xff}, bytes.Repeat([]byte{0xff}, 1000), []byte(strings.Repeat("abc", 50))} {
		ops := fzOpsFromBytes(data)
		if len(ops) > fzMaxOps || len(ops) != min(len(data)/fzOpLen, fzMaxOps) {
			t.Fatalf("%d bytes decoded to %d ops", len(data), len(ops))
		}
		for _, o := range ops {
			if o.kind >= fzKinds || o.node < 0 || o.node >= fzNodes {
				t.Fatalf("out-of-range op %+v", o)
			}
		}
	}
}

// FuzzNodeOps decodes fuzz inputs into a list of client operations (put,
// conditional put, delete, get), faults (crash/restart, pause/resume, link
// cut/heal) and time advances on a 6-node 2+1 cluster under a fixed seed, so
// only the operation list varies, and checks the lineage ack oracle, gcOracle,
// live-key readability and last-writer-wins convergence after the heal. Each
// input runs once to keep the rate up; TestNodeOpsCorpus runs the seed corpus
// twice per entry to check replay determinism.
func FuzzNodeOps(f *testing.F) {
	for _, b := range nodeOpsCorpus() {
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var res fzResult
		s := nodeOpsRun(fzOpsFromBytes(data), &res)(fzSeed)
		if err := s.Verify(); err != nil {
			simtest.Report(t, s)
			t.Fatalf("ops %v: %v", fzOpsFromBytes(data), err)
		}
	})
}
