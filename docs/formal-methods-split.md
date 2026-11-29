# Choosing TLA+, Lean, and executable tests

## Part 1 — A reusable decision framework

### Start with a claim

Pick a verification tool for a specific claim about behavior, not for a package
name. "A canceled operation cannot commit" and "the counter never wraps" can
live in the same component yet call for different tools. Write down the inputs,
allowed failures, observable results, and assumptions before choosing. Proving
the wrong contract still leaves the product broken.

**TLA+** models a system as initial states and allowed transitions, with
properties that constrain every resulting execution. It fits safety claims (bad
states are unreachable) and liveness claims (progress eventually happens under
explicit fairness and environment assumptions). You abstract the system into
actors, messages, persistent state, and failure boundaries. TLC can check a
finite instance exhaustively; a passing run confirms the property for that
bounded model and configuration, not for every cluster size or for production
code. Unbounded proofs take a separate argument, such as with TLAPS, and no
model checks implementation behavior you left out. Modeling cost starts small
for a focused protocol, then climbs fast as actors, queues, and state
combinations multiply. See [Lamport's TLA+ tools](https://lamport.org/tla/tools.html).

**Lean** lets you write definitions and propositions and machine-checks proof
terms against them. It fits universal claims about a specified function or
algorithm: round trips, arithmetic bounds, algebraic laws, and data-invariant
preservation. The proof covers the Lean definition and its stated assumptions;
a handwritten model of a function proves nothing automatically about the Go,
C++, or machine-code version. Lean cannot check unstated premises, I/O
behavior, or source correspondence on its own. Most of the cost sits up front
in exact definitions, representations, and helper lemmas that later proofs can
reuse, though proof search can stay hard even for short code. Audit custom
axioms and evaluation mechanisms as part of the trusted base. See the
[Lean reference](https://lean-lang.org/doc/reference/latest/) and
[proof-validation guidance](https://lean-lang.org/doc/reference/latest/ValidatingProofs/).

These are engineering defaults, not limits of expressiveness. Lean can
formalize a distributed protocol, and TLA+ can state arithmetic properties.
The practical split comes down to which representation keeps the risky
reasoning small enough to review and maintain.

### A decision in under a minute

Run one claim through these questions in order:

| Question | First choice | What to write down |
|---|---|---|
| 1. Is the requirement still ambiguous? | Plain examples and tests first | Expected behavior, error cases, failure assumptions, and a counterexample. |
| 2. Can changing message order, a crash point, or another actor's step break it? | TLA+ | States, atomic actions, safety invariant, and any progress assumptions. |
| 3. Is what remains a deterministic calculation over all valid inputs? | Lean | Function, input domain, result relation, machine widths, and error cases. |
| 4. Does a protocol depend on a nontrivial answer to question 3? | Both | TLA+ protocol model plus a Lean lemma discharging a named local assumption. |
| 5. Is the real risk integration, malformed input, performance, or simple glue? | Neither initially | DST, property/fuzz tests, contract tests, or benchmarks with an oracle. |

Do not send every pure function to Lean just because it takes inputs and
returns outputs. A proof pays off when the claim is stable, consequential, and
tractable to model. For low-risk glue, examples and generated tests buy more
coverage per maintenance hour. Likewise, spawning goroutines is not enough
reason to model a whole package in TLA+; isolate the ordering that actually
matters.

Time alone does not pick the category. Comparing a wrapped timestamp is a local
arithmetic problem. Deciding whether a reply or a timeout wins is a protocol
problem. Crash consistency also belongs on the protocol side even inside one
process, because execution, persistence, and recovery supply the competing
steps.

### What the R2 examples tell us

Redpanda pairs concurrency specs, arithmetic proofs, and deterministic
simulation testing (DST) in R2, and reports that the combination kept about 40
non-trivial faults out of mainline. That is Redpanda's own reported result, not
a measured guarantee for another project. Its simulator drives virtual time,
seeded randomness and ordering, and virtual I/O for exact replay.
[Source: R2 announcement](https://www.redpanda.com/blog/r2-the-engine-of-engines).

The tool choices below follow that post. The claim boundaries in the right-hand
column are interpretations of its examples, not claims about unpublished proofs.

| R2 item | Primary tool | Why this claim belongs there |
|---|---|---|
| Cross-core message passing | TLA+ | Sending, delivery, and ownership handoffs can interleave. |
| Locks | TLA+ | Acquire and release must preserve exclusion and allow progress under stated scheduling assumptions. |
| DWRR scheduling | TLA+ | Queue eligibility and service order interact across runnable work; deficit arithmetic is a separate Lean candidate. |
| GPU admission and backpressure | TLA+ | Allocation, waiting, and release can deadlock even when every local calculation is right. |
| Inline bitsets at INT64 wrap | Lean | Local indexing and wraparound need an exact fixed-width specification. |
| Deadline operator at time wrap | Lean | The operator must satisfy its specified comparison semantics at representation boundaries. |

Source for the examples:
[Redpanda R2](https://www.redpanda.com/blog/r2-the-engine-of-engines).
Determinism alone is weak: a consistently wrong deadline comparison is still
deterministic. Specify the intended ordering and any limit on how far apart
timestamps may be before trying to prove the operator.

### Boundary cases and the third leg

A scheduler shows how TLA+ and Lean pair up. TLA+ models queues, admission,
resource ownership, and release under the assumption that a credit update obeys
its contract. Lean proves that the update keeps credit nonnegative and
implements the chosen wrap or saturation rule. The protocol still has to
establish the lemma's preconditions at every call site. A lemma about
mathematical integers cannot discharge an assumption about unchecked machine
arithmetic.

A durable service is another hybrid. Model write, flush, reply, crash, and
recovery as separate TLA+ actions. Prove a local log decoder's canonical round
trip in Lean if encoding bugs justify the cost. Test real file and directory
syncs, torn records, and I/O errors against the actual runtime. Neither formal
tool establishes how the operating system behaves in practice.

DST is the third leg: it runs real implementation code under controlled time,
randomness, I/O, and event order to check whether the assembled pieces obey
their joint contract on reproducible schedules. Save both the seed and the
workload/fault plan, along with the relevant build and configuration details; a
seed reproduces a run only when those inputs stay fixed. Running many seeds
catches bugs, not every reachable state.

Use property tests for broad input families, fuzzing for parsers and stateful
operation sequences, and plain tests for examples, status mappings,
configuration, and shutdown. Measure throughput and tail latency with
benchmarks under realistic load. Proving an abstract scheduler is fair says
nothing about a production latency percentile.

Forcing all verification into TLA+ or Lean leaves these gaps uncovered. The
combination that pays off is a model that exposes bad interleavings, small
proofs that lock down tricky local facts, and executable tests that tie both
back to running code.

### Artifacts, introduction points, and maintenance

For a new project, these locations and timing rules make a clean default:

| Tool | Artifact and suggested location | Introduce it when |
|---|---|---|
| TLA+ | `spec/tla/<Protocol>.tla`, finite `.cfg` models, assumptions and action-to-code map | Before committing to a protocol or changing acknowledgment, recovery, fencing, or ownership rules. |
| Lean | `proofs/lean/<Algorithm>.lean`, pinned toolchain/dependencies, theorem and source map | When a risky local algorithm has a stable contract, especially before optimizing or changing representations. |
| DST | Simulator scenarios, fault plans, replay seeds, independent oracles beside integration tests | Early enough to inject time and I/O into the production core. |
| Property/fuzz/tests | Package tests and regression corpus | From the first implementation; keep running them after adding formal methods. |

A useful TLA+ artifact states its exact safety predicates, keeps liveness
predicates separate, records model bounds and fairness assumptions, and
includes the checker command to reproduce a run. When TLC finds a bug, save a
small failing trace as a regression. Always keep the `.cfg` file beside the
spec—without its bounds, you lose track of what a passing finite run actually
checked.

A useful Lean artifact states theorems you can read without reading tactics,
spells out representation bounds and rejected inputs, and maps the modeled
function to production code. Pin dependencies, check proofs in CI, and reject
unfinished proofs or unreviewed axioms. Generated code or a checked refinement
can tighten source correspondence; shared test vectors and differential tests
provide useful evidence, not a proof of equivalence.

Start with one risk at a time. A small model of a dangerous commit boundary
helps before the rest of the system exists, and a focused arithmetic proof
helps in an established codebase without formalizing the runtime. Update the
formal contract and its code map in the same change whenever production
behavior changes.

### Common failure modes

| Anti-pattern | Consequence | Better boundary |
|---|---|---|
| Copying every buffer and helper into TLA+ | State explosion buries the protocol. | Abstract away payloads; keep observable ordering and persistence boundaries. |
| Calling a finite TLC run an unbounded proof | Confidence outruns what the model explored. | Publish the bounds; add induction or refinement when you need the stronger claim. |
| Starting a protocol project by encoding all concurrency in Lean | Semantics and proof machinery swallow the schedule before the first useful result. | Start with a small transition model unless existing proof infrastructure justifies Lean. |
| Proving only ideal integer arithmetic | Width, cast, and overflow bugs slip through. | Model fixed widths directly, or prove range bounds before every machine operation. |
| Assuming reliable delivery to prove recovery | The model rules out the exact failure it was built to check. | Separate safety under arbitrary failures from liveness under eventual recovery. |
| Making the whole transaction atomic | Crashes between flush and reply vanish from the model. | Split actions at real persistence and side-effect boundaries. |
| Trusting a hash as injective without saying so | A cryptographic assumption hides inside the theorem. | State the collision assumption explicitly and separate it from encoding injectivity. |
| Letting proofs drift from code | The verified algorithm stops matching the shipped program. | Maintain source maps, boundary tests, and review triggers. |
| Repeating implementation logic in the oracle | Code and test share the same defect and agree on the wrong result. | Derive the oracle from the external contract and test that it rejects planted violations. |

## Part 2 — Application to Object Store

### Scope and interpretation

Every recommendation below is proposed work; this repository does not yet
contain TLA+ specifications or Lean proofs. Artifact names refer to future
modules, theorems, or test campaigns. Place formal artifacts using the Part 1
paths and put test work in the cited package's test directory. "Inferred
target" marks a proposed invariant that still needs to be established.
Priorities weigh data loss, divergence, and stalled recovery against the size
of the first useful artifact.

The breakdown separates pure functions from protocols inside storage, OCC, and
Merkle because a single package-wide label would blur distinct obligations. It
separates saga recovery from bucket migration because migration's external side
effects require a larger model than log replay alone. CLI entry points are
grouped with their execution packages where they share one contract, while
runtime integration stays separate from command wiring.

### 1. SWIM membership — TLA+, medium priority

[Member ordering](../internal/gossip/member.go) compares incarnation, then
state, then region, with both alive and suspect counting as live. In
[the node](../internal/gossip/node.go), a suspicion timer checks the retained
incarnation before declaring death. Self-updates trigger refutation, and buried
verdicts interact with rejoining nodes under bounded retention.

First artifact: **`MembershipRefutation.tla`** — an old suspicion timer cannot
mark a newer incarnation dead, and active-view entries remain disjoint from
tombstones across delivery, refutation, purge, and rejoin. Model delayed
acknowledgments and gossip, duplicate updates, and an old retained verdict
colliding with a restarted node. Never assume a timeout proves failure.
Eventual convergence needs stable membership, eventual delivery, sufficient
capacity, and an incarnation range that still permits refutation. Because the
code saturates at `MaxUint32`, unbounded refutation is outside its contract.

Medium priority: wrong membership can stall placement and repair, but this
bounded model can wait behind the direct data-loss boundaries below. A Lean
proof of the merge ordering is possible, just not the first risk.

### 2. Reed–Solomon codec — Lean, high priority

[GF arithmetic](../internal/erasure/gf256.go),
[Cauchy matrices](../internal/erasure/matrix.go), and
[the codec](../internal/erasure/codec.go) are pure computations over GF(2^8)
with polynomial `0x11D` and a systematic `[I; C]` matrix, where `k >= 1`,
`m >= 0`, and `k+m <= 256`.

First artifact: **`Erasure.reconstruct_encode`** — for a valid layout and a
successfully allocated encoding, keeping any `k` or more distinct correct
shards allows reconstruction and `Join` at the original length to recover the
exact input bytes. The proof chain needs field-table correspondence,
invertibility of every k-row submatrix, matrix inversion correctness, and
padding/truncation. Treat empty non-nil shards as present and `nil` shards as
erasures. Model non-overlapping codec buffers, valid lengths, representable
allocation sizes, and actual fixed-width operations instead of assuming
arbitrary Go slices satisfy the theorem's premises.

High priority: a codec bug can silently break recoverability under every
protocol. The full proof is substantial; start with the field and matrix lemmas
while keeping the reconstruction theorem as the acceptance target. Detecting
corrupted shards remains the storage layer's job.

### 3. Local chunk durability — TLA+, high priority

[`ChunkStore.Put` and `Delete`](../internal/storage/chunkstore.go) sit on top
of [written and durable disk layers](../internal/env/env.go). `Put` verifies
bytes, rejects conflicting valid content, and syncs before returning success.
An identical retry still syncs because an earlier attempt may have failed at
the sync step. `Delete` likewise syncs a pending deletion even when the written
blob is already absent.

First artifact: **`ChunkDurability.tla`** — after a successful `Put` or a
completed durable `Delete`, a crash preserves that operation's blob state until
a later successful mutation, under the specified `Disk` contract. Model write
success followed by sync failure, identical retries, deletion retries, and a
crash after flush but before reply. Treat checksum verification as a predicate
with an explicit collision assumption, not a hash proof.

High priority: a tiny model targets the gap between written bytes and
acknowledged durable bytes. Runtime filesystem tests still have to verify that
the real disk adapter obeys the abstract contract; the model alone cannot check
the OS.

### 4. Storage encoding and placement — Lean, medium priority

These two belong together as deterministic transformations; neither decides
whether a live distributed placement was actually stored.
[`Manifest.Encode` and `DecodeManifest`](../internal/storage/manifest.go)
validate layouts and stripe tables and reject noncanonical byte forms.
[`Place`, `Replace`, and `regionCap`](../internal/storage/placement.go) rank
nodes deterministically while honoring a feasible per-region cap.

First artifact: **`Placement.place_complete`** — for valid unique membership
with at least `n` nodes, `Place` returns `n` distinct eligible nodes,
independent of input order, with at most `RegionCap` nodes in any region. The
cap is `max(m, c*)`; a bound of `m` per region holds only when region
capacities make it feasible. Prove that `Place` can actually fill all `n`
slots, not just that every returned node obeys the cap.

Follow with `Manifest.decode_encode` over the shared accepted domain of the
encoder and decoder, including the decoder's size bound, canonical varints, and
representable lengths. Do not assume everything that passes `Validate` is also
accepted by `DecodeManifest` without checking both domains. Medium priority:
these functions govern failure-domain resilience and durable metadata
readability, and property tests cover them well while proofs grow.

### 5. Distributed stripe PUT/GET — TLA+, high priority

[`storage.Node`](../internal/storage/node.go) finishes a PUT once every stripe
has `AckQuorum` durable replies (default `min(K+1, K+M)`), while other shard
requests may remain in flight. GET checks shards against the manifest, retries
transient failures, and reconstructs from verified data. Its window bounds
stripes awaiting quorum or decode, not every outstanding RPC.

First artifact: **`StripeAcknowledgment.tla`** — a successful PUT implies every
stripe reached its configured count of distinct durable holder acknowledgments,
and once an operation finishes, its completion callback runs at most once.
Track shard identities and completion flags, keeping erasure reconstruction
behind its local theorem. Include timeout-versus-reply races and late replies
after completion. Be explicit that acknowledgments mark a historical durability
point; later disk loss can still shrink the available shard count.

High priority: bad counting acknowledges data that cannot be read back. Pair
traces with DST readback and corruption scenarios, and do not silently raise
the minimum configurable quorum `K` to `K+1` or `K+M` in the model.

### 6. HTTP API and client — Neither (DST/property/tests), medium priority

[`httpapi`](../internal/storage/httpapi/http.go) strictly parses conditional
headers, maps errors through `StatusTable`, and buffers objects within
configured limits. [`httpclient`](../internal/storage/httpclient/client.go)
escapes key bytes, bounds response bodies, and rejects unrepresentable inputs.
Grouping them lets tests exercise the real transport round trip.

First artifact: **`HTTPConditionRoundTrip`** property/fuzz campaign — every
accepted key and precondition reaches the service with its meaning intact, and
a present malformed precondition header never turns into an unconditional
write. Cover keys with slashes, dots, and percent signs, strong and weak tags,
empty tag lists, oversized bodies, and cancellation. Assert that unavailable
shards map to `503`, not the not-found status used for absent objects.

Medium priority: mangling a precondition can overwrite live data, and
wire-level contract tests catch HTTP framework behavior a pure parser proof
would omit. Move an isolated parser to Lean only if its complexity or churn
justifies it; runtime cancellation ordering is handled separately below.

### 7. HLC and stamp order — Lean, high priority

[`Stamp.successor`, `HLC.Now`, and `HLC.Observe`](../internal/occ/hlc.go) pair
a signed 64-bit wall clock with an unsigned 32-bit logical counter. `successor`
carries logical overflow into wall time and errors at total exhaustion.
`Observe` caps allowed clock lead without overflowing the upper bound.
`Stamp.After` ignores the node tie-break, while `Compare` includes it.

First artifact: **`HLC.successor_strict_or_exhausted`** — for every
representable stamp and node ID, `successor` either returns the smallest
greater wall/logical pair or reports exhaustion exclusively at
`(MaxInt64, MaxUint32)`. Extend this to `Now` monotonicity over reachable HLC
states and `Observe`'s no-mutation-on-rejection rule, covering negative
physical time and clocks near `MaxInt64`. Note that `Observe` rejecting a
remote timestamp does not by itself mean the surrounding merge rejects the
remote record.

High priority: a short proof locks down the exact boundary arithmetic that sets
winner order across all metadata. It delivers a faster first Lean win than the
full codec proof and establishes fixed-width modeling habits for later work.

### 8. OCC reconciliation and persistence — Both, high priority

[`Record.Merge`](../internal/occ/record.go) selects the maximum under
[`Version.Compare`](../internal/occ/version.go): HLC stamp first, then
`VersionID`. [`Store`](../internal/occ/store.go) persists mutations and discard
outbox entries before emitting notifications; failed transactions restore
touched state, including the HLC. Outbox recovery is at-least-once with bounded
deduplication.

First artifacts: **`LWWPersistence.tla`** — a committed concurrent discard has
durable accounting before notification, and failed transactions expose no
committed record change; **`LWW.merge_laws`** — record merge is associative,
commutative, and idempotent under the specified total order. For the Lean
theorem, use identity-consistent versions or compare records modulo their
identity; do not infer equal payloads from SHA-256 without stating a collision
assumption. Keep causal classification distinct from winner order:
[`VersionVector`](../internal/occ/vv.go) and the dot-gap logic decide whether a
replacement is a concurrent loss and whether the writer epoch must rotate.

In the TLA+ model, include persistence failures, crash before emit, crash
before outbox drain, duplicate deliveries, and actor rotation. Eventual replica
agreement requires exchanging the same retained versions and successful
persistence; it does not imply globally serialized conditional writes. High
priority: silent divergence and missing loss accounting directly undermine the
correctness guarantees callers can observe.

### 9. Merkle tree and diff algorithm — Lean, medium priority

[`Tree`](../internal/merkle/tree.go) is a persistent fanout-16 trie where
`Snapshot` shares immutable nodes and `Set`/`Delete` copy paths.
[`Session`](../internal/merkle/diff.go) diffs a local snapshot, while `Answer`
reads the responder's live tree. Frontiers and reply sizes bound the work.

First artifact: **`Merkle.diff_complete`** — for fixed equal-depth trees,
honest replies, no truncation, and the stated hash collision assumptions, a
completed successful diff returns exactly the keys whose presence or value
differs. Prove path partitioning and sorted leaf handling as supporting lemmas,
keep a present zero hash distinct from absence, and extend to snapshot
preservation under later local `Set`/`Delete` operations. Fixing the remote
tree is deliberate: a multi-round diff against a changing remote tree does not
observe a snapshot of that tree.

Medium priority: completeness matters for catching silent divergence, but
proving every pagination and size bound is appreciably larger than HLC
arithmetic. Truncated sessions must never be advertised as complete diffs.

### 10. Merkle anti-entropy worker — TLA+, medium priority

[`Worker`](../internal/merkle/worker.go) scrubs stored bytes, starts bounded
rounds, rejects invalid fetched hashes via `Repairer.Valid`, and checks a
generation counter before accepting callbacks. `Stop` invalidates old work. The
worker is pull-only and add-only; it does not propagate deletions by itself.

First artifact: **`RepairGeneration.tla`** — a callback from a stopped or
superseded round cannot mutate the current round, and repair stores only bytes
accepted by the current validity predicate. Model a fetch delayed across
`Stop`/`Start`, a deadline racing a response, and a validity change between
advertisement and application. Progress is a separate inferred target requiring
stable authoritative data, a healthy source, eventual selection and delivery,
and fair coverage despite per-round repair limits.

Medium priority: bad interleavings can stall repair or apply stale work. A
small model pays off, as long as it neither assumes one round finds every
change nor promises deletion convergence from this package alone.

### 11. Saga engine recovery — TLA+, high priority

[`Engine.write`](../internal/saga/engine.go) validates a transition, appends
and syncs its record, then adopts the new snapshot. It logs intent before
running effects, and attempt tokens reject late callbacks.
[`Resume`](../internal/saga/resume.go) folds legal log transitions and picks
the next action from durable attempts.

First artifact: **`SagaRecovery.tla`** — recovery runs only actions allowed by
the durable log, preserves the pre-pivot retry limit across crashes, and never
enters compensation after a successful pivot. Model intent, external effect,
`Done` record, timeout, and crash as separate actions. A crash after an effect
and before `Done` can repeat the effect, so the model must require the step's
idempotency contract instead of inventing exactly-once execution. Compensation
can include a partly executed pre-pivot step.

High priority: faulty replay can repeat destructive work or abandon cleanup. A
later Lean theorem for the pure `Resume` fold would be useful, though it would
not check the ordering between external effects and durable records.

### 12. Bucket migration — TLA+, high priority

[`saga.Migration`](../internal/saga/migration.go) runs allocate, copy, verify,
flip, and delete-source, with flip as the pivot. Finishing seals the source,
catches up, checks roots again, retires, and promotes; retrying on an already
retired source skips catch-up so new target writes survive.
[`node.migrator`](../internal/node/migrate.go) wires in real metadata and shard
operations, copy intents, staged records, destination verification, and pins.

First artifact: **`MigrationCutover.tla`** — inferred target: migration alone
cannot remove the last recoverable representation of an acknowledged,
unsuperseded object, including after a coordinator stall or crash. Bound the
first model to one bucket, two competing sagas, and a few versions. Model
destination shards and pinning explicitly instead of treating a matching
metadata root as proof that bytes survived. Include stalls past `OrphanGrace`,
copy retries, route changes mid-PUT, crashes across `Retire`/`Promote`, and
cleanup by a superseded saga.

[`commitPut`](../internal/node/objects.go) rechecks bucket writability and
route before committing metadata; model that step alongside migration so it
does not vanish inside an assumed atomic "move bucket" action. Carry the
concrete scenario from
[test coverage for long coordinator stalls](../test/e2e/migstall_test.go) into
the model and replay counterexamples afterward. High priority: this is a direct
destructive boundary spanning several packages.

### 13. Node integration, collection, and loss declaration — TLA+, high priority

[`objects.go`](../internal/node/objects.go) joins shard writes to OCC manifest
commits and later dead-version marking.
[`inventory.go`](../internal/node/inventory.go) ties together expected
manifests, rebuild, collection, and binding absence records. Dead versions wait
out `GCGrace`; orphans wait out `OrphanGrace` and record evidence before
deletion. Loss declaration writes `~lost` before an `IfMatch` tombstone.

First artifact: **`LossEvidence.tla`** — a loss tombstone is always preceded by
a persisted loss record supported by more than `m` binding absence records from
the affected stripe's designated holders, never by timeout alone. Model a newer
manifest racing the `IfMatch`, transient read failures versus verified absence,
metadata delivery, and delayed shard writes. The code explicitly documents a
residual window after a disk wipe where a holder can accept a late shard before
its absence metadata returns. Keep that window visible, and exclude it
explicitly from any stronger no-reappearance claim.

High priority: false loss declarations and unsafe collection destroy live data.
Add a separate inferred `CollectionSafety` invariant covering deletion of
shards that could still back a surviving winner. Model local views and delayed
metadata; do not give nodes the test oracle's global knowledge. Local quota
checks and later recounts in [`node.go`](../internal/node/node.go) are not
global reservations.

### 14. Real runtime integration — TLA+, medium priority

[`Runtime`](../internal/noderuntime/runtime.go) serializes protocol callbacks
on one loop while socket and service goroutines communicate with it.
[`call`](../internal/noderuntime/service.go) tracks `queued`, `running`,
`canceled`, `delivered`, and `left` states to separate cancellation before
execution from an unknown outcome once execution begins.

First artifact: **`CallCancellation.tla`** — a call reported canceled before
execution never starts, completion is delivered at most once, and cancellation
after start is never reported as definitely unapplied. Interleave dequeue,
cancellation, completion, and shutdown. Require progress only while the host
loop can run; do not demand a reply after host failure. The model is small
enough to mirror the actual CAS transitions.

Medium priority: clients need accurate outcome semantics to decide whether to
retry. Keep race, leak, and real socket tests running beside it. Use the
[`vfs` seam](../internal/noderuntime/vfs.go) for crash-contract tests on the
disk adapter; neither this model nor `ChunkDurability` proves that real
filesystem flushes satisfy the abstract `Disk` guarantee.

### 15. Simulator and environment — Neither (DST/property/tests), high priority

[`env`](../internal/env/env.go) requires serialized process calls and deferred
callbacks. [`eventQueue`](../internal/sim/queue.go) orders events by time, then
sequence. [`sim.Disk`](../internal/sim/disk.go) separates written and durable
bytes. [`CheckDeterministic`](../internal/sim/simtest/determinism.go) compares
event and state digests across two runs before checking invariants.

First artifact: **`EnvironmentConformance`** property campaign — generated
operation traces preserve `Disk` durability semantics, callback incarnation
rules, and deterministic event/state digests under fixed scenario inputs.
Compare queue operations against a simple sorted-list oracle and run
crash-before/after-sync traces against the environment contract. Test timer
reset/cancel and stale callbacks across restart, not just final payloads.
Because raw `Time.Add` and `Sub` use signed arithmetic, do not assume wrap-safe
deadline ordering for arbitrary simulated times without a separate contract and
proof.

High priority: an unrealistic simulator can hide defects across every
subsystem. Small Lean lemmas for queue or time arithmetic can follow, but they
cannot verify that the full simulated environment faithfully represents real
runtime failures.

### 16. Metrics and telemetry — Neither (DST/property/tests), medium priority

[`metrics`](../internal/metrics/metrics.go) validates bounded batches and
clones mutable slices at ownership boundaries.
[`Runner`](../internal/telemetry/runner.go) collects and exports under
deadlines. [`CSV`](../internal/telemetry/csv.go) writes a temporary file before
renaming it into the finalized file set. They are grouped because the contract
crosses collection and export.

First artifact: **`TelemetryOwnershipAndRoundTrip`** contract campaign —
modifying a source batch after collection cannot change an exported batch, and
finalized CSV round trips preserve integer values, labels, and batch identity
exactly. Cover integers past floating-point exact range, invalid batches,
failed writes, ignored temp files, and slow adapters during shutdown. Treat
optional file syncing and retention as explicit settings, not a general claim
of durable audit logging. Adapter errors are observability failures, not
evidence that the underlying object operation failed.

Medium priority: bad telemetry can hide or misdiagnose data loss, and contract
and filesystem tests deliver more immediate value than proving format helpers.
Add a narrow concurrency model only if shutdown/export ownership changes.

### 17. objnode command — Neither (DST/property/tests), medium priority

[`cmd/objnode`](../cmd/objnode/main.go) merges JSON config with explicit flags,
validates runtime and HTTP settings, and handles shutdown signals. The core
runtime protocol has its own entry above; this entry covers wiring.

First artifact: **`ObjnodeLifecycleContract`** integration suite — explicit
flags override file values, invalid configuration fails before service startup,
and shutdown drains HTTP and runtime work within the configured policy.
Exercise real processes and exit outcomes, including a runtime panic and
observability settings. Bound shutdown tests with an external test deadline
instead of trusting the code's own timeout to fire.

Medium priority: startup and shutdown bugs can strand in-flight operations, but
formalizing flag parsing or signal handling yields little return. A proof of
core correctness does not test this executable's wiring.

### 18. objsim command — Neither (DST/property/tests), low priority

[`cmd/objsim/main.go`](../cmd/objsim/main.go) runs a named scenario, prints
seed, steps, time, and digests, and outputs a replay command when verification
fails. [`scenarios.go`](../cmd/objsim/scenarios.go) currently registers
`simtoy` scenarios; do not treat this command as exposing every integrated node
scenario.

First artifact: **`ObjsimReplayContract`** CLI test — a fixed registered
scenario and seed reproduce identical digests, and failure output provides an
executable replay invocation with the right exit status. Cover unknown names,
negative seeds, and command quoting. The simulator's protocol checks stay
separate from this command's output contract.

Low priority: bugs here make diagnosis harder instead of putting stored data at
risk, and ordinary CLI tests are far cheaper than a formal model.

### 19. objctl command and execution — Neither (DST/property/tests), medium priority

[`cmd/objctl`](../cmd/objctl/root.go) turns flags into typed commands;
[`internal/objctl`](../internal/objctl/command.go) defines their contract;
[`Run` and `ExitCode`](../internal/objctl/run.go) run them and report outcomes.
Grouping them checks that a user's precondition survives the full path from
`argv` through the injected service to the final output and exit code.

First artifact: **`ObjctlConditionAndExitContract`** table/property suite —
conditional invocations preserve their preconditions into the service call and
map `404`, `412`, usage errors, and other failures to the documented distinct
exit codes. Cover repeated `If-Match` flags, keys with slashes and punctuation,
file errors, and cancellation during migration polling. Test stdout/stderr
separation and JSON output through injected streams, then over a real HTTP path.

Medium priority: dropping a precondition can overwrite data, and these tests
exercise the real command and transport without duplicating them in a prover.
Never treat a CLI success code as evidence of cross-node linearizability.

### 20. objload command and generator — Neither (DST/property/tests), low priority

[`cmd/objload`](../cmd/objload/main.go) builds clients and picks or accepts a
seed. [`Planner`](../internal/objload/plan.go) generates reproducible requests;
[`Pacer`](../internal/objload/pace.go) schedules by request index and rate,
skipping excess lag. [`Run`](../internal/objload/run.go) uses a bounded worker
queue, counts missed work, and lets accepted jobs finish under request timeouts.

First artifact: **`LoadPlanAndPacing`** property suite — a fixed validated
config and seed produce the same planned requests, while controlled-time pacing
reports skipped slots accurately and never turns excess lag into a catch-up
burst. Cover rate and rounding boundaries, and keep planned, missed, and
completed counts separate. A repeatable plan does not make real HTTP completion
order repeatable, and performance claims need measured runs, not a proof of the
planner.

Low priority: `objload` observes and exercises the store without governing its
durability. A future Lean pacing theorem would need floating-point and duration
conversion semantics; simple real-number algebra is not enough.

### 21. End-to-end tests — Neither (DST/property/tests), high priority

[`test/e2e`](../test/e2e/e2e.go) runs shared scenarios on deterministic
clusters and, when enabled, on real `objnode` processes. The
[simulation oracle](../test/e2e/simoracle_test.go) checks acknowledged lineage,
deletion safety, placement spread, and loss declarations.
[Oracle self-tests](../test/e2e/oracle_self_test.go) deliberately feed wrong
bytes, sizes, and hashes to make sure the checks reject them.

First artifact: **`FormalTraceReplay`** regression campaign — turn each small
formal counterexample into a deterministic cluster schedule and verify its
external effect with an independent oracle, adding real-process runs when the
bug depends on runtime behavior. Keep fault plans alongside seeds, and keep the
oracle rejection tests. Specifically replay migration stalls longer than
`OrphanGrace` and cancellation around dequeue instead of relying on random
schedules to hit them.

High priority: this closes the spec-to-code gap and tests cross-component
behavior that isolated models omit. Passing traces supply real implementation
evidence, though they do not prove refinement for all behaviors or replace
proofs.

### Summary table

All artifact names below are proposals. "Neither" means DST/property/tests
are the primary investment; it does not mean the aspect is unimportant.

| Aspect | Category | First artifact | Priority |
|---|---|---|---|
| SWIM membership | TLA+ | `MembershipRefutation.tla` | Medium |
| Reed–Solomon codec | Lean | `Erasure.reconstruct_encode` | High |
| Local chunk durability | TLA+ | `ChunkDurability.tla` | High |
| Storage encoding and placement | Lean | `Placement.place_complete` | Medium |
| Distributed stripe PUT/GET | TLA+ | `StripeAcknowledgment.tla` | High |
| HTTP API and client | Neither (DST/property/tests) | `HTTPConditionRoundTrip` | Medium |
| HLC and stamp order | Lean | `HLC.successor_strict_or_exhausted` | High |
| OCC reconciliation and persistence | Both | `LWWPersistence.tla` + `LWW.merge_laws` | High |
| Merkle tree and diff | Lean | `Merkle.diff_complete` | Medium |
| Merkle worker | TLA+ | `RepairGeneration.tla` | Medium |
| Saga engine recovery | TLA+ | `SagaRecovery.tla` | High |
| Bucket migration | TLA+ | `MigrationCutover.tla` | High |
| Node integration, collection, loss | TLA+ | `LossEvidence.tla` | High |
| Real runtime integration | TLA+ | `CallCancellation.tla` | Medium |
| Simulator and environment | Neither (DST/property/tests) | `EnvironmentConformance` | High |
| Metrics and telemetry | Neither (DST/property/tests) | `TelemetryOwnershipAndRoundTrip` | Medium |
| objnode | Neither (DST/property/tests) | `ObjnodeLifecycleContract` | Medium |
| objsim | Neither (DST/property/tests) | `ObjsimReplayContract` | Low |
| objctl and execution | Neither (DST/property/tests) | `ObjctlConditionAndExitContract` | Medium |
| objload and generator | Neither (DST/property/tests) | `LoadPlanAndPacing` | Low |
| End-to-end suite | Neither (DST/property/tests) | `FormalTraceReplay` | High |

### If we only do three

1. **`MigrationCutover.tla`**: go after the largest destructive cross-package
   boundary first. Include destination pinning and long coordinator stalls, not
   just the five nominal saga steps. The first model can stay small while still
   exploring schedules that threaten acknowledged data.
2. **`HLC.successor_strict_or_exhausted`**: get a compact Lean proof over exact
   machine widths for a function that governs metadata ordering. Its narrow
   scope makes source-correspondence review practical and lays the groundwork
   for later clock and LWW lemmas.
3. **`Erasure.reconstruct_encode`**: establish the algebraic basis of
   recovering data from any `k` correct shards. Budget for the field and matrix
   lemmas instead of stopping at an encode/decode example; every read and
   rebuild depends on this claim once storage identifies the valid shards.

Together these three cover destructive protocol ordering, boundary arithmetic,
and data reconstruction. Keep the existing executable checks running alongside
each artifact, and replay model counterexamples through them. If capacity
permits a fourth, `LossEvidence` is the next protocol model: timeout, proven
absence, and irreversible loss declaration must stay separate states.
