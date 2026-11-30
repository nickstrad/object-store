# Reed-Solomon Erasure Coding

With membership from [SWIM Gossip Membership](02-swim-gossip.md), the store spreads object bytes across nodes without tripling disk use. Three-way replication survives two failures, but it carries 200% storage overhead. A `(k, m)` Maximum Distance Separable (MDS) erasure code splits each data block (a **stripe**) into `k` **data shards** and `m` **parity shards**, for `n = k + m` shards in total. Any `k` shards rebuild the stripe, so the code tolerates `m` losses at `m/k` overhead—50% at the default `4+2` layout.

Reed-Solomon coding operates in GF(2^8), where every byte is a field element and arithmetic never overflows. Addition is XOR (`a ^ b`), and lookup tables compute multiplication as polynomial multiplication modulo `x^8 + x^4 + x^3 + x^2 + 1` (`0x11D`) with generator `2`.

To encode a stripe, the codec multiplies a `(k + m) × k` matrix `G` by the `k` data shards byte by byte. The matrix stacks the `k × k` identity `I` over an `m × k` *Cauchy* matrix `C`, written `G = [I; C]` with `C[i][j] = 1 / (x_i ^ y_j)`, `x_i = k + i`, and `y_j = j`. That structure makes the code *systematic*, so clean reads skip decoding altogether, and guarantees that every `k × k` submatrix of `G` is invertible whenever `k + m <= 256`. When shards are lost, Gauss-Jordan inversion of any `k` surviving rows restores the data, and re-encoding rebuilds any missing parity. Because this decoder corrects *erasures* (known missing slots) rather than silent *errors*, checksums and per-object **manifests** turn bad or forged shards into `nil` slots before decoding runs.

## How erasure coding maps to this repository

Two packages build this layer. `internal/erasure` holds the pure math, with no `internal/env`, I/O, floats, or maps. `internal/storage` builds on `internal/env` ([Deterministic Simulation Testing](01-deterministic-simulation.md)) to add shard framing, chunk storage, striping, manifests, placement, and a PUT/GET node.

### Finite-field math and codec

In `internal/erasure`:

- **GF(2^8) tables (`gf256.go`).** Package initialization builds `expTable` (510 entries), `logTable`, and a 64 KiB `mulTable[256][256]byte`. `Inv`, `Div`, and `Log` return `(value, ok)` because zero has none. `MulAddSlice` computes `dst[i] ^= c * src[i]`, with fast paths for `0` and `1`.
- **Opaque matrices (`matrix.go`).** `Matrix` hides its backing slice. `CodingMatrix(k, m)` builds `[I; C]` for `k >= 1`, `m >= 0`, and `k + m <= 256` (`MaxShards = 256`; `m = 0` is valid). It checks `k > MaxShards || m > MaxShards-k` before adding so hostile integers return `ErrInvalidConfig`. `Invert` runs Gauss-Jordan inversion on a copy and returns `ErrSingular` on a zero pivot.
- **Codec (`codec.go`, `errors.go`).** `Split` allocates one buffer for all `k + m` shards and zero-pads the data to `ShardSize = (dataLen-1)/k + 1`. `Encode` writes parity shards with zero allocations when the slices are pre-sized, and `Verify` checks parity, returning `ErrParityMismatch` on a mismatch. `ReconstructData` rebuilds missing data shards, `Reconstruct` rebuilds all missing shards (`nil` marks missing; `[]byte{}` marks empty), and `Join` strips the padding.

### Shards, chunk store, and manifests

In `internal/storage`, each shard carries a 64-byte `OSSH` v1 header followed by its payload (`shard.go`). The header holds magic, version `1`, a reserved zero, `k`, `m`, shard and stripe indices, payload length (capped at `MaxStripeSize = 64 MiB`), `VersionID`, four zero bytes, and a `SHA-256` checksum over the first 32 header bytes plus the payload to catch header flips. `DecodeShard` rejects malformed, oversized, or checksum-failing blobs with `ErrCorrupt`. Blob names follow `shards/<bucket>/<hh>/<version-hex16>/<stripe>.<index>`, where `hh` is the first byte of `SHA-256(bucket/version-hex)`.

`ChunkStore` (`chunkstore.go`) persists shards on `env.Disk`. `Put` verifies the header and checksum first, then branches on what is already on disk: identical bytes re-`Sync` and succeed (staying idempotent and durable even after an earlier unsynced write), different valid bytes return `ErrExists`, and corrupt bytes are overwritten and synced. `Delete` syncs on both the found and `ErrNotFound` paths so crashes cannot resurrect unsynced removals. `Get` and `GetBlob` verify every read, returning `ErrCorrupt`, `ErrNotFound` (joined with `env.ErrNotFound`), or `env.ErrIO`.

`Manifest` (`manifest.go`) records `Bucket`, `Key`, `Version`, `Size`, `ContentSHA`, `Layout`, and per-stripe `ShardRef{Node, Checksum}` entries in canonical `OMAN` v1 format. Decoding checks bounds before allocating and re-encodes the manifest on decode, blocking forged or stale shards.

### Placement and the striped node

Rendezvous hashing in `placement.go` assigns each stripe's `n` shards to distinct nodes. It scores each node using the top 8 bytes of `SHA-256(stripeKey || 0x00 || nodeID)` (breaking ties by `NodeID`) over a cloned, ID-sorted `Membership.Members()`. `regionCap` caps shards per region at `max(m, c*)`, where `c*` is the smallest feasible cap across the regions. At `4+2`, that allows at most 2 shards per region across three regions, `3+3` across two regions, and `1/1/4` across `1/1/10`, avoiding churn on small membership changes. `Replace` keeps live holders at their manifest indices within the cap and fills only vacated slots.

In `stripe.go`, `shardproto.go`, and `node.go`, `Node` implements `env.Process`. It serves `OpPutShard`, `OpGetShard`, and `OpDeleteShard` from `ChunkStore` and maps error sentinels to `CodeAppMin+32..+36` (96–100, registered via `storage.Codes()`).

```mermaid
graph TD
  OBJ[Object bytes] --> RS[Split stripe: k data + m parity]
  RS --> FRAME[64B OSSH header + SHA-256]
  FRAME --> PLACE[Rendezvous + region cap]
  PLACE --> RPC[Send n OpPutShard RPCs]
  RPC --> QUORUM[k+1 durable replies?]
  QUORUM -->|yes| MAN[Advance window / return Manifest]
  QUORUM -->|no| FAIL[ErrUnavailable]
```

<!-- draw-visual: diagrams/03-write-path.mmd -->
```text
┌────────────────────────────────┐
│          Object bytes          │
└────────────────┬───────────────┘
                 ▼
┌────────────────────────────────┐
│Split stripe: k data + m parity │
└────────────────┬───────────────┘
                 ▼
┌────────────────────────────────┐
│   64B OSSH header + SHA-256    │
└────────────────┬───────────────┘
                 ▼
┌────────────────────────────────┐
│    Rendezvous + region cap     │
└────────────────┬───────────────┘
                 ▼
┌────────────────────────────────┐
│     Send n OpPutShard RPCs     │
└────────────────┬───────────────┘
                 ▼
┌────────────────────────────────┐
│      k+1 durable replies?      │
└────────────────┬───────────────┘
                 │
                 ├────────────────────────────┐
                 │                            │
                yes                          no
                 │                            │
                 ▼                            ▼
┌────────────────────────────────┐    ┌──────────────┐
│Advance window / return Manifest│    │ErrUnavailable│
└────────────────────────────────┘    └──────────────┘
```

On `Put`, the coordinator draws a `VersionID` from `env.Rand`, splits the data into stripes (1 MiB by default, with a short final stripe), and keeps up to `Window` (4) stripes awaiting quorum at once. A stripe advances once it collects `AckQuorum` durable replies (default `min(k + 1, k + m)`, within `[k, k + m]`), and the coordinator clears `op.data = nil` on completion so late closures do not pin object memory. If a stripe misses quorum, it returns `ErrUnavailable` joining the shard errors.

```mermaid
graph TD
  FETCH[Fetch k data shards] --> VERIFY[Verify header + manifest SHA]
  VERIFY -->|valid| DECODE[At k valid: invert + Join]
  VERIFY -->|rejected| MORE[Untried parity left?]
  MORE -->|yes| PARITY[Fetch next parity shard]
  MORE -->|no| RETRY[Retry transient errors]
  RETRY -->|none left| FAIL[ErrUnavailable]
```

<!-- draw-visual: diagrams/03-read-fallback.mmd -->
```text
┌────────────────────────────┐
│    Fetch k data shards     │
└──────────────┬─────────────┘
               ▼
┌────────────────────────────┐
│Verify header + manifest SHA│
└──────────────┬─────────────┘
               │
               ├──────────────────────────────────────┐
               │                                      │
             valid                                rejected
               │                                      │
               ▼                                      ▼
┌────────────────────────────┐            ┌──────────────────────┐
│ At k valid: invert + Join  │            │ Untried parity left? │
└────────────────────────────┘            └───────────┬──────────┘
                                                      │
               ┌──────────────────────────────────────┤
               │                                      │
              yes                                    no
               │                                      │
               ▼                                      ▼
┌────────────────────────────┐            ┌──────────────────────┐
│  Fetch next parity shard   │            │Retry transient errors│
└────────────────────────────┘            └───────────┬──────────┘
                                                      │
┌────────────────────────────┐                        │
│       ErrUnavailable       │◄──────none─left────────┘
└────────────────────────────┘
```

On `Get`, the coordinator validates the manifest and builds `man.Layout.Codec()` if the object's `(k, m)` differs from its default. For each stripe, it fetches the `k` data shards first and falls back to parity shards whenever a shard is rejected. Once all `n` shards have been tried, transient errors (`env.ErrIO`, `env.ErrTimeout`, `env.ErrUnreachable`) retry every `RetryBackoff` (50 ms) up to `MaxShardAttempts` (4); `ErrCorrupt` and `ErrNotFound` never retry. Completion verifies `ContentSHA`, and callbacks fire once asynchronously (`Clock.AfterFunc(0)` on early paths).

### Design choices and what each costs

- **Cauchy over Vandermonde.** A Cauchy matrix is systematic and MDS for `k + m <= 256`, at the cost of capping total shards at 256 in GF(2^8).
- **Per-call O(k^3) inversion, no cache.** Re-inverting on each decode keeps the codec stateless and deterministic. That costs ~64 ops at `k = 4` and ~2M ops at `k = 128`.
- **Erasures only, guarded by hashes.** Decoding erasures alone keeps the math simple and blocks forgery, at the cost of verifying every read against a manifest.
- **Early quorum ack.** Advancing a stripe at `k + 1` replies avoids blocking on a paused holder, but leaves up to `N - AckQuorum` requests per stripe in flight for up to `RequestTimeout` (1 s).
- **Buffered `Get` and standalone placeholders.** The wire protocol and codec stream per stripe, while `Node.Get` buffers the object. `StaticMembership`, random `VersionID` values, and single-layout `Put` keep `internal/storage` standalone before [The Object Store and Sync Engine](07-object-store-and-sync-engine.md) wires it to [SWIM Gossip Membership](02-swim-gossip.md), [Merkle-Tree Anti-Entropy](04-merkle-anti-entropy.md), and [Optimistic Concurrency Control](05-optimistic-concurrency-control.md).

### Testing on the simulator

Deterministic simulation testing (`TestStripedPutGetDST`) runs 20 nodes across 3 regions on `internal/sim` with a `4+2` layout, 16 KiB stripes, and 11 objects ranging from 0 B to 6 stripes + 4,093 B. At each PUT, it verifies via `PeekDurable` that `>= k + 1` shards are durable. During 60 chaos GETs and a sweep from every region, a nemesis injects bit-rot, wipes, and read errors under `Budget{MaxDamagedPerGroup: m, GroupOf: storage.StripeGroup}`; a second mode lifts the budget and rots `m + 1` shards of one stripe. Seed `987691` hit three sequential read errors within `m = 2`, which motivated adding transient retries. Canaries toggling `PlantSkipChecksum` (`TestCanaryChecksumSkipBreaksCorruptionProperty` and `TestCanaryChecksumSkipFailsStripedDST`) fail on bad bytes and on `ContentSHA` (`ErrCorrupt`).

## Key pieces in code

GF(2^8) inner loop in [`internal/erasure/gf256.go`](../../internal/erasure/gf256.go):

```go
func MulAddSlice(c byte, src, dst []byte) {
	n := min(len(src), len(dst))
	src, dst = src[:n], dst[:n]
	switch c {
	case 0:
		return
	case 1:
		for i, s := range src {
			dst[i] ^= s
		}
		return
	}
	t := &mulTable[c]
	for i, s := range src {
		dst[i] ^= t[s]
	}
}
```

Systematic Cauchy construction in [`internal/erasure/matrix.go`](../../internal/erasure/matrix.go):

```go
func CodingMatrix(k, m int) (Matrix, error) {
	if err := validConfig(k, m); err != nil {
		return Matrix{}, err
	}
	c := newMatrix(k+m, k)
	for i := 0; i < k; i++ {
		c.data[i*k+i] = 1
	}
	for i := 0; i < m; i++ {
		x := byte(k + i)
		row := c.row(k + i)
		for j := 0; j < k; j++ {
			// x >= k > j, so x^byte(j) is always non-zero and Inv succeeds.
			row[j], _ = Inv(x ^ byte(j))
		}
	}
	return c, nil
}
```

`shardExpect.verify` in [`internal/storage/stripe.go`](../../internal/storage/stripe.go) converts corruption and mismatches into `ErrCorrupt` erasures:

```go
func (e shardExpect) verify(index int, blob []byte, want *[32]byte) ([]byte, error) {
	h, payload, err := DecodeShard(blob)
	if err != nil {
		return nil, err
	}
	switch {
	case h.K != e.k || h.M != e.m:
		return nil, fmt.Errorf("storage: shard %d: code k=%d m=%d, want k=%d m=%d: %w", index, h.K, h.M, e.k, e.m, ErrCorrupt)
	case h.Index != index || h.Stripe != e.stripe || h.Version != e.version:
		return nil, fmt.Errorf("storage: shard %d: belongs to version %s stripe %d index %d: %w", index, h.Version, h.Stripe, h.Index, ErrCorrupt)
	case h.PayloadLen != e.shardSize:
		return nil, fmt.Errorf("storage: shard %d: payload %d bytes, want %d: %w", index, h.PayloadLen, e.shardSize, ErrCorrupt)
	case want != nil && h.Checksum != *want:
		return nil, fmt.Errorf("storage: shard %d: checksum differs from the manifest: %w", index, ErrCorrupt)
	}
	return payload, nil
}
```

`regionCap` in [`internal/storage/placement.go`](../../internal/storage/placement.go) computes `max(c*, m)`:

```go
func regionCap(sizes []int, n, m int) int {
	total := 0
	for _, s := range sizes {
		total += s
	}
	if n < 1 || total < n {
		return 0
	}
	for c := 1; ; c++ {
		sum := 0
		for _, s := range sizes {
			sum += min(s, c)
		}
		if sum >= n {
			return max(c, m)
		}
	}
}
```

## What the tests show, and what they do not

Measured in the 4-core Docker container (shared CPU, so MB/s varies with load):

- **Throughput (`4+2`, 1 MiB stripe, pure Go).** `BenchmarkEncode1MiBStripe` ran at 481 MB/s with 0 allocations (483 MB/s, or 2.17 ms/stripe, in an earlier run). `BenchmarkReconstructTwoDataShards1MiBStripe` (2 data shards missing) reached 394 MB/s (297 MB/s earlier), and `BenchmarkReconstructAllMissing1MiBStripe` (1 data + 1 parity missing) reached 390 MB/s (211 MB/s under load).
- **Memory (`BenchmarkStripedPutGet8MiB`/`32MiB`, `-benchtime 1x`).** On 9 simulated nodes with 1 MiB stripes and `Window = 4` (heap sampled after GC every 10 events), the 8 MiB object peaked at 36.9 MiB above baseline (12.0 MiB durable), and the 32 MiB object peaked at 135.2 MiB above baseline (48.0 MiB durable). Subtracting two disk layers (~2× durable) and the buffered GET leaves ~5 MiB and ~7 MiB inferred for coordinator state and in-flight messages.
- **Algebra, properties, fuzzing, race, coverage.** The GF(2^8) tables matched bitwise multiplication for all 65,536 pairs. MDS passed exhaustively for `k <= 6, m <= 6`, by sampling for `k, m <= 64`, and at `k = m = 128`. All `rapid` properties passed at 2,000 checks, and `TestPropChunkStoreModel` passed at 20,000 checks. Three 30 s fuzz runs produced 0 crashers and 0 skipped seeds across 11 + 11 + 7 seeds: `FuzzGF256` ran 245,137 executions, `FuzzErasureCoding` ran 18,227 executions up to `k = 256` and 64 KiB (multi-MiB payloads live in `TestPropRoundTrip` and `TestRoundTripMultiMB`), and `FuzzShardDecode` ran 230,868 executions. `go test -race` passed (including `-count=3` on `internal/storage`). Coverage reached 98.4% in `internal/erasure` and 97.8% in `internal/storage`, and `detlint`, `go vet`, `gofmt`, `paniccheck`, and stdlib-only imports passed on all 12 product files.
- **500-seed sweep (`TestStripedPutGetDST`, base 987654 + seed 987691 = 501 runs, 46,593 GETs/mode).** Within the fault budget, all 46,593 GETs returned exact bytes with 0 `ErrUnavailable`, 33,426 fallbacks, 22,201 faults applied, and 22,912 shards rejected. Maximum PUT latency was 294 ms (bound 2 s), maximum GET latency was 643 ms (bound 3 s), maximum mean requests/stripe was 8 (bound 24), and the fewest durable shards at PUT ack was 5 (`k + 1`). With the budget lifted and `m + 1` shards rotted, 12,959 GETs returned exact bytes, 33,634 returned `ErrUnavailable`, and 0 returned wrong bytes, with a maximum GET latency of 872 ms and a maximum mean of 15 requests/stripe.
- **Adversarial and regression tests.** An independent 42-check harness held 41 checks; 1 (`window-pending-stripes`) stays broken against old wording because `Window` was narrowed below. Regression tests pin four fixes: syncing `ChunkStore.Put`/`Delete` on identical-byte and absent paths, non-re-entrant `Node.Put` placement-failure callbacks, overflow-safe `k + m`, `ShardSize`, and `Identity` bounds, and non-skipping fuzz seeds.

### Narrowed claims

1. **Availability within the fault budget.** Once fault-free writes have settled on all `k + m` shards, permanent damage (bit-rot or wipe) within `MaxDamagedPerGroup = m` never makes a GET unavailable. A PUT acknowledged at quorum may still hold fewer than `k + m` shards and cannot yet tolerate `m` additional losses ([The Object Store and Sync Engine](07-object-store-and-sync-engine.md#shard-collection-and-loss-declaration)). Transient read errors can still fail a GET if they hit more than `m` shards of one stripe faster than 4 attempts per shard outlast them (`env.ErrIO` is among the causes; 0 were observed in 46,593 GETs). *Why:* the budget caps instantaneous damage, whereas a GET spans time and read errors are consumed on read (as in seed `987691`).
2. **What `Window` bounds.** `Window` bounds the number of stripes awaiting quorum (on PUT) or decode (on GET), not individual requests in flight to slow holders. After quorum, up to `N - AckQuorum` requests per stripe (1 at `4+2`, quorum 5) remain outstanding until reply or `RequestTimeout` (1 s). Across the object, that is at most `stripes × (N - AckQuorum)` requests and `(N - AckQuorum)/k` of object size (25% at defaults): `1 + 1 + len(blobName) + 64 + ceil(L/k)` bytes each, or 256 KiB + 98 B for a 1 MiB stripe in bucket `"b"`. `Put` still clears `op.data` at ack (`TestNodePutReleasesTheObjectAtTheAck`). *Why:* capping slow-holder requests by `Window` would throttle PUTs to `Window` stripes per `RequestTimeout` whenever a single holder pauses.

### What the tests do not prove

Behavior is proven only on simulated `env.Disk` and `env.Transport`, not on real OS filesystems, sockets, disk-full errors, sector torn writes, or the concurrent goroutines introduced in [The Object Store and Sync Engine](07-object-store-and-sync-engine.md). `TestStripedPutGetDST` does not crash nodes during PUT; crash durability of `ChunkStore` is proven separately by `TestPropChunkStoreModel`, while the simulator checks `>= k + 1` durable shards at ack. Per-bucket PUT layouts, `Get` size caps, and streaming HTTP reads are unbuilt. Dynamic membership, metadata versions, anti-entropy, and shard GC are added in [Merkle-Tree Anti-Entropy](04-merkle-anti-entropy.md), [Optimistic Concurrency Control](05-optimistic-concurrency-control.md), and [The Object Store and Sync Engine](07-object-store-and-sync-engine.md). Finally, the request check bounds total requests at `stripes × 24` (the logged value is a per-GET mean), and the benchmarks use pure-Go tables without SIMD.

## Go deeper in the repo

- **Erasure (`internal/erasure/`):** [`gf256.go`](../../internal/erasure/gf256.go), [`matrix.go`](../../internal/erasure/matrix.go), [`codec.go`](../../internal/erasure/codec.go), [`errors.go`](../../internal/erasure/errors.go); tests/fuzz/bench in [`gf256_test.go`](../../internal/erasure/gf256_test.go) (`FuzzGF256`), [`matrix_test.go`](../../internal/erasure/matrix_test.go), [`codec_test.go`](../../internal/erasure/codec_test.go) (`FuzzErasureCoding`), [`fuzzseeds_test.go`](../../internal/erasure/fuzzseeds_test.go), [`bench_test.go`](../../internal/erasure/bench_test.go).
- **Storage (`internal/storage/`):** [`shard.go`](../../internal/storage/shard.go), [`chunkstore.go`](../../internal/storage/chunkstore.go), [`stripe.go`](../../internal/storage/stripe.go), [`manifest.go`](../../internal/storage/manifest.go), [`placement.go`](../../internal/storage/placement.go), [`shardproto.go`](../../internal/storage/shardproto.go), [`node.go`](../../internal/storage/node.go), [`errors.go`](../../internal/storage/errors.go); tests/fuzz/bench in [`shard_test.go`](../../internal/storage/shard_test.go) (`FuzzShardDecode`), [`stripe_test.go`](../../internal/storage/stripe_test.go), [`chunkstore_test.go`](../../internal/storage/chunkstore_test.go), [`placement_test.go`](../../internal/storage/placement_test.go), [`node_test.go`](../../internal/storage/node_test.go), [`node_repair_test.go`](../../internal/storage/node_repair_test.go), [`dst_test.go`](../../internal/storage/dst_test.go), [`bench_test.go`](../../internal/storage/bench_test.go).

Replay the pinned transient-fault seed or run codec benchmarks:

```sh
docker compose run --rm dev go test ./internal/storage -run '^TestStripedPutGetDST$' -seed=987691 -v -count=1
docker compose run --rm dev go test ./internal/erasure -run '^$' -bench . -benchmem
```

## Sources and further reading

- **Irving S. Reed and Gustave Solomon, "Polynomial Codes over Certain Finite Fields" (SIAM, 1960).** Finite-field polynomial construction behind MDS erasure codes.
- **James S. Plank, "A Tutorial on Reed-Solomon Coding for Fault-Tolerance in RAID-like Systems" (1997) and Plank & Ying Ding (2005).** Byte-wise GF(2^8) math and why naive Vandermonde matrices can fail MDS.
- **Johannes Blömer et al., "An XOR-Based Erasure-Resilient Coding Scheme" (ICSI TR-95-048, 1995).** Cauchy Reed-Solomon matrices over GF(2^w).
- **Backblaze Vaults and `JavaReedSolomon` write-ups.** Parity ratios, stripe sizing, table lookups, and shard repair.
- **Ceph Erasure-Coded Pools documentation.** Mapping `(k, m)` profiles onto failure domains.
- **David G. Thaler and Chinya V. Ravishankar, "Using Name-Based Mappings to Increase Hit Rates" (1998).** Highest Random Weight (rendezvous) hashing.

## The C4 diagrams this chapter adds

- **[Diagram 5 — Component: erasure (`internal/erasure`)](../../docs/c4/05-component-erasure.md):** adds the Level 3 view of `internal/erasure` and its six components — `GF(2^8) arithmetic`, `Matrix inversion`, `Systematic Cauchy coding matrix`, `Encode`, `Reconstruct`, and `Verify` — along with their internal dependencies (3–11) and the `Storage engine` calls into `Encode` and `Reconstruct` (1–2; `Verify` has no product caller).
- **[Diagram 9 — Component: storage (`internal/storage`)](../../docs/c4/09-component-storage.md):** adds the Level 3 view of `internal/storage` and its seven components — `Shard file format`, `Local chunk store`, `Object striping`, `Object manifest`, `Placement`, `Shard request protocol`, and `Object put and get paths` — together with their internal edges (2, 4, 6, 8, 10, 13–15), the striping call into `Erasure coding` (3), the `internal/env` calls (7, 9), and the `Membership` interface that `Placement` reads from `Node core` (5).
- **[Diagram 2 — Container, domain view](../../docs/c4/02-container.md)** and **[Diagram 3 — Container, runtime and environment view](../../docs/c4/03-container-runtime.md):** add `Erasure coding (internal/erasure)` (Diagram 2) and `Storage engine (internal/storage)` (Diagrams 2 and 3), the `Storage engine -> Erasure coding` edge (Diagram 2, relationship 10), `Storage engine -> internal/env` (Diagram 3, relationship 16), and the `Node core` storage edges (Diagram 2, relationships 5 and 11; Diagram 3, relationship 11).
- **[Diagram 1 — System Context](../../docs/c4/01-system-context.md):** adds peer shard transfers (sending and fetching shards) to relationship 3 between `Object Store` and `Peer objnode nodes`.
