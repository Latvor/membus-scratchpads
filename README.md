# membus-scratchpads

Rust library and local `scratch` CLI for held documents with explicit owner-closure
witness semantics over `membus` v2. Every holder has an exact ID and caller-owned
generation. Only an explicit owner closure witness or authorized unpin can end a
hold. An absent holder, process exit, idle interval, session unregister, or old
generation never does.

## Hard Retention Invariant

**Unsealed held scratchpads NEVER expire by TTL and are NEVER automatically deleted.**
An idle or unknown holder MUST remain retained until an explicit owner-closure
witness is recorded and reconciled. Cold archival via `membus::TieringManager` may
ONLY ever apply to explicitly sealed closure artifacts, never unsealed holds.

## Architecture

### `v2_resident::ScratchpadsV2` (`membus.scratchpads/2`)

Built directly on `membus` v2 (`195d00d53d5a2231ab75d08911e214d2ab56bf2b`):

- **Single-Tx Atomic Create & Pin (`commit_indexed_tx` + `VersionGuard` + `Ack::Flush`):**
  Every referenced `holder` (and open bound sessions for an `Alias`) is guarded as
  open inside the exact same RocksDB `OptimisticTransactionDB` commit as `doc/<id>`.
  If a holder closes concurrently, RocksDB atomically rejects the commit with
  `Error::Conflict`, eliminating v1's 3-step `pin_intent` 2PC and postcheck
  split-brain states.
- **Content-Addressed Binary Bodies (`CF_BLOB`):**
  Raw binary payloads (up to 16 MiB) are persisted via `put_cas_blob` / `get_cas_blob`
  with native SHA-256 verification and readback length/digest checks, eliminating
  v1's 4x JSON `[u8]` integer-array inflation and 64 KiB cap. Document metadata
  records `body_sha256` and `body_len`, failing closed with `Error::Corrupt` on
  tamper or missing blobs. A body flush precedes the guarded metadata commit.
  A losing metadata write can leave a CAS body resident and its attempt charged.
  The pinned Membus API provides no reference-aware reclamation for these bodies.
- **Durable Update Replay:** New updates store a digest-only receipt alongside
  the document and its index changes in the same transaction. Replaying the
  same document, operation ID, and payload returns the original version even
  after another update. New updates use one new-key allowance for the receipt.
  Records written before receipt support retain their last-operation replay.
- **Reverse Holder-to-Document Edges (`idx_edge`):**
  Every `Create`, `Update`, `Pin`, `Unpin`, and `Reconcile` atomically maintains
  bidirectional `holder --holds--> doc` (and `session --binds--> alias`) graph edges
  in `idx_edge("holder_doc")`, enabling O(degree) `list_held_by_holder` enumeration
  when a holder closes. The holder and alias page cursors are opaque and bound
  to the snapshot sequence and query. On `Error::Conflict`, discard the prior
  pages and restart enumeration without a cursor.

### Pure Offline `Core<B: Backend>` (`membus.scratchpads/1`)

The pure offline `Backend` trait, `Core<B>`, and frozen v1 protocol extraction
remain preserved for deterministic offline contract verification. See
[the frozen protocol extraction](docs/CORE-CONTRACT.json),
[source and receiving results](docs/SOURCE-RECEIVING.md), and
[operating limits](docs/CORE-USAGE.md). The protocol extraction's exact SHA-256 is
`d537f9e8bed9ac4d274c0b5a63d9ab72bea5c7648d364f12fffd72939a2485a8`.

## Verification

```sh
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --no-fail-fast
```

## Semantic Quality Controls

This repository tracks architectural layer boundaries, hotspot scores, circular dependency counts, lint suppression hygiene, and write-target isolation using [semantic-profiler](https://github.com/nestharus/semantic-profiler) via `semantic-profile.json` and `semantic-baseline.json`.

To verify all declared architectural budgets and compare against the committed baseline:

```sh
semantic-profiler check . --require-profile --base semantic-baseline.json
```

CI (`.github/workflows/ci.yml`) enforces `[lints]` via `cargo clippy --locked --all-targets -- -D warnings`, runs `cargo test --locked`, enforces the zero-SQLite dependency policy, and validates `semantic-profile.json` and `semantic-baseline.json` invariants on every push and pull request.
