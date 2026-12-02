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

## Disk Telemetry and Reclaim Plans

`disk_telemetry` and `scratch footprint|reclaim-plan|disk-watermark` (plus
`scratch artifact footprint|reclaim-plan`) only read. They report exact bytes per
session holder and per artifact run, labelled active, idle-unfinished or
owner-completed. Idle-unfinished scratchpads stay retained and are never reclaim
candidates. A reclaim plan is a dry run that lists only scratchpads with an explicit
owner closure witness or consumption receipt; the explicit reconcile or reap does
any release. The watermark advises when available space drops below 700 GB
(700,000,000,000 bytes, adjustable with `--warn-free-bytes`) and deletes nothing.

## Watermark-Targeted Artifact GC

`scratch_gc::ScratchGc` and `scratch artifact gc` collect every run the caller owns
in one scratch root. Exactly one explicit mode is required: `--dry-run` reports the
selection and changes nothing; `--execute --op-id ID` removes it. The only candidates
are payloads whose explicit consumption receipt has passed its retention deadline.
Unconsumed payloads (active or idle), in-flight write reservations, consumed payloads
inside their retention window, other owners' runs, untracked files, run locks and
directories are never removed, and the receipt counts each of them.

Selection is deterministic. Candidates are ordered by eligibility time, run hash and
artifact ID, and the shortest prefix whose measured file bytes cover the deficit to
`--target-free-bytes` (default 700,000,000,000) is selected. Nothing is selected when the
volume already meets the target. Execution re-checks each payload under its run lock,
removes it through the fenced reap path and stops at the first error. The reclamation
receipt (files removed, exact bytes reclaimed, budget released, skipped counts per
class, pre- and post-collection free space) is stored in Membus under
`scratch-gc/v1/`. A replay of the same operation ID returns the stored receipt.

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

On Windows, use Git, Python 3.10 or newer, PowerShell 7, and a Rust toolchain
with Clippy. Set `EVAL_LAUNCHER_SCRATCH` to a private directory outside the
checkout on the same volume. Keep that setting for verification and push.

```powershell
python -B tools/verify.py install-hook
lineup run --uses cpu=8,mem=8 -- python -B tools/verify.py verify
git push origin main
```

Install the adapter after installing the checkout's Pushscreen hook. The adapter
passes Git's original arguments and ref tuples to the existing hook, then
requires a successful Windows receipt for each outgoing commit. Initial refs
require the same full-tree verification as updates. Deletions still go through
Pushscreen. Receipts and command logs are written under the configured scratch
directory.

For verification before commit, stage the complete candidate and pass
`verify --staged` to the same lineup command. After committing, run
`python -B tools/verify.py bind-staged` to attach the result to a clean commit
with the exact tested tree and parent.

The Windows runner scans Cargo manifests and lockfiles for prohibited SQLite
dependencies, validates the checked-in semantic profile and baseline, runs
locked Clippy for all targets with warnings denied, and runs the full locked
Cargo test suite.

## Semantic Quality Controls

This repository tracks architectural layer boundaries, hotspot scores, circular dependency counts, lint suppression hygiene, and write-target isolation using [semantic-profiler](https://github.com/nestharus/semantic-profiler) via `semantic-profile.json` and `semantic-baseline.json`.

To verify all declared architectural budgets and compare against the committed baseline:

```sh
semantic-profiler check . --require-profile --base semantic-baseline.json
```
