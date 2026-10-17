# Exact-ID core use

The extraction in `CORE-CONTRACT.json` freezes the bounded core of the existing
design. Rust structs in `src/lib.rs` define its JSON bytes. Record and body
revisions are separate from committed KV versions; `expected` always names a
committed KV version returned by get/status. A caller creates and retains its
own random document ID, generation, stable operation ID and explicit claim.

The extraction is selected directly at the local library boundary. It is not an
implementation of the queued schema registry negotiation or the framed scratch
handshake. Unsupported remote/event/bootstrap capabilities are not advertised.
The contract digest is checked before core construction; reads check the exact
stored protocol and record kind. Unknown operation/record fields refuse.

Each record contains its original application operation ID and SHA-256 of the
typed request bytes. Same-ID/different-request reuse refuses when located in the
record or intent, and the shared SDK retains its own operation mismatch controls.
Operation IDs must never be reused. A superseded effect without retained proof
is not replay authority. There is no permanent global operation-ID database.

Create and pin write the exact request to a deterministic intent key before
document CAS. The pin contains its operation provenance. After CAS, the core
rechecks the exact holder record. A closed holder marks the stale pin closed and
returns `HolderClosed` or `CreationUncertainClosed`; its body stays until explicit
reconciliation. A failure in the postcommit sequence returns uncertainty.

After an uncertain result reconnect to the same authority, read the deterministic
document/intent, and reissue the **identical** Request using its original ID and
expected version. A known matching pin can finish postchecking without applying
the document mutation again, including after server restart or dedup expiry.
If the original expected revision was replaced and there is no matching pin,
conflict/reconciliation-required remains. Never mint another operation ID merely
to bypass uncertainty. Pending intents are retained; bounded discovery/rebuild is
still absent, so callers must retain exact intent IDs. No index coverage is claimed.

Explicit reconciliation reads current exact holder/alias witnesses then CASes the
whole document revision. An open or unknown hold retains the body. All closed
pins seal the document irreversibly, remove its logical body, and retain permanent
identity/closure markers. A racing pin/update either changes the revision or meets
the seal and refuses. A missing alias is not evidence of closure. A sharing alias
remains open while any bound session holder is open; `alias reconcile` captures
closure only after every exact bound token has a durable close witness. It retains
bound tokens and a digest reference to their closure witnesses. Permanent holder
records supply those actual references. Explicit final unbind closes the alias.

The source provides cooperative owner equality for holder close, alias changes,
document body update and holder unpin. No delegation or foreign alias namespace
is implemented. Raw same-user KV access can violate cooperative conventions.
Reconciliation itself has no claim-based privilege: it can only consume already
persisted explicit closure witnesses. There are no native registry event inputs.

Every `Core` shares its explicitly supplied `Capacity` allowance with its clones.
It charges encoded record bytes plus 4096 bytes per attempted write and new keys
conservatively, including failed/uncertain attempts. Closure/unpin/reconciliation
spend only their separate closure allowance; pressure retains data. Callers must
provision underlying state/log capacity separately. Restart does not reconstruct
allowance expenditure. The CLI's explicit allowance arguments are for an owned,
isolated pilot; they are not all-writer global quota or reservation evidence.
Pilot-wide document/owner/alias/intent counts, namespace retention assurance and
the proposed 256 MiB/100k-key reserve remain store-owner integration work. The
per-record 64 KiB body, 128 pins, 256 KiB metadata and 1 MiB envelope limits are
enforced by this source. Broader fanout/capacity qualification remains open.

CLI mutations require `--caller`, `--op-id`, explicit capacity arguments and
`--expected` for existing records. For example, after registering a holder:

```text
scratch create --id DOC --holder-session SESSION GENERATION --text-file NOTE --op-id OP --caller OWNER --pipe PIPE --contract-digest DIGEST --growth-bytes BYTES --closure-bytes BYTES --new-keys COUNT
scratch status DOC --pipe PIPE --contract-digest DIGEST
scratch holder close SESSION GENERATION --expected KVREV --closure-ref OWNER_RECEIPT --op-id CLOSE_OP --caller OWNER --pipe PIPE --contract-digest DIGEST --growth-bytes BYTES --closure-bytes BYTES --new-keys COUNT
scratch reconcile DOC --expected KVREV --op-id RECONCILE_OP --caller OWNER --pipe PIPE --contract-digest DIGEST --growth-bytes BYTES --closure-bytes BYTES --new-keys COUNT
```

Only the explicitly named note input is read. Its source remains unchanged after
import and after document seal. There is no native scratch root argument, traversal
or removal operation. Logical seal is not secure erase, memory zeroing or physical
chunk reclamation. A closed witness can remain while document closure is paused
for capacity; no successful reap is reported in that case.
