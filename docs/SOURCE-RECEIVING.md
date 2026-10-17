# Source and receiving evidence

The core was built on Windows with the locked shared SDK candidate
`6ddda67ad9558282b2c76a14181acf24ed42fdee`. Registry dependencies were checked by
depguard; young libc and unicode-ident selections were replaced by older allowed
locked versions. The own-account SDK's private commit lookup returned 404 in
depguard; its exact local Git source and fetched Cargo revision matched the
selected first-party candidate. That source identity, not the lookup failure,
is the basis for executing this trusted own-account code.

Initial deterministic controls: ten passed. They cover irreversible exact-ID
seals, no writes on get, alias A/B lifetime and final unbind, independent pins,
old generations, unknown retention, cooperative caller equality, postcheck close,
interrupted/lost-reply intent recovery, conflicting pin/seal/update ordering,
growth refusal with closure allowance, exhausted closure allowance retaining data,
and malformed/unsupported inputs. These are injected state/transport controls;
they do not prove event delivery, a lease fence or shared global capacity.

The physical receiving fixture built and started the frozen SDK resident on a
fresh unique pipe and owned state. A separate `scratch` CLI process read an
explicitly named note and created a flush-committed document at KV version 4.
Independent Rust connections used the shared SDK for further pins and alias
operations. Closing A retained the note while alias A/B still had B. Concurrent
pin/update at one expected revision produced one committed update and one
committed conflict. Resident restart changed epoch 1 to 2 and preserved the
acknowledged document at version 12. Explicit B closure, alias reconciliation and
document reconciliation sealed at version 16. A separate CLI status read the seal.

The input note's SHA-256 was
`716e04e3c6e41e649d56f519e1f8a7f831f392511a4e66d16911b9950d483434`.
The fixture read it again and verified unchanged bytes after seal. The contract
SHA-256 was `3370358f428d5b8253e74ee75dfa2dc33e749d57a99292e1793a897bd5a369a2`.
Raw CLI outputs, resident logs/state and `receiving.json` remain under the owned
ignored receiving fixture directory in `var/`. The fixture killed and waited for
its own resident, including on unwind; it did not contact the installed service.

This demonstrates compatible receiving use of the bounded source core. It does
not establish installed/default adoption, automatic reaper coverage, namespace
reserve assurance, native folder migration/deletion, complete index rebuild,
registry/lease/host integration, or broad scratchpad framework replacement.
No production scratch-note implementation has been identified as superseded by
this bounded receiver, so no source deletion is claimed.

## Corrected controls

The corrected candidate passes 15 deterministic controls and two physical
receiving controls. Additional sequential and injected-overlap cases distinguish
closed A/open B/new C binding, fully closed previous membership refusing extension,
persisted alias seal refusing bind, newly bound member closure at postcheck,
identical bind recovery, unknown prior membership, and old/new alias generations.
Pin 129 and independently excessive encoded metadata refuse with unchanged
document, intent namespace, write count and local allowance.

The physical receiver now exercises closed A/open B/new C binding and late bind
refusal, then checks an independently successful update's exact bytes and body
revision before comparing its full snapshot across restart. A post-seal intent
read explicitly verifies that the original create request and original body remain
queryable. Seal clears the document field; it does not release all current body
copies or immediately reduce storage demand to metadata.

Another isolated fixture injects a lost response by consuming the real resident's
reply prefix and returning a timeout to the shared SDK. The SDK marks its actual
connection unusable. An independent connection observes both the applied document
and incomplete intent before resident restart. Across epoch 1 to 2, the identical
request completes its intent with the same document version 3 and body revision 1.
A counting adapter records zero document CAS calls during recovery and replay.
This is an injected physical-transport failure with real SDK/resident behavior,
not elapsed dedup-expiry evidence. The deterministic backend separately supplies
no operation-ID dedup assistance. No 24-hour expiry experiment was run.

Both physical controls read and verify the actual server executable against the
independently recorded build SHA-256
`bca718205dc31f0562452866618b1cc00a51095c8cd247a8b4c3d9de3fbda568`.
The build record associates that binary with `cargo build --offline --locked -p
membus --bin membus`, the locked candidate and compiler identity. Raw test output,
build record, binary digest and revised receiving JSON are retained in `var/`.
The fixture's configured source string alone is not binary identity evidence.

## Closure representation controls

A newly executed regression reproduced the former boundary: 90 legal escaped
session pins with a 64 KiB body were admitted, then final reconciliation with
permitted 200-NUL-byte references returned `Capacity` despite ample closure
allowance. The raw failing result is retained separately from corrected runs.

Growth now validates worst permitted closure-reference and changing-envelope
encoding before publishing intent, charging allowance or mutating state. Both
the 256 KiB metadata and 1 MiB record limits remain. Closure writes validate their
actual representation. No string restriction, evidence truncation, limit bypass,
storage split or global capacity service was added. The tests also retain actual
encodable closure of a former admitted record shape, without claiming universal
retroactive compatibility.

The corrected suite contains 18 deterministic and three physical controls. It
covers the prior unsafe growth, accepted escaped populations, partial/final
closure, short-ID 128-pin populations, owner unpin, interrupted-pin postcheck
with a body-sized rewrite, holder/alias closure and maximally escaped changing
operation IDs. Exact closure witnesses are compared, not replaced with shorter
references. The prior insufficient-byte-allowance retention/replenishment control
remains separate.

The added physical receiver admitted 69 dense pins and refused the next unsafe
growth without document change, fresh intent, backend CAS or allowance change.
After all but the final holder explicitly closed, partial reconciliation retained
the complete 64 KiB body and exact closure references. Its record was 521,587 bytes,
including 259,446 metadata bytes. Final explicit closure and a 200-byte escaped
operation ID produced a 261,830-byte sealed record, within the fixed metadata
limit. Independent restart readbacks matched the full partial and sealed
snapshots at epochs 1, 2 and 3. This used the same measured SDK resident binary.
It establishes that fixture's representation headroom, not a production namespace
reserve, general throughput result or installed reaper acceptance.

## Independent association qualification

The amended deterministic and dense physical controls construct expected pins
from admitted issued create/pin requests, independently hashing each exact request,
and apply the references from issued owner closure operations. They compare exact
holder kind, ID and generation, pin operation ID, request digest and closure
reference, including cardinality and duplicate detection. Open, partial and sealed
documents are checked against those expectations; the physical receiver checks
them again after both restarts. Snapshot equality remains supplementary evidence.
The dense control preserves the original 200-NUL-byte identities and references.

A compact deterministic case uses two generations with the same session ID and
an alias with the same ID/generation as one session, plus differing closure
references. Deliberately altered result copies with collapsed holder tokens,
reassociated witnesses, changed provenance or missing/duplicate pins must fail
the oracle. These are synthetic oracle controls, not observed production defects.
The amended suite has 19 deterministic controls. Production code and dependencies
are unchanged from the preceding closure representation qualification, so its
CLI/update/race and uncertainty receivers retain their stated applicability.

PLAN's historical approximately 51.2-second calculation assumes 50 ms per flush.
The selected SDK resident's isolated serial flush path bypasses gathering and
spacing; that calculation is not a current latency floor. No throughput or
population performance qualification is claimed.
