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
