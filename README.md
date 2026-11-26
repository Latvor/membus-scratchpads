# membus-scratchpads

Rust library and local `scratch` CLI for small held documents in the existing
membus resident. Every holder has an exact ID and caller-owned generation. Only
an explicit owner closure or authorized unpin can end a hold. An absent holder,
process exit, idle interval, session unregister or an old generation never does.

The implemented scope is exact-ID document create/get/status/update, session
holder register/close, scratch sharing alias create/bind/unbind/close, document
pin/unpin, known-intent reconciliation and explicit document/alias closure
reconciliation. All mutations use flush CAS through the shared Rust client,
pinned to `767e078aebf2f584e464c6e87bf296267125e3cc`. No resident store is opened
inside the caller. Existing native folders remain owner artifacts.

Sealing clears the document's body field. Its completed create intent retains the
original request and original body as a current, queryable recovery record. A
create/seal cycle therefore retains body-bearing state beyond historical logs.

See [the frozen protocol extraction](docs/CORE-CONTRACT.json),
[source and receiving results](docs/SOURCE-RECEIVING.md), and
[operating limits](docs/CORE-USAGE.md). The protocol extraction's exact SHA-256 is
`d537f9e8bed9ac4d274c0b5a63d9ab72bea5c7648d364f12fffd72939a2485a8`.

Build with `cargo build --offline --locked`; run `scratch --help` for local CLI
arguments and `scratch contract` for its exact local contract identity. The CLI
requires an explicit Windows pipe; library callers can also use the SDK's TCP
transport where that transport is appropriate. There is no default endpoint.

`Core::new` requires the selected exact digest and an explicit capacity policy.
Default capacity refuses writes. The owned-pilot allowance accounts for growth
and closure separately, including body rewrites. It is **not** a resident reserve
guarantee or shared namespace quota. Installed adoption requires the store owner's
actual reserve and all-writer admission, a compatible schema negotiator, and the
owning caller's acceptance. Same-user claim equality is attribution, not ACLs.

Event-driven reaper integration, registry closure capture, lease/host integration,
bounded index rebuild/listing, schema-registry negotiation and remote scratch
handshake remain unavailable. An explicit reconcile operates only on its named
identity and durable witnesses. There is no automatic reaping guarantee, daemon,
filesystem emulation, native-folder removal or age-based cleanup.

Run deterministic controls with `cargo test --offline --locked --test core`.
Physical receiving controls need the frozen SDK's resident executable: build it
with `cargo build --offline --locked -p membus --bin membus`, set
`SCRATCH_TEST_SERVER` to the resulting executable, then run
with `SCRATCH_TEST_SERVER_SHA256` set to its independently recorded SHA-256:
`cargo test --offline --locked --test resident -- --nocapture`. Only fresh owned
pipe/state is used; each fixture stops and waits for its own resident. Fixture
state, explicit source note and receiving JSON are retained under ignored `var/`.
