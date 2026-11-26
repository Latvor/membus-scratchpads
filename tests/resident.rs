//! Physical receiving controls. Only unique fixture pipe/state and explicitly named files.
#![cfg(windows)]
use membus::{
    client::{Client, Options, Transport},
    pipe_io::Pipe,
};
use membus_scratchpads::{resident::Resident, *};
mod common;
use common::{associations_match, expected_pin};
use std::{
    fs,
    io::{self, Read, Write},
    os::windows::{process::CommandExt, fs::OpenOptionsExt},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{Arc, Barrier, atomic::{AtomicBool, Ordering}},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

struct Server {
    child: Child,
}

// Fault injection consumes the real resident response prefix then hides it from
// the shared SDK. No frame parser or substitute server is implemented here.
struct DropReply {
    pipe: Pipe,
    armed: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
}
impl Read for DropReply {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let n = self.pipe.read(bytes)?;
        if n > 0 && self.armed.swap(false, Ordering::SeqCst) {
            self.dropped.store(true, Ordering::SeqCst);
            return Err(io::Error::new(io::ErrorKind::TimedOut, "injected lost real reply prefix"));
        }
        Ok(n)
    }
}
impl Write for DropReply {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> { self.pipe.write(b) }
    fn flush(&mut self) -> io::Result<()> { self.pipe.flush() }
}
impl Transport for DropReply {
    fn deadline(&mut self, until: Instant) -> io::Result<()> { self.pipe.set_deadline(until) }
}
struct CutDocumentReply {
    inner: Resident<DropReply>, armed: Arc<AtomicBool>, cut_once: bool,
}
impl Backend for CutDocumentReply {
    fn get(&mut self, key: &str) -> Result<Option<(u64, Vec<u8>)>> { self.inner.get(key) }
    fn cas(&mut self, key: &str, expected: u64, bytes: &[u8], op: &str) -> Result<u64> {
        if key == document_key("uncertain-note")? && self.cut_once {
            self.cut_once = false; self.armed.store(true, Ordering::SeqCst);
        }
        self.inner.cas(key, expected, bytes, op)
    }
}
struct CountDocumentCas<B> { inner: B, document_cas: usize, total_cas: usize }
impl<B: Backend> Backend for CountDocumentCas<B> {
    fn get(&mut self, key: &str) -> Result<Option<(u64, Vec<u8>)>> { self.inner.get(key) }
    fn cas(&mut self, key: &str, expected: u64, bytes: &[u8], op: &str) -> Result<u64> {
        self.total_cas += 1;
        if key == document_key("uncertain-note")? { self.document_cas += 1; }
        self.inner.cas(key, expected, bytes, op)
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            self.child.kill().unwrap();
        }
        let _ = self.child.wait();
    }
}
fn server(root: &std::path::Path, pipe: &str, generation: u8) -> Server {
    let bin = std::env::var_os("SCRATCH_TEST_SERVER")
        .expect("set SCRATCH_TEST_SERVER to the frozen SDK resident executable");
    let actual_hash = digest(&fs::read(&bin).unwrap());
    assert_eq!(actual_hash, std::env::var("SCRATCH_TEST_SERVER_SHA256").expect("set the independently recorded build digest"));
    let child = Command::new(bin)
        .arg(root.join("state"))
        .args([
            "pipe",
            pipe,
            "--heartbeat-ms",
            "0",
            "--flush-ms",
            "0",
            "--idle-ms",
            "5000",
        ])
        .stdin(Stdio::null())
        .stdout(fs::File::create(root.join(format!("server-{generation}.stdout"))).unwrap())
        .stderr(fs::File::create(root.join(format!("server-{generation}.stderr"))).unwrap())
        .creation_flags(0x08000000)
        .spawn()
        .unwrap();
    Server { child }
}
fn connect(pipe: &str) -> Core<Resident<Pipe>> {
    let c = Client::connect_pipe(
        std::path::Path::new(pipe),
        Options::new("scratch-owned-receiver", 2 * 1048576),
        Instant::now() + Duration::from_secs(5),
    )
    .unwrap();
    Core::new(
        Resident::new(c, Duration::from_secs(5)),
        Capacity::owned_pilot(64 * 1048576, 64 * 1048576, 4096),
        &contract_digest(),
    )
    .unwrap()
}
fn req(id: &str, action: Action) -> Request {
    Request {
        op_id: id.into(),
        caller: "owned-receiving-scope".into(),
        action,
    }
}
fn cli(pipe: &str, root: &std::path::Path, args: &[&str], mutate: bool) -> serde_json::Value {
    let mut c = Command::new(env!("CARGO_BIN_EXE_scratch"));
    c.args(args)
        .args(["--pipe", pipe, "--contract-digest", &contract_digest()]);
    if mutate {
        c.args([
            "--caller",
            "owned-receiving-scope",
            "--growth-bytes",
            "16777216",
            "--closure-bytes",
            "16777216",
            "--new-keys",
            "32",
        ]);
    }
    let o = c
        .stdin(Stdio::null())
        .creation_flags(0x08000000)
        .output()
        .unwrap();
    fs::write(root.join(format!("cli-{}.stdout", args[0])), &o.stdout).unwrap();
    assert!(
        o.status.success(),
        "CLI {:?}: {}",
        args,
        String::from_utf8_lossy(&o.stderr)
    );
    serde_json::from_slice(&o.stdout).unwrap()
}
#[test]
fn receiving_cli_shared_sdk_concurrent_cas_explicit_closure_and_restart() {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("var")
        .join(format!("receiving-{}-{stamp}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    let pipe = format!(r"\\.\pipe\scratch-owned-{}-{stamp}", std::process::id());
    let mut s = server(&root, &pipe, 1);
    let mut c = connect(&pipe);
    let epoch = c.backend.client.negotiated().epoch;
    let a = Token::new("receiver-A", "g1");
    let b = Token::new("receiver-B", "g1");
    let av = c
        .execute(&req(
            "register-A",
            Action::HolderRegister {
                token: a.clone(),
                registration_ref: "owned registration A".into(),
            },
        ))
        .unwrap()
        .version;
    let bv = c
        .execute(&req(
            "register-B",
            Action::HolderRegister {
                token: b.clone(),
                registration_ref: "owned registration B".into(),
            },
        ))
        .unwrap()
        .version;
    // This separate process is an actual compatible consumer, not a file relocation.
    let note = root.join("source-note.txt");
    let original = b"Owned receiving note: retain while any explicit holder is open.\n";
    fs::write(&note, original).unwrap();
    let source_hash = digest(original);
    let created = cli(
        &pipe,
        &root,
        &[
            "create",
            "--id",
            "receiver-note",
            "--holder-session",
            "receiver-A",
            "g1",
            "--text-file",
            note.to_str().unwrap(),
            "--op-id",
            "receive-note",
        ],
        true,
    );
    let dv = created["version"].as_u64().unwrap();
    assert_eq!(
        c.document("receiver-note").unwrap().record.value.body_bytes,
        Some(original.to_vec())
    );
    let alias = Token::new("receiver-share", "ag1");
    let alias_v = c
        .execute(&req(
            "alias-AB",
            Action::AliasCreate {
                token: alias.clone(),
                bound_sessions: vec![a.clone(), b.clone()],
            },
        ))
        .unwrap()
        .version;
    c.execute(&req(
        "pin-alias",
        Action::Pin {
            doc_id: "receiver-note".into(),
            expected: dv,
            holder: Holder::Alias(alias.clone()),
        },
    ))
    .unwrap();
    c.execute(&req(
        "close-A",
        Action::HolderClose {
            token: a.clone(),
            expected: av,
            closure_ref: "owner retirement A".into(),
        },
    ))
    .unwrap();
    c.execute(&req(
        "alias-after-A",
        Action::AliasReconcile {
            token: alias.clone(),
            expected: alias_v,
        },
    ))
    .unwrap();
    assert!(c.alias(&alias).unwrap().record.value.closure_ref.is_none());
    let extra = Token::new("receiver-C", "g1");
    let extra_v = c.execute(&req("register-extra", Action::HolderRegister { token: extra.clone(), registration_ref: "owned extra holder".into() })).unwrap().version;
    c.execute(&req("bind-after-A-close", Action::AliasBind { token: alias.clone(), expected: alias_v, session: extra.clone() })).unwrap();
    let late = Token::new("late-bind-control", "g1");
    let late_v = c.execute(&req("late-bind-alias", Action::AliasCreate { token: late.clone(), bound_sessions: vec![extra.clone()] })).unwrap().version;
    c.execute(&req("close-extra", Action::HolderClose { token: extra, expected: extra_v, closure_ref: "owner retirement C".into() })).unwrap();
    assert_eq!(c.execute(&req("refuse-late-bind", Action::AliasBind { token: late.clone(), expected: late_v, session: b.clone() })), Err(Error::HolderClosed));
    assert_eq!(c.alias(&late).unwrap().version, late_v);
    let cur = c.document("receiver-note").unwrap().version;
    assert!(
        !c.execute(&req(
            "document-after-A",
            Action::Reconcile {
                doc_id: "receiver-note".into(),
                expected: cur
            }
        ))
        .unwrap()
        .sealed
    );
    // Independent connections race pin against body update at one expected revision.
    let next = c.document("receiver-note").unwrap().version;
    let barrier = Arc::new(Barrier::new(3));
    let mut joins = Vec::new();
    for i in 0..2 {
        let p = pipe.clone();
        let bar = barrier.clone();
        let b = b.clone();
        joins.push(std::thread::spawn(move || {
            let mut c = connect(&p);
            bar.wait();
            let action = if i == 0 {
                Action::Pin {
                    doc_id: "receiver-note".into(),
                    expected: next,
                    holder: Holder::Session(b),
                }
            } else {
                Action::Update {
                    doc_id: "receiver-note".into(),
                    expected: next,
                    body_bytes: b"concurrent update".to_vec(),
                }
            };
            c.execute(&req(&format!("actual-race-{i}"), action))
        }));
    }
    barrier.wait();
    let outcomes: Vec<_> = joins.into_iter().map(|j| j.join().unwrap()).collect();
    assert_eq!(outcomes.iter().filter(|o| o.is_ok()).count(), 1);
    assert!(outcomes
        .iter()
        .any(|o| matches!(o, Err(Error::Conflict | Error::PendingConflict))));
    let raced = c.document("receiver-note").unwrap();
    if outcomes[1].is_ok() {
        assert_eq!(raced.record.value.body_bytes, Some(b"concurrent update".to_vec()));
        assert_eq!(raced.record.value.body_revision, 2);
    }
    // Exercise and discriminate successful replacement even when the pin wins the race.
    let replacement = b"independent exact replacement before restart".to_vec();
    c.execute(&req("guaranteed-update", Action::Update { doc_id: "receiver-note".into(), expected: raced.version, body_bytes: replacement.clone() })).unwrap();
    let before_restart = c.document("receiver-note").unwrap();
    assert_eq!(before_restart.record.value.body_bytes, Some(replacement));
    assert_eq!(before_restart.record.value.body_revision, raced.record.value.body_revision + 1);
    drop(c);
    s.child.kill().unwrap();
    s.child.wait().unwrap();
    drop(s);
    let _s2 = server(&root, &pipe, 2);
    let mut c = connect(&pipe);
    let new_epoch = c.backend.client.negotiated().epoch;
    assert_ne!(epoch, new_epoch);
    assert_eq!(c.document("receiver-note").unwrap(), before_restart);
    assert!(c.intent("receive-note").unwrap().record.value.completed);
    c.execute(&req(
        "close-B",
        Action::HolderClose {
            token: b.clone(),
            expected: bv,
            closure_ref: "owner retirement B".into(),
        },
    ))
    .unwrap();
    let expected = c.alias(&alias).unwrap().version;
    c.execute(&req(
        "alias-after-B",
        Action::AliasReconcile {
            token: alias,
            expected,
        },
    ))
    .unwrap();
    let expected = c.document("receiver-note").unwrap().version;
    assert!(
        c.execute(&req(
            "final-explicit-reconcile",
            Action::Reconcile {
                doc_id: "receiver-note".into(),
                expected
            }
        ))
        .unwrap()
        .sealed
    );
    let final_read = cli(&pipe, &root, &["status", "receiver-note"], false);
    assert_eq!(final_read["record"]["value"]["sealed"], true);
    assert!(final_read["record"]["value"]["body_bytes"].is_null());
    let retained = c.intent("receive-note").unwrap();
    let Action::Create { body_bytes: retained_body, .. } = retained.record.value.request.action else { panic!("wrong create intent") };
    assert_eq!(retained_body, original);
    assert_eq!(fs::read(&note).unwrap(), original); // No automatic source-file retirement.
                                                    // A real final-holder seal races a new pin on independent resident connections.
    let ctoken = Token::new("race-C", "g1");
    let dtoken = Token::new("race-D", "g1");
    let cv = c
        .execute(&req(
            "register-C",
            Action::HolderRegister {
                token: ctoken.clone(),
                registration_ref: "owned C".into(),
            },
        ))
        .unwrap()
        .version;
    c.execute(&req(
        "register-D",
        Action::HolderRegister {
            token: dtoken.clone(),
            registration_ref: "owned D".into(),
        },
    ))
    .unwrap();
    let race_v = c
        .execute(&req(
            "create-seal-race",
            Action::Create {
                doc_id: "seal-race".into(),
                holder: Holder::Session(ctoken.clone()),
                body_bytes: b"held during race".to_vec(),
            },
        ))
        .unwrap()
        .version;
    c.execute(&req(
        "close-C",
        Action::HolderClose {
            token: ctoken,
            expected: cv,
            closure_ref: "owner retirement C".into(),
        },
    ))
    .unwrap();
    let barrier = Arc::new(Barrier::new(3));
    let mut joins = Vec::new();
    for i in 0..2 {
        let p = pipe.clone();
        let bar = barrier.clone();
        let t = dtoken.clone();
        joins.push(std::thread::spawn(move || {
            let mut core = connect(&p);
            bar.wait();
            let action = if i == 0 {
                Action::Pin {
                    doc_id: "seal-race".into(),
                    expected: race_v,
                    holder: Holder::Session(t),
                }
            } else {
                Action::Reconcile {
                    doc_id: "seal-race".into(),
                    expected: race_v,
                }
            };
            core.execute(&req(&format!("seal-race-{i}"), action))
        }));
    }
    barrier.wait();
    let seal_outcomes: Vec<_> = joins.into_iter().map(|j| j.join().unwrap()).collect();
    assert_eq!(seal_outcomes.iter().filter(|r| r.is_ok()).count(), 1);
    let race_doc = c.document("seal-race").unwrap().record.value;
    if seal_outcomes[0].is_ok() {
        assert!(!race_doc.sealed);
        assert!(race_doc.body_bytes.is_some());
    } else {
        assert!(race_doc.sealed);
        assert!(race_doc.body_bytes.is_none());
    }
    // A separate owned native scratch fixture remains byte-identical after all holder closure.
    // The core/CLI cannot name or traverse a scratchpad root; the only file read was note above.
    let report = serde_json::json!({"server_source":"767e078aebf2f584e464c6e87bf296267125e3cc",
        "contract_sha256":contract_digest(),"epoch_before":epoch,"epoch_after":new_epoch,
        "receiver":"scratch CLI process and independently connected Rust API",
        "source_note_sha256":source_hash,"source_note_unchanged":true,
        "server_binary_sha256":std::env::var("SCRATCH_TEST_SERVER_SHA256").unwrap(),
        "post_seal_original_body_retained_in_completed_intent":true,
        "successful_update_exact_bytes_and_revision_checked":true,
        "alias_bind_after_A_closed_B_open_succeeded":true,
        "alias_late_bind_after_all_previous_closed_refused_without_alias_change":true,
        "created_version":dv,"pre_restart_version":before_restart.version,
        "sealed_version":final_read["version"],"actual_race":format!("{outcomes:?}"),
        "actual_final_holder_pin_seal_race":format!("{seal_outcomes:?}"),
        "reaper_coverage":"absent; exact-ID explicit operations only","installed_acceptance":false});
    fs::write(
        root.join("receiving.json"),
        serde_json::to_vec_pretty(&report).unwrap(),
    )
    .unwrap();
    println!("{}", serde_json::to_string(&report).unwrap());
    println!("receiving evidence: {}", root.display());
}

#[test]
fn physical_sdk_lost_reply_incomplete_intent_recovers_across_resident_epoch_without_document_resend() {
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("var").join(format!("uncertain-{}-{stamp}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    let pipe = format!(r"\\.\pipe\scratch-uncertain-{}-{stamp}", std::process::id());
    let mut s = server(&root, &pipe, 1);
    let armed = Arc::new(AtomicBool::new(false)); let dropped = Arc::new(AtomicBool::new(false));
    let until = Instant::now() + Duration::from_secs(5);
    let file = loop {
        match fs::OpenOptions::new().read(true).write(true).share_mode(0).custom_flags(0x40000000).open(&pipe) {
            Ok(file) => break file,
            Err(e) if matches!(e.raw_os_error(), Some(2 | 231)) && Instant::now() < until => std::thread::sleep(Duration::from_millis(2)),
            Err(e) => panic!("owned fixture pipe open: {e}"),
        }
    };
    let transport = DropReply { pipe: Pipe::new(file, 5000), armed: armed.clone(), dropped: dropped.clone() };
    let client = Client::handshake(transport, Options::new("uncertain-receiver", 2*1048576), Instant::now() + Duration::from_secs(5)).unwrap();
    let old_epoch = client.negotiated().epoch;
    let mut c = Core::new(CutDocumentReply { inner: Resident::new(client, Duration::from_secs(5)), armed, cut_once: true }, Capacity::owned_pilot(8*1048576,8*1048576,64), &contract_digest()).unwrap();
    let token = Token::new("uncertain-holder", "g1");
    c.execute(&req("uncertain-register", Action::HolderRegister { token: token.clone(), registration_ref: "owned explicit holder".into() })).unwrap();
    let request = req("uncertain-create", Action::Create { doc_id: "uncertain-note".into(), holder: Holder::Session(token), body_bytes: vec![0,1,128,255] });
    assert!(matches!(c.execute(&request), Err(Error::Uncertain(_))));
    assert!(dropped.load(Ordering::SeqCst));
    assert!(!c.backend.inner.client.is_usable());
    drop(c);
    let mut check = connect(&pipe);
    let applied = check.document("uncertain-note").unwrap();
    assert_eq!(applied.record.value.body_bytes, Some(vec![0,1,128,255]));
    assert!(!check.intent("uncertain-create").unwrap().record.value.completed);
    drop(check);
    s.child.kill().unwrap(); s.child.wait().unwrap(); drop(s);
    let _s2 = server(&root, &pipe, 2);
    let c = connect(&pipe); let new_epoch = c.backend.client.negotiated().epoch;
    assert_ne!(old_epoch, new_epoch);
    let mut recovered = Core::new(CountDocumentCas { inner: c.backend, document_cas: 0, total_cas: 0 }, c.capacity, &contract_digest()).unwrap();
    assert_eq!(recovered.execute(&request).unwrap().version, applied.version);
    assert_eq!(recovered.document("uncertain-note").unwrap(), applied);
    assert!(recovered.intent("uncertain-create").unwrap().record.value.completed);
    assert_eq!(recovered.backend.document_cas, 0);
    assert_eq!(recovered.execute(&request).unwrap().version, applied.version);
    assert_eq!(recovered.backend.document_cas, 0);
    let report = serde_json::json!({"injection":"consumed real reply prefix then returned timeout to shared SDK", "old_connection_unusable":true,
        "old_epoch":old_epoch,"new_epoch":new_epoch,"document_version":applied.version,"body_revision":applied.record.value.body_revision,
        "incomplete_intent_before_restart":true,"completed_after_recovery":true,"recovery_document_cas_calls":recovered.backend.document_cas,
        "server_binary_sha256":std::env::var("SCRATCH_TEST_SERVER_SHA256").unwrap(),"contract_sha256":contract_digest(),"elapsed_dedup_expiry_test":false});
    fs::write(root.join("receiving.json"),serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    println!("{}",serde_json::to_string(&report).unwrap()); println!("uncertain receiving evidence: {}",root.display());
}

#[test]
fn near_limit_escaped_holds_close_with_exact_evidence_and_restart_readback() {
    let mut expected_pins = Vec::new();
    let stamp=SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let root=PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("var").join(format!("dense-{}-{stamp}",std::process::id()));
    fs::create_dir_all(&root).unwrap(); let pipe=format!(r"\\.\pipe\scratch-dense-{}-{stamp}",std::process::id());
    let mut server1=server(&root,&pipe,1); let initial=connect(&pipe);let epoch1=initial.backend.client.negotiated().epoch;
    let mut c=Core::new(CountDocumentCas{inner:initial.backend,document_cas:0,total_cas:0},initial.capacity,&contract_digest()).unwrap();
    let mut admitted=Vec::new();let mut refused=false;
    for i in 0..90 {
        let t=Token::new(&format!("{i:03}{}","\0".repeat(197)),&"\0".repeat(200));
        c.execute(&req(&format!("dense-holder-{i}"),Action::HolderRegister{token:t.clone(),registration_ref:"owned dense registration".into()})).unwrap();
        let action=if i==0 {Action::Create{doc_id:"dense-note".into(),holder:Holder::Session(t.clone()),body_bytes:vec![255;MAX_BODY]}}
            else {Action::Pin{doc_id:"dense-note".into(),expected:c.document("dense-note").unwrap().version,holder:Holder::Session(t.clone())}};
        let op=format!("dense-pin-{i}");let before=c.document("dense-note").ok();let count=c.backend.total_cas;let allowance=c.capacity.remaining().unwrap();
        let request = req(&op, action);
        let pin = expected_pin(&request);
        match c.execute(&request) {
            Ok(_) => { admitted.push(t); expected_pins.push(pin); },
            Err(Error::Capacity) => {
                assert!(i>0);assert_eq!(c.document("dense-note").ok(),before);assert_eq!(c.intent(&op),Err(Error::NotFound));
                assert_eq!(count,c.backend.total_cas);assert_eq!(allowance,c.capacity.remaining().unwrap());refused=true;break;
            }
            Err(e) => panic!("dense native admission: {e:?}"),
        }
    }
    assert!(refused && admitted.len()>1);
    assert!(associations_match(&c.document("dense-note").unwrap().record.value.pins, &expected_pins));
    let witness="\0".repeat(200);
    for (i,t) in admitted.iter().enumerate().take(admitted.len()-1) {
        let expected=c.holder(t).unwrap().version;
        c.execute(&req(&format!("dense-close-{i}"),Action::HolderClose{token:t.clone(),expected,closure_ref:witness.clone()})).unwrap();
        expected_pins[i].closure_ref = Some(witness.clone());
    }
    let expected=c.document("dense-note").unwrap().version;
    assert!(!c.execute(&req("dense-partial",Action::Reconcile{doc_id:"dense-note".into(),expected})).unwrap().sealed);
    let partial=c.document("dense-note").unwrap();assert_eq!(partial.record.value.body_bytes,Some(vec![255;MAX_BODY]));
    assert!(associations_match(&partial.record.value.pins, &expected_pins));
    assert_eq!(expected_pins.last().unwrap().closure_ref, None);
    let partial_bytes=serde_json::to_vec(&partial.record).unwrap().len();assert!(partial_bytes<=MAX_RECORD);
    let mut metadata=partial.record.clone();metadata.value.body_bytes=None;
    let metadata_bytes=serde_json::to_vec(&metadata).unwrap().len();assert!(metadata_bytes<=MAX_METADATA);
    let allowance=c.capacity.clone();drop(c);server1.child.kill().unwrap();server1.child.wait().unwrap();drop(server1);
    let mut server2=server(&root,&pipe,2);let next=connect(&pipe);let epoch2=next.backend.client.negotiated().epoch;assert_ne!(epoch1,epoch2);
    let mut c=Core::new(next.backend,allowance,&contract_digest()).unwrap();assert_eq!(c.document("dense-note").unwrap(),partial);
    assert!(associations_match(&c.document("dense-note").unwrap().record.value.pins, &expected_pins));
    let last=admitted.last().unwrap();let expected=c.holder(last).unwrap().version;
    c.execute(&req("dense-final-holder-close",Action::HolderClose{token:last.clone(),expected,closure_ref:witness.clone()})).unwrap();
    expected_pins.last_mut().unwrap().closure_ref = Some(witness.clone());
    let expected=c.document("dense-note").unwrap().version;
    assert!(c.execute(&req(&"\0".repeat(200),Action::Reconcile{doc_id:"dense-note".into(),expected})).unwrap().sealed);
    let sealed=c.document("dense-note").unwrap();assert!(sealed.record.value.body_bytes.is_none());
    assert!(associations_match(&sealed.record.value.pins, &expected_pins));
    // Synthetic oracle control: a collapsed-token copy must fail independently.
    let mut collapsed = sealed.record.value.pins.clone();
    collapsed[1].holder = collapsed[0].holder.clone();
    assert!(!associations_match(&collapsed, &expected_pins));
    let sealed_bytes=serde_json::to_vec(&sealed.record).unwrap().len();assert!(sealed_bytes<=MAX_METADATA);
    drop(c);server2.child.kill().unwrap();server2.child.wait().unwrap();drop(server2);
    let _server3=server(&root,&pipe,3);let mut final_reader=connect(&pipe);let epoch3=final_reader.backend.client.negotiated().epoch;assert_ne!(epoch2,epoch3);
    assert_eq!(final_reader.document("dense-note").unwrap(),sealed);
    assert!(associations_match(&final_reader.document("dense-note").unwrap().record.value.pins, &expected_pins));
    let report=serde_json::json!({"admitted_pins":admitted.len(),"unsafe_growth_refused_without_document_intent_cas_or_allowance_change":true,
        "partial_record_bytes":partial_bytes,"partial_metadata_bytes":metadata_bytes,"sealed_record_bytes":sealed_bytes,
        "partial_body_retained":true,"exact_200_nul_closure_references_retained":true,"maximal_200_byte_operation_id":true,
        "partial_restart_readback":true,"seal_restart_readback":true,"epochs":[epoch1,epoch2,epoch3],
        "independent_issued_request_associations_at_open_partial_seal_and_restarts":true,
        "synthetic_collapsed_token_oracle_control_rejected":true,
        "server_binary_sha256":std::env::var("SCRATCH_TEST_SERVER_SHA256").unwrap(),"contract_sha256":contract_digest(),"installed_acceptance":false});
    fs::write(root.join("receiving.json"),serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    println!("{}",serde_json::to_string(&report).unwrap());println!("dense receiving evidence: {}",root.display());
}
