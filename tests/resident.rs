//! Physical receiving controls. Only unique fixture pipe/state and explicitly named files.
#![cfg(windows)]
use membus::{
    client::{Client, Options},
    pipe_io::Pipe,
};
use membus_scratchpads::{resident::Resident, *};
use std::{
    fs,
    os::windows::process::CommandExt,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{Arc, Barrier},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

struct Server {
    child: Child,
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
    // A second actual connection pins an open holder while closure reconciliation races it.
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
    let before_restart = c.document("receiver-note").unwrap();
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
    let report = serde_json::json!({"server_source":"6ddda67ad9558282b2c76a14181acf24ed42fdee",
        "contract_sha256":contract_digest(),"epoch_before":epoch,"epoch_after":new_epoch,
        "receiver":"scratch CLI process and independently connected Rust API",
        "source_note_sha256":source_hash,"source_note_unchanged":true,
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
