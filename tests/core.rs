use membus_scratchpads::*;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct State {
    next: u64,
    map: BTreeMap<String, (u64, Vec<u8>)>,
    writes: usize,
}
#[derive(Clone, Default)]
struct Memory {
    state: Arc<Mutex<State>>,
    fail_after_doc: bool,
    fail_postcheck: bool,
    close_after_doc: Option<Token>,
}
impl Backend for Memory {
    fn get(&mut self, k: &str) -> Result<Option<(u64, Vec<u8>)>> {
        if self.fail_postcheck
            && k.starts_with("holder/")
            && self
                .state
                .lock()
                .unwrap()
                .map
                .keys()
                .any(|k| k.starts_with("doc/"))
        {
            self.fail_postcheck = false;
            return Err(Error::Unavailable("injected postcheck outage".into()));
        }
        Ok(self.state.lock().unwrap().map.get(k).cloned())
    }
    fn cas(&mut self, k: &str, expected: u64, bytes: &[u8], _op: &str) -> Result<u64> {
        let mut s = self.state.lock().unwrap();
        if s.map.get(k).map_or(0, |v| v.0) != expected {
            return Err(Error::Conflict);
        }
        s.next += 1;
        let n = s.next;
        s.writes += 1;
        s.map.insert(k.into(), (n, bytes.to_vec()));
        if k.starts_with("doc/") {
            if let Some(t) = self.close_after_doc.take() {
                let hk = s
                    .map
                    .keys()
                    .find(|k| {
                        k.starts_with("holder/")
                            && k.ends_with(&format!(
                                "{}-{}",
                                t.generation.len(),
                                t.generation
                                    .as_bytes()
                                    .iter()
                                    .map(|b| format!("{b:02x}"))
                                    .collect::<String>()
                            ))
                    })
                    .unwrap()
                    .clone();
                let mut r: Record<SessionHolder> = serde_json::from_slice(&s.map[&hk].1).unwrap();
                assert_eq!(r.value.token, t);
                r.value.closure_ref = Some("located-owner-retirement".into());
                r.revision += 1;
                s.next += 1;
                let hn = s.next;
                s.map.insert(hk, (hn, serde_json::to_vec(&r).unwrap()));
            }
            if self.fail_after_doc {
                self.fail_after_doc = false;
                return Err(Error::Uncertain("committed reply lost".into()));
            }
        }
        Ok(n)
    }
}
fn budget() -> Capacity {
    Capacity::owned_pilot(64 * 1048576, 64 * 1048576, 4096)
}
fn core(m: Memory) -> Core<Memory> {
    Core::new(m, budget(), &contract_digest()).unwrap()
}
fn req(id: &str, caller: &str, action: Action) -> Request {
    Request {
        op_id: id.into(),
        caller: caller.into(),
        action,
    }
}
fn register(c: &mut Core<Memory>, t: &Token, who: &str) -> u64 {
    c.execute(&req(
        &format!("register-{}-{}", t.id, t.generation),
        who,
        Action::HolderRegister {
            token: t.clone(),
            registration_ref: "explicit-registration".into(),
        },
    ))
    .unwrap()
    .version
}
fn close(c: &mut Core<Memory>, t: &Token, who: &str) {
    let expected = c.holder(t).unwrap().version;
    c.execute(&req(
        &format!("close-{}-{}", t.id, t.generation),
        who,
        Action::HolderClose {
            token: t.clone(),
            expected,
            closure_ref: "owner:finished-act".into(),
        },
    ))
    .unwrap();
}
fn create(c: &mut Core<Memory>, id: &str, h: Holder) -> u64 {
    c.execute(&req(
        &format!("create-{id}"),
        "owner",
        Action::Create {
            doc_id: id.into(),
            holder: h,
            body_bytes: b"held note".to_vec(),
        },
    ))
    .unwrap()
    .version
}
fn reconcile(c: &mut Core<Memory>, id: &str, op: &str) -> Outcome {
    let expected = c.document(id).unwrap().version;
    c.execute(&req(
        op,
        "reconciler",
        Action::Reconcile {
            doc_id: id.into(),
            expected,
        },
    ))
    .unwrap()
}
#[test]
fn exact_closure_seals_without_reuse_and_get_never_writes() {
    let mut c = core(Memory::default());
    let t = Token::new("session/utf8-é", "generation-a");
    register(&mut c, &t, "owner");
    create(&mut c, "D", Holder::Session(t.clone()));
    let before = c.backend.state.lock().unwrap().writes;
    for _ in 0..8 {
        assert_eq!(
            c.document("D").unwrap().record.value.body_bytes,
            Some(b"held note".to_vec())
        );
    }
    assert_eq!(before, c.backend.state.lock().unwrap().writes);
    // Neither wall-clock age nor process membership is an input to any core operation.
    assert!(!reconcile(&mut c, "D", "unknown-liveness-is-not-close").sealed);
    close(&mut c, &t, "owner");
    assert!(reconcile(&mut c, "D", "capture-close").sealed);
    let sealed = c.document("D").unwrap();
    assert!(sealed.record.value.body_bytes.is_none());
    assert!(reconcile(&mut c, "D", "duplicate-event").sealed);
    assert_eq!(
        c.execute(&req(
            "recreate",
            "owner",
            Action::Create {
                doc_id: "D".into(),
                holder: Holder::Session(t),
                body_bytes: vec![]
            }
        )),
        Err(Error::DocumentGone)
    );
}
#[test]
fn alias_a_b_lifetime_new_generation_and_independent_pin() {
    let mut c = core(Memory::default());
    let a = Token::new("A", "1");
    let b = Token::new("B", "1");
    register(&mut c, &a, "owner");
    register(&mut c, &b, "other");
    let alias = Token::new("display-label", "old");
    c.execute(&req(
        "alias-create",
        "scope",
        Action::AliasCreate {
            token: alias.clone(),
            bound_sessions: vec![a.clone(), b.clone()],
        },
    ))
    .unwrap();
    create(&mut c, "D", Holder::Alias(alias.clone()));
    close(&mut c, &a, "owner");
    let av = c.alias(&alias).unwrap().version;
    c.execute(&req(
        "reconcile-alias-a",
        "reconciler",
        Action::AliasReconcile {
            token: alias.clone(),
            expected: av,
        },
    ))
    .unwrap();
    assert!(c.alias(&alias).unwrap().record.value.closure_ref.is_none());
    assert!(!reconcile(&mut c, "D", "after-a").sealed);
    close(&mut c, &b, "other");
    let av = c.alias(&alias).unwrap().version;
    c.execute(&req(
        "reconcile-alias-b",
        "reconciler",
        Action::AliasReconcile {
            token: alias.clone(),
            expected: av,
        },
    ))
    .unwrap();
    assert!(reconcile(&mut c, "D", "after-b").sealed);
    // Reusing a presentation ID with another generation cannot reuse the old holder lifetime.
    let fresh = Token::new("A", "2");
    register(&mut c, &fresh, "owner");
    let newalias = Token::new("display-label", "new");
    c.execute(&req(
        "new-alias",
        "scope",
        Action::AliasCreate {
            token: newalias.clone(),
            bound_sessions: vec![fresh.clone()],
        },
    ))
    .unwrap();
    let v = create(&mut c, "new-D", Holder::Alias(newalias.clone()));
    c.execute(&req(
        "independent",
        "owner",
        Action::Pin {
            doc_id: "new-D".into(),
            expected: v,
            holder: Holder::Session(fresh.clone()),
        },
    ))
    .unwrap();
    let av = c.alias(&newalias).unwrap().version;
    c.execute(&req(
        "final-unbind",
        "scope",
        Action::AliasUnbind {
            token: newalias,
            expected: av,
            session: fresh,
            closure_ref: "explicit-unbind".into(),
        },
    ))
    .unwrap();
    assert!(!reconcile(&mut c, "new-D", "old-event-and-new-alias-close").sealed);
}
#[test]
fn unknown_exact_token_retains_existing_data_and_refuses_new_pin() {
    let mut c = core(Memory::default());
    let a = Token::new("A", "1");
    register(&mut c, &a, "owner");
    create(&mut c, "D", Holder::Session(a.clone()));
    let hk = c
        .backend
        .state
        .lock()
        .unwrap()
        .map
        .keys()
        .find(|k| k.starts_with("holder/"))
        .unwrap()
        .clone();
    c.backend.state.lock().unwrap().map.remove(&hk);
    assert!(!reconcile(&mut c, "D", "missing-membership").sealed);
    assert!(c.document("D").unwrap().record.value.body_bytes.is_some());
    let expected = c.document("D").unwrap().version;
    assert_eq!(
        c.execute(&req(
            "missing-pin",
            "owner",
            Action::Pin {
                doc_id: "D".into(),
                expected,
                holder: Holder::Session(Token::new("A", "old"))
            }
        )),
        Err(Error::UnknownHolder)
    );
}
#[test]
fn unrelated_caller_cannot_unpin_or_close_another_owners_holder_or_alias() {
    let mut c = core(Memory::default());
    let a = Token::new("A", "1");
    let hv = register(&mut c, &a, "other");
    let dv = create(&mut c, "D", Holder::Session(a.clone()));
    assert_eq!(
        c.execute(&req(
            "bad-unpin",
            "owner",
            Action::Unpin {
                doc_id: "D".into(),
                expected: dv,
                holder: Holder::Session(a.clone()),
                closure_ref: "fake".into()
            }
        )),
        Err(Error::Unauthorized)
    );
    assert_eq!(
        c.execute(&req(
            "bad-close",
            "owner",
            Action::HolderClose {
                token: a.clone(),
                expected: hv,
                closure_ref: "fake".into()
            }
        )),
        Err(Error::Unauthorized)
    );
    let alias = Token::new("share", "1");
    let av = c
        .execute(&req(
            "alias",
            "scope",
            Action::AliasCreate {
                token: alias.clone(),
                bound_sessions: vec![a],
            },
        ))
        .unwrap()
        .version;
    assert_eq!(
        c.execute(&req(
            "bad-alias-close",
            "owner",
            Action::AliasClose {
                token: alias,
                expected: av,
                closure_ref: "fake".into()
            }
        )),
        Err(Error::Unauthorized)
    );
}
#[test]
fn postcheck_closes_racing_pin_before_reporting_holder_closed_and_retains_body() {
    let mut c = core(Memory::default());
    let a = Token::new("A", "1");
    register(&mut c, &a, "owner");
    c.backend.close_after_doc = Some(a.clone());
    let r = req(
        "create-race",
        "owner",
        Action::Create {
            doc_id: "D".into(),
            holder: Holder::Session(a),
            body_bytes: b"retain".to_vec(),
        },
    );
    assert_eq!(c.execute(&r), Err(Error::CreationUncertainClosed));
    let d = c.document("D").unwrap().record.value;
    assert!(d.body_bytes.is_some());
    assert!(d.pins[0].closure_ref.is_some());
    assert!(reconcile(&mut c, "D", "later-explicit-reconcile").sealed);
}
#[test]
fn lost_reply_and_postcheck_interruption_resume_from_fixed_intent_without_reapplying() {
    for fail_after in [true, false] {
        let mut c = core(Memory::default());
        let a = Token::new("A", "1");
        register(&mut c, &a, "owner");
        c.backend.fail_after_doc = fail_after;
        c.backend.fail_postcheck = !fail_after;
        let r = req(
            "same-op",
            "owner",
            Action::Create {
                doc_id: "D".into(),
                holder: Holder::Session(a.clone()),
                body_bytes: b"opaque".to_vec(),
            },
        );
        assert!(matches!(c.execute(&r), Err(Error::Uncertain(_))));
        let dv = c.document("D").unwrap().version;
        assert!(!c.intent("same-op").unwrap().record.value.completed);
        let m = c.backend.clone();
        let mut restarted = core(m);
        assert_eq!(restarted.execute(&r).unwrap().version, dv);
        assert!(restarted.intent("same-op").unwrap().record.value.completed);
        assert_eq!(
            restarted.document("D").unwrap().record.value.body_revision,
            1
        );
        let mut different = r.clone();
        different.caller = "impostor".into();
        assert_eq!(restarted.execute(&different), Err(Error::OperationMismatch));
    }
}
#[test]
fn closure_during_interrupted_pin_is_repaired_from_exact_known_intent() {
    let mut c = core(Memory::default());
    let a = Token::new("A", "1");
    register(&mut c, &a, "owner");
    c.backend.fail_after_doc = true;
    let r = req(
        "interrupted",
        "owner",
        Action::Create {
            doc_id: "D".into(),
            holder: Holder::Session(a.clone()),
            body_bytes: b"retain".to_vec(),
        },
    );
    assert!(matches!(c.execute(&r), Err(Error::Uncertain(_))));
    close(&mut c, &a, "owner");
    let pending = c.intent("interrupted").unwrap().record.value.request;
    assert_eq!(c.execute(&pending), Err(Error::CreationUncertainClosed));
    assert!(c.document("D").unwrap().record.value.body_bytes.is_some());
    assert!(reconcile(&mut c, "D", "finish").sealed);
}
#[test]
fn seal_races_pin_or_update_through_expected_revision() {
    let mut c = core(Memory::default());
    let a = Token::new("A", "1");
    let b = Token::new("B", "1");
    register(&mut c, &a, "owner");
    register(&mut c, &b, "owner");
    let old = create(&mut c, "D", Holder::Session(a.clone()));
    close(&mut c, &a, "owner");
    c.execute(&req(
        "pin-wins",
        "owner",
        Action::Pin {
            doc_id: "D".into(),
            expected: old,
            holder: Holder::Session(b.clone()),
        },
    ))
    .unwrap();
    assert_eq!(
        c.execute(&req(
            "stale-seal",
            "reconciler",
            Action::Reconcile {
                doc_id: "D".into(),
                expected: old
            }
        )),
        Err(Error::Conflict)
    );
    assert!(!reconcile(&mut c, "D", "fresh-reconcile").sealed);
    close(&mut c, &b, "owner");
    let before = c.document("D").unwrap().version;
    assert!(reconcile(&mut c, "D", "seal-wins").sealed);
    assert!(matches!(
        c.execute(&req(
            "late-update",
            "owner",
            Action::Update {
                doc_id: "D".into(),
                expected: before,
                body_bytes: b"new".to_vec()
            }
        )),
        Err(Error::Conflict | Error::DocumentGone)
    ));
    assert_eq!(
        c.execute(&req(
            "late-pin",
            "owner",
            Action::Pin {
                doc_id: "D".into(),
                expected: before,
                holder: Holder::Session(Token::new("fresh", "1"))
            }
        )),
        Err(Error::DocumentGone)
    );
}
#[test]
fn growth_pressure_preserves_body_and_dedicated_close_allowance_remains_usable() {
    let mut c = core(Memory::default());
    let a = Token::new("A", "1");
    register(&mut c, &a, "owner");
    let r = req(
        "large-body",
        "owner",
        Action::Create {
            doc_id: "D".into(),
            holder: Holder::Session(a.clone()),
            body_bytes: vec![255; MAX_BODY],
        },
    );
    c.execute(&r).unwrap();
    c.capacity = Capacity::owned_pilot(0, 2 * 1048576, 0);
    let before = c.document("D").unwrap();
    assert_eq!(
        c.execute(&req(
            "growth-refusal",
            "owner",
            Action::Update {
                doc_id: "D".into(),
                expected: before.version,
                body_bytes: vec![1; MAX_BODY]
            }
        )),
        Err(Error::Capacity)
    );
    assert_eq!(before, c.document("D").unwrap());
    close(&mut c, &a, "owner");
    c.capacity = Capacity::default();
    assert_eq!(
        c.execute(&req(
            "no-close-reserve",
            "reconciler",
            Action::Reconcile {
                doc_id: "D".into(),
                expected: before.version
            }
        )),
        Err(Error::Capacity)
    );
    assert_eq!(before, c.document("D").unwrap());
    c.capacity = Capacity::owned_pilot(0, 2 * 1048576, 0);
    assert!(reconcile(&mut c, "D", "qualified-close-allowance").sealed);
}
#[test]
fn malformed_boundaries_and_contract_mismatch_refuse_before_write() {
    assert_eq!(contract_digest(), CONTRACT_SHA256);
    assert!(matches!(
        Core::new(Memory::default(), budget(), "not-the-frozen-digest"),
        Err(Error::Incompatible)
    ));
    let mut c = core(Memory::default());
    let writes = c.backend.state.lock().unwrap().writes;
    assert!(matches!(
        c.execute(&req(
            "",
            "owner",
            Action::HolderRegister {
                token: Token::new("S", "1"),
                registration_ref: "ref".into()
            }
        )),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        document_key(&"a".repeat(201)),
        Err(Error::Invalid(_))
    ));
    assert!(serde_json::from_str::<Request>(
        r#"{"op_id":"x","caller":"owner","action":{"operation":"process_death","id":"S"}}"#
    )
    .is_err());
    assert_eq!(writes, c.backend.state.lock().unwrap().writes);
}
