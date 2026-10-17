//! Local CLI. Reads only explicitly named input files and an explicit resident pipe.
use membus_scratchpads::{resident::Resident, *};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

fn flag<'a>(
    m: &'a BTreeMap<String, Vec<String>>,
    name: &str,
) -> std::result::Result<&'a str, String> {
    let v = m.get(name).ok_or_else(|| format!("missing --{name}"))?;
    if v.len() != 1 {
        return Err(format!("--{name} expects one value"));
    }
    Ok(&v[0])
}
fn number(m: &BTreeMap<String, Vec<String>>, name: &str) -> std::result::Result<u64, String> {
    flag(m, name)?
        .parse()
        .map_err(|_| format!("--{name} must be an integer"))
}
fn values<'a>(
    m: &'a BTreeMap<String, Vec<String>>,
    name: &str,
) -> std::result::Result<&'a [String], String> {
    m.get(name)
        .map(Vec::as_slice)
        .ok_or_else(|| format!("missing --{name}"))
}
fn token(v: &[String]) -> std::result::Result<Token, String> {
    if v.len() != 2 {
        return Err("exact token requires ID GENERATION".into());
    }
    Ok(Token::new(&v[0], &v[1]))
}
fn holder(m: &BTreeMap<String, Vec<String>>) -> std::result::Result<Holder, String> {
    let session = m.get("holder-session").or_else(|| m.get("session"));
    let alias = m.get("holder-alias").or_else(|| m.get("alias"));
    match (session, alias) {
        (Some(v), None) => Ok(Holder::Session(token(v)?)),
        (None, Some(v)) => Ok(Holder::Alias(token(v)?)),
        _ => Err(
            "select one exact --holder-session ID GENERATION or --holder-alias ID GENERATION"
                .into(),
        ),
    }
}
fn body(m: &BTreeMap<String, Vec<String>>) -> std::result::Result<Vec<u8>, String> {
    use std::io::Read;
    let f = std::fs::File::open(flag(m, "text-file")?).map_err(|e| e.to_string())?;
    let mut b = Vec::new();
    f.take((MAX_BODY + 1) as u64)
        .read_to_end(&mut b)
        .map_err(|e| e.to_string())?;
    if b.len() > MAX_BODY {
        return Err("body exceeds 64KiB".into());
    }
    Ok(b)
}
fn run() -> std::result::Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.as_slice() == ["contract"] {
        println!("{} {}", PROTOCOL, contract_digest());
        return Ok(());
    }
    if args.is_empty() || args[0] == "--help" {
        println!("scratch contract\nscratch get|status DOC --pipe PIPE --contract-digest SHA256\nscratch create --id DOC --holder-session ID GENERATION --text-file FILE [common flags]\nscratch update|pin|unpin|reconcile DOC --expected KVREV [common flags]\nscratch holder register|close ID GENERATION [common flags]\nscratch alias create|bind|unbind|close|reconcile ID GENERATION [common flags]\nscratch intent OP_ID --pipe PIPE --contract-digest SHA256\nMutations require --caller CLAIM --op-id ID, expected revisions for existing records, and explicit --growth-bytes N --closure-bytes N --new-keys N for an owned isolated pilot.\nClose/unpin/unbind require --closure-ref REF. Holder register requires --registration-ref REF.\nAlias create requires --bound-session ID GENERATION; bind/unbind require --session ID GENERATION.\nNo list/event-reaper/daemon/native-file effects are available.");
        return Ok(());
    }
    let mut positional = Vec::new();
    let mut options: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut current: Option<String> = None;
    for a in args {
        if let Some(k) = a.strip_prefix("--") {
            if options.contains_key(k) {
                return Err(format!("duplicate option --{k}"));
            }
            current = Some(k.into());
            options.insert(k.into(), Vec::new());
        } else if let Some(k) = &current {
            options.get_mut(k).unwrap().push(a);
        } else {
            positional.push(a);
        }
    }
    let known = [
        "pipe",
        "contract-digest",
        "caller",
        "op-id",
        "expected",
        "growth-bytes",
        "closure-bytes",
        "new-keys",
        "id",
        "holder-session",
        "holder-alias",
        "session",
        "alias",
        "text-file",
        "registration-ref",
        "closure-ref",
        "bound-session",
    ];
    if let Some(k) = options.keys().find(|k| !known.contains(&k.as_str())) {
        return Err(format!("unknown --{k}"));
    }
    let getpos = |i: usize| {
        positional
            .get(i)
            .cloned()
            .ok_or_else(|| "missing positional argument".to_string())
    };
    let verb = getpos(0)?;
    let selected = flag(&options, "contract-digest")?;
    if selected != contract_digest() {
        return Err("incompatible contract digest".into());
    }
    let pipe = flag(&options, "pipe")?;
    #[cfg(not(windows))]
    {
        let _ = pipe;
        Err("this local CLI requires Windows named pipes; use the Rust API on other hosts".into())
    }
    #[cfg(windows)]
    {
        let client = membus::client::Client::connect_pipe(
            std::path::Path::new(pipe),
            membus::client::Options::new("scratch-cli", 2 * 1048576),
            Instant::now() + Duration::from_secs(5),
        )
        .map_err(|e| e.to_string())?;
        let mut core = Core::new(
            Resident::new(client, Duration::from_secs(5)),
            Capacity::default(),
            selected,
        )
        .map_err(|e| e.to_string())?;
        let output = if verb == "get" || verb == "status" {
            let s = core.document(&getpos(1)?).map_err(|e| e.to_string())?;
            serde_json::to_value(s).unwrap()
        } else if verb == "intent" {
            serde_json::to_value(core.intent(&getpos(1)?).map_err(|e| e.to_string())?).unwrap()
        } else {
            core.capacity = Capacity::owned_pilot(
                number(&options, "growth-bytes")?,
                number(&options, "closure-bytes")?,
                number(&options, "new-keys")?,
            );
            let expected = || number(&options, "expected");
            let close_ref = || flag(&options, "closure-ref").map(str::to_string);
            let action = match verb.as_str() {
                "create" => Action::Create {
                    doc_id: flag(&options, "id")?.into(),
                    holder: holder(&options)?,
                    body_bytes: body(&options)?,
                },
                "update" => Action::Update {
                    doc_id: getpos(1)?,
                    expected: expected()?,
                    body_bytes: body(&options)?,
                },
                "pin" => Action::Pin {
                    doc_id: getpos(1)?,
                    expected: expected()?,
                    holder: holder(&options)?,
                },
                "unpin" => Action::Unpin {
                    doc_id: getpos(1)?,
                    expected: expected()?,
                    holder: holder(&options)?,
                    closure_ref: close_ref()?,
                },
                "reconcile" => Action::Reconcile {
                    doc_id: getpos(1)?,
                    expected: expected()?,
                },
                "holder" | "alias" => {
                    let t = Token::new(&getpos(2)?, &getpos(3)?);
                    match (verb.as_str(), getpos(1)?.as_str()) {
                        ("holder", "register") => Action::HolderRegister {
                            token: t,
                            registration_ref: flag(&options, "registration-ref")?.into(),
                        },
                        ("holder", "close") => Action::HolderClose {
                            token: t,
                            expected: expected()?,
                            closure_ref: close_ref()?,
                        },
                        ("alias", "create") => {
                            let v = values(&options, "bound-session")?;
                            if v.is_empty() || v.len() % 2 != 0 {
                                return Err("bound sessions require ID GENERATION pairs".into());
                            }
                            Action::AliasCreate {
                                token: t,
                                bound_sessions: v
                                    .chunks(2)
                                    .map(token)
                                    .collect::<std::result::Result<_, _>>()?,
                            }
                        }
                        ("alias", "bind") => Action::AliasBind {
                            token: t,
                            expected: expected()?,
                            session: token(values(&options, "session")?)?,
                        },
                        ("alias", "unbind") => Action::AliasUnbind {
                            token: t,
                            expected: expected()?,
                            session: token(values(&options, "session")?)?,
                            closure_ref: close_ref()?,
                        },
                        ("alias", "close") => Action::AliasClose {
                            token: t,
                            expected: expected()?,
                            closure_ref: close_ref()?,
                        },
                        ("alias", "reconcile") => Action::AliasReconcile {
                            token: t,
                            expected: expected()?,
                        },
                        _ => return Err("unsupported holder/alias operation".into()),
                    }
                }
                _ => return Err("unsupported operation".into()),
            };
            let r = Request {
                op_id: flag(&options, "op-id")?.into(),
                caller: flag(&options, "caller")?.into(),
                action,
            };
            serde_json::to_value(core.execute(&r).map_err(|e| e.to_string())?).unwrap()
        };
        println!("{}", serde_json::to_string(&output).unwrap());
        Ok(())
    }
}
fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1);
    }
}
