//! Local CLI. Reads only explicitly named input files and an explicit resident pipe.
use membus_scratchpads::{resident::Resident, *};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

const HELP: &str = "scratch contract\nscratch get|status DOC --pipe PIPE --contract-digest SHA256\nscratch create --id DOC --holder-session ID GENERATION --text-file FILE [common flags]\nscratch update|pin|unpin|reconcile DOC --expected KVREV [common flags]\nscratch holder register|close ID GENERATION [common flags]\nscratch alias create|bind|unbind|close|reconcile ID GENERATION [common flags]\nscratch intent OP_ID --pipe PIPE --contract-digest SHA256\nMutations require --caller CLAIM --op-id ID, expected revisions for existing records, and explicit --growth-bytes N --closure-bytes N --new-keys N for an owned isolated pilot.\nClose/unpin/unbind require --closure-ref REF. Holder register requires --registration-ref REF.\nAlias create requires --bound-session ID GENERATION; bind/unbind require --session ID GENERATION.\nNo list/event-reaper/daemon/native-file effects are available.";

const KNOWN_FLAGS: &[&str] = &[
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

#[derive(Debug)]
enum CliError {
    Usage(String),
    Runtime(String),
}

enum Command {
    Contract,
    Help,
    Get {
        pipe: String,
        digest: String,
        doc_id: String,
    },
    Intent {
        pipe: String,
        digest: String,
        op_id: String,
    },
    Mutate {
        pipe: String,
        digest: String,
        capacity: Capacity,
        request: Request,
    },
}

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
    if m.contains_key("holder-session") && m.contains_key("session") {
        return Err("select only one of --holder-session or --session".into());
    }
    if m.contains_key("holder-alias") && m.contains_key("alias") {
        return Err("select only one of --holder-alias or --alias".into());
    }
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

fn flag_arity(name: &str) -> Option<usize> {
    match name {
        "pipe" | "contract-digest" | "caller" | "op-id" | "expected" | "growth-bytes"
        | "closure-bytes" | "new-keys" | "id" | "text-file" | "registration-ref"
        | "closure-ref" => Some(1),
        "holder-session" | "holder-alias" | "session" | "alias" => Some(2),
        "bound-session" => None,
        _ => None,
    }
}

fn check_allowed_flags(
    options: &BTreeMap<String, Vec<String>>,
    allowed: &[&str],
) -> std::result::Result<(), String> {
    if let Some(k) = options.keys().find(|k| !allowed.contains(&k.as_str())) {
        return Err(format!("option --{k} is not valid for this command"));
    }
    Ok(())
}

fn parse_cli(args: &[String]) -> std::result::Result<Command, String> {
    if args.len() == 1 && args[0] == "contract" {
        return Ok(Command::Contract);
    }
    if args.is_empty() || (args.len() == 1 && args[0] == "--help") {
        return Ok(Command::Help);
    }
    let mut positional = Vec::new();
    let mut options: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        if let Some(k) = a.strip_prefix("--") {
            if !KNOWN_FLAGS.contains(&k) {
                return Err(format!("unknown --{k}"));
            }
            if options.contains_key(k) {
                return Err(format!("duplicate option --{k}"));
            }
            i += 1;
            let mut vals = Vec::new();
            if let Some(n) = flag_arity(k) {
                for _ in 0..n {
                    if i >= args.len() {
                        return Err(format!("missing value for --{k}"));
                    }
                    vals.push(args[i].clone());
                    i += 1;
                }
            } else {
                // --bound-session consumes ID GENERATION pairs until the next known --option.
                while i < args.len() {
                    if let Some(next_flag) = args[i].strip_prefix("--") {
                        if KNOWN_FLAGS.contains(&next_flag) {
                            break;
                        }
                    }
                    vals.push(args[i].clone());
                    i += 1;
                }
            }
            options.insert(k.into(), vals);
        } else {
            positional.push(a.clone());
            i += 1;
        }
    }
    let verb = positional
        .first()
        .cloned()
        .ok_or_else(|| "missing positional argument".to_string())?;
    let selected = flag(&options, "contract-digest")?.to_string();
    if selected != contract_digest() {
        return Err("incompatible contract digest".into());
    }
    let pipe = flag(&options, "pipe")?.to_string();

    const READ_FLAGS: &[&str] = &["pipe", "contract-digest"];
    const COMMON_MUT: &[&str] = &[
        "pipe",
        "contract-digest",
        "caller",
        "op-id",
        "growth-bytes",
        "closure-bytes",
        "new-keys",
    ];
    let exact_pos = |expected: usize| -> std::result::Result<(), String> {
        if positional.len() < expected {
            return Err("missing positional argument".into());
        }
        if positional.len() > expected {
            return Err(format!("unexpected positional argument: {}", positional[expected]));
        }
        Ok(())
    };

    match verb.as_str() {
        "get" | "status" => {
            exact_pos(2)?;
            check_allowed_flags(&options, READ_FLAGS)?;
            return Ok(Command::Get {
                pipe,
                digest: selected,
                doc_id: positional[1].clone(),
            });
        }
        "intent" => {
            exact_pos(2)?;
            check_allowed_flags(&options, READ_FLAGS)?;
            return Ok(Command::Intent {
                pipe,
                digest: selected,
                op_id: positional[1].clone(),
            });
        }
        _ => {}
    }

    let allowed_with = |extra: &[&'static str]| -> Vec<&'static str> {
        let mut v = COMMON_MUT.to_vec();
        v.extend_from_slice(extra);
        v
    };
    let expected = || number(&options, "expected");
    let close_ref = || flag(&options, "closure-ref").map(str::to_string);

    let action = match verb.as_str() {
        "create" => {
            exact_pos(1)?;
            check_allowed_flags(
                &options,
                &allowed_with(&[
                    "id",
                    "text-file",
                    "holder-session",
                    "holder-alias",
                    "session",
                    "alias",
                ]),
            )?;
            Action::Create {
                doc_id: flag(&options, "id")?.into(),
                holder: holder(&options)?,
                body_bytes: body(&options)?,
            }
        }
        "update" => {
            exact_pos(2)?;
            check_allowed_flags(&options, &allowed_with(&["expected", "text-file"]))?;
            Action::Update {
                doc_id: positional[1].clone(),
                expected: expected()?,
                body_bytes: body(&options)?,
            }
        }
        "pin" => {
            exact_pos(2)?;
            check_allowed_flags(
                &options,
                &allowed_with(&[
                    "expected",
                    "holder-session",
                    "holder-alias",
                    "session",
                    "alias",
                ]),
            )?;
            Action::Pin {
                doc_id: positional[1].clone(),
                expected: expected()?,
                holder: holder(&options)?,
            }
        }
        "unpin" => {
            exact_pos(2)?;
            check_allowed_flags(
                &options,
                &allowed_with(&[
                    "expected",
                    "closure-ref",
                    "holder-session",
                    "holder-alias",
                    "session",
                    "alias",
                ]),
            )?;
            Action::Unpin {
                doc_id: positional[1].clone(),
                expected: expected()?,
                holder: holder(&options)?,
                closure_ref: close_ref()?,
            }
        }
        "reconcile" => {
            exact_pos(2)?;
            check_allowed_flags(&options, &allowed_with(&["expected"]))?;
            Action::Reconcile {
                doc_id: positional[1].clone(),
                expected: expected()?,
            }
        }
        "holder" | "alias" => {
            exact_pos(4)?;
            let t = Token::new(&positional[2], &positional[3]);
            match (verb.as_str(), positional[1].as_str()) {
                ("holder", "register") => {
                    check_allowed_flags(&options, &allowed_with(&["registration-ref"]))?;
                    Action::HolderRegister {
                        token: t,
                        registration_ref: flag(&options, "registration-ref")?.into(),
                    }
                }
                ("holder", "close") => {
                    check_allowed_flags(&options, &allowed_with(&["expected", "closure-ref"]))?;
                    Action::HolderClose {
                        token: t,
                        expected: expected()?,
                        closure_ref: close_ref()?,
                    }
                }
                ("alias", "create") => {
                    check_allowed_flags(&options, &allowed_with(&["bound-session"]))?;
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
                ("alias", "bind") => {
                    check_allowed_flags(&options, &allowed_with(&["expected", "session"]))?;
                    Action::AliasBind {
                        token: t,
                        expected: expected()?,
                        session: token(values(&options, "session")?)?,
                    }
                }
                ("alias", "unbind") => {
                    check_allowed_flags(
                        &options,
                        &allowed_with(&["expected", "session", "closure-ref"]),
                    )?;
                    Action::AliasUnbind {
                        token: t,
                        expected: expected()?,
                        session: token(values(&options, "session")?)?,
                        closure_ref: close_ref()?,
                    }
                }
                ("alias", "close") => {
                    check_allowed_flags(&options, &allowed_with(&["expected", "closure-ref"]))?;
                    Action::AliasClose {
                        token: t,
                        expected: expected()?,
                        closure_ref: close_ref()?,
                    }
                }
                ("alias", "reconcile") => {
                    check_allowed_flags(&options, &allowed_with(&["expected"]))?;
                    Action::AliasReconcile {
                        token: t,
                        expected: expected()?,
                    }
                }
                _ => return Err("unsupported holder/alias operation".into()),
            }
        }
        _ => return Err("unsupported operation".into()),
    };
    let capacity = Capacity::owned_pilot(
        number(&options, "growth-bytes")?,
        number(&options, "closure-bytes")?,
        number(&options, "new-keys")?,
    );
    let request = Request {
        op_id: flag(&options, "op-id")?.into(),
        caller: flag(&options, "caller")?.into(),
        action,
    };
    Ok(Command::Mutate {
        pipe,
        digest: selected,
        capacity,
        request,
    })
}

fn run() -> std::result::Result<(), CliError> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = parse_cli(&args).map_err(CliError::Usage)?;
    let (pipe, selected) = match &cmd {
        Command::Contract => {
            println!("{} {}", PROTOCOL, contract_digest());
            return Ok(());
        }
        Command::Help => {
            println!("{HELP}");
            return Ok(());
        }
        Command::Get { pipe, digest, .. }
        | Command::Intent { pipe, digest, .. }
        | Command::Mutate { pipe, digest, .. } => (pipe.clone(), digest.clone()),
    };
    #[cfg(not(windows))]
    {
        let _ = (pipe, selected, cmd);
        Err(CliError::Runtime(
            "this local CLI requires Windows named pipes; use the Rust API on other hosts".into(),
        ))
    }
    #[cfg(windows)]
    {
        let client = membus::client::Client::connect_pipe(
            std::path::Path::new(&pipe),
            membus::client::Options::new("scratch-cli", 2 * 1048576),
            Instant::now() + Duration::from_secs(5),
        )
        .map_err(|e| CliError::Runtime(e.to_string()))?;
        let mut core = Core::new(
            Resident::new(client, Duration::from_secs(5)),
            Capacity::default(),
            &selected,
        )
        .map_err(|e| CliError::Runtime(e.to_string()))?;
        let output = match cmd {
            Command::Get { doc_id, .. } => {
                serde_json::to_value(core.document(&doc_id).map_err(|e| CliError::Runtime(e.to_string()))?).unwrap()
            }
            Command::Intent { op_id, .. } => {
                serde_json::to_value(core.intent(&op_id).map_err(|e| CliError::Runtime(e.to_string()))?).unwrap()
            }
            Command::Mutate {
                capacity, request, ..
            } => {
                core.capacity = capacity;
                serde_json::to_value(core.execute(&request).map_err(|e| CliError::Runtime(e.to_string()))?).unwrap()
            }
            Command::Contract | Command::Help => unreachable!(),
        };
        println!("{}", serde_json::to_string(&output).unwrap());
        Ok(())
    }
}

fn main() {
    if let Err(e) = run() {
        match e {
            CliError::Usage(msg) => {
                eprintln!("{msg}");
                std::process::exit(2);
            }
            CliError::Runtime(msg) => {
                eprintln!("{msg}");
                std::process::exit(1);
            }
        }
    }
}

#[cfg(test)]
mod cli_tests {
    use super::*;

    fn s(items: &[&str]) -> Vec<String> {
        items.iter().map(|x| (*x).to_string()).collect()
    }

    #[test]
    fn rejects_invalid_syntax_foreign_flags_and_extra_positionals_before_pipe() {
        let d = contract_digest();
        let bad_cases = [
            s(&["bogus", "--pipe", r"\\.\pipe\never", "--contract-digest", &d]),
            s(&[
                "get",
                "doc1",
                "extra-pos",
                "--pipe",
                r"\\.\pipe\never",
                "--contract-digest",
                &d,
            ]),
            s(&[
                "get",
                "doc1",
                "--pipe",
                r"\\.\pipe\never",
                "--contract-digest",
                &d,
                "--growth-bytes",
                "1024",
            ]),
            s(&[
                "get",
                "doc1",
                "--pipe",
                r"\\.\pipe\never",
                "--contract-digest",
                &d,
                "--unknown-flag",
                "1",
            ]),
            s(&[
                "reconcile",
                "doc1",
                "--pipe",
                r"\\.\pipe\never",
                "--contract-digest",
                &d,
                "--caller",
                "c",
                "--op-id",
                "op1",
                "--expected",
                "not-a-number",
                "--growth-bytes",
                "1",
                "--closure-bytes",
                "1",
                "--new-keys",
                "1",
            ]),
            s(&[
                "holder",
                "register",
                "S1",
                "g1",
                "extra",
                "--pipe",
                r"\\.\pipe\never",
                "--contract-digest",
                &d,
                "--caller",
                "c",
                "--op-id",
                "op1",
                "--registration-ref",
                "r",
                "--growth-bytes",
                "1",
                "--closure-bytes",
                "1",
                "--new-keys",
                "1",
            ]),
        ];
        for args in &bad_cases {
            assert!(parse_cli(args).is_err(), "expected error for {args:?}");
        }
    }

    #[test]
    fn consumes_flag_values_starting_with_double_dash() {
        let d = contract_digest();
        let parsed = parse_cli(&s(&[
            "holder",
            "register",
            "S1",
            "g1",
            "--pipe",
            r"\\.\pipe\never",
            "--contract-digest",
            &d,
            "--caller",
            "c",
            "--op-id",
            "--op-like-value",
            "--registration-ref",
            "--ref-like-value",
            "--growth-bytes",
            "1024",
            "--closure-bytes",
            "1024",
            "--new-keys",
            "4",
        ]))
        .unwrap();
        match parsed {
            Command::Mutate { request, .. } => {
                assert_eq!(request.op_id, "--op-like-value");
                match request.action {
                    Action::HolderRegister {
                        registration_ref, ..
                    } => assert_eq!(registration_ref, "--ref-like-value"),
                    other => panic!("unexpected action {other:?}"),
                }
            }
            _ => panic!("unexpected command"),
        }
    }
}
