//! Integration tests for watermark-targeted garbage collection of consumed, expired run
//! artifact payloads against a real `membus` v2 resident and temporary scratch roots.
//!
//! Covers:
//! 1. Dry-run accuracy: a dry run selects exactly what the execution reclaims and changes
//!    nothing; the execution's receipt has exact byte counts and is stored in Membus.
//! 2. Live protection: active, idle-unfinished, in-flight, unexpired, foreign-owner,
//!    other-root and untracked scratchpads are never removed.
//! 3. Fail-closed: a non-regular payload stops the collection before any removal.
//! 4. CLI: exactly one explicit mode, and the receipt is printed and replayable.
//! 5. Lock contention: a run whose lock stays held is reported and left untouched, and it
//!    never stops the collection of the other runs.

use std::fs::{self, File, OpenOptions};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use membus::{
    Ack, Client, Endpoint, ExpectedVersion, MembusServer, RocksDbStorage, ScanOptions,
    ServerConfig, ServerHandle, SignalBroker, SignalConfig, SignalPublisher, SignalRing,
    StorageConfig, StorageEngine,
};
use membus_scratchpads::{
    digest,
    disk_telemetry::ClassTotals,
    reclaim_audit::ReclaimAudit,
    run_artifacts::{ArtifactRun, RunPolicy},
    scratch_gc::{
        FreeSpaceProbe, GcItem, GcMode, GcOutcome, GcPolicy, GcReceipt, ScratchGc, VolumeSpace,
        GC_RECEIPT_PREFIX,
    },
    v2_resident::DEFAULT_NAMESPACE,
    Error,
};
use tempfile::TempDir;

const OWNER: &str = "owner";
const HOUR_MS: u64 = 3_600_000;
/// Capacity of the modelled volume: comfortably above the 700 GB default target.
const CAPACITY: u64 = 750_000_000_000;

struct TestEnv {
    _dir: TempDir,
    server_handle: ServerHandle,
}

impl TestEnv {
    async fn start() -> Self {
        let dir = TempDir::new().expect("tempdir");
        let signal_cfg = SignalConfig::default();
        let ring = Arc::new(SignalRing::new(signal_cfg));
        let storage = Arc::new(
            RocksDbStorage::open(
                dir.path(),
                StorageConfig::default(),
                Arc::clone(&ring) as Arc<dyn SignalPublisher>,
            )
            .expect("open rocksdb"),
        );
        let broker = Arc::new(SignalBroker::new(
            Arc::clone(&storage) as Arc<dyn StorageEngine>,
            ring,
            signal_cfg,
        ));
        let server = MembusServer::new(
            storage as Arc<dyn StorageEngine>,
            broker,
            ServerConfig::default(),
        );
        let addr: SocketAddr = "127.0.0.1:0".parse().expect("loopback addr");
        let server_handle = server.bind_tcp(addr).await.expect("bind tcp");
        Self {
            _dir: dir,
            server_handle,
        }
    }

    fn endpoint(&self) -> Endpoint {
        self.server_handle.endpoint().clone()
    }

    async fn client(&self) -> Client {
        Client::connect(&self.endpoint()).await.expect("connect")
    }

    async fn open(&self, root: &Path, run: &str, owner: &str, retention_ms: u64) -> ArtifactRun {
        let run = ArtifactRun::new(self.client().await, DEFAULT_NAMESPACE, root, run, owner)
            .expect("run handle");
        let policy = RunPolicy {
            disk_budget_bytes: 4096,
            artifact_limit: 16,
            retention_ms,
        };
        run.init(policy).await.expect("init run");
        run
    }

    async fn gc(&self, root: &Path) -> ScratchGc {
        ScratchGc::new(self.client().await, DEFAULT_NAMESPACE, root, OWNER)
            .expect("gc")
            .with_probe(modelled_volume(root))
    }

    async fn stored_receipts(&self) -> Vec<serde_json::Value> {
        let page = self
            .client()
            .await
            .scan_prefix(
                DEFAULT_NAMESPACE,
                GC_RECEIPT_PREFIX.as_bytes(),
                ScanOptions::default(),
                None,
            )
            .await
            .expect("scan receipts");
        assert!(page.next_cursor.is_none() && !page.truncated);
        page.records
            .iter()
            .map(|row| serde_json::from_slice(&row.value).expect("receipt json"))
            .collect()
    }
}

/// Exact bytes of every regular file below `path`.
fn tree_bytes(path: &Path) -> u64 {
    fs::read_dir(path)
        .expect("read dir")
        .map(|entry| {
            let entry = entry.expect("entry");
            let metadata = entry.path().symlink_metadata().expect("metadata");
            if metadata.is_dir() {
                tree_bytes(&entry.path())
            } else if metadata.is_file() {
                metadata.len()
            } else {
                0
            }
        })
        .sum()
}

/// A volume of fixed capacity whose only contents are the files under the scratch root, so
/// free space moves by exactly the bytes the collection unlinks.
fn modelled_volume(root: &Path) -> FreeSpaceProbe {
    let root = root.to_path_buf();
    Arc::new(move |_| {
        Ok(VolumeSpace {
            available_bytes: CAPACITY - tree_bytes(&root),
            total_bytes: CAPACITY,
        })
    })
}

fn run_hash(run: &str) -> String {
    digest(&serde_json::to_vec(&(DEFAULT_NAMESPACE, run)).unwrap())
}

fn run_dir(root: &Path, run: &str) -> PathBuf {
    root.join(run_hash(run))
}

/// Take a run's lock the way a stalled publisher would hold it. Dropping the file releases it.
fn hold_run_lock(root: &Path, run: &str) -> File {
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .open(run_dir(root, run).join(".lock"))
        .expect("open run lock");
    lock.try_lock().expect("run lock is free");
    lock
}

/// Short enough to keep the tests fast, long enough to show the wait is bounded, not skipped.
const LOCK_WAIT: Duration = Duration::from_millis(200);
/// Far beyond any bounded wait: reaching it means a held lock stalled the collection.
const STALL_LIMIT: Duration = Duration::from_secs(60);

fn payload(root: &Path, run: &str, id: &str) -> PathBuf {
    run_dir(root, run).join(digest(id.as_bytes()))
}

async fn put(run: &ArtifactRun, inputs: &Path, id: &str, bytes: &[u8]) {
    let source = inputs.join(digest(id.as_bytes()));
    fs::write(&source, bytes).unwrap();
    run.publish(id, File::open(&source).unwrap()).await.unwrap();
}

async fn put_consumed(run: &ArtifactRun, inputs: &Path, id: &str, bytes: &[u8]) {
    put(run, inputs, id, bytes).await;
    run.consume(id, &format!("receiver/{id}")).await.unwrap();
}

fn sorted_by_eligibility(items: &[GcItem]) -> bool {
    items.windows(2).all(|pair| {
        (pair[0].eligible_at_ms, &pair[0].run, &pair[0].id)
            < (pair[1].eligible_at_ms, &pair[1].run, &pair[1].id)
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dry_run_selects_exactly_what_execute_reclaims_and_stores_an_exact_receipt() {
    let env = TestEnv::start().await;
    let root = TempDir::new().unwrap();
    let inputs = TempDir::new().unwrap();
    let alpha = env.open(root.path(), "alpha", OWNER, 0).await;
    let beta = env.open(root.path(), "beta", OWNER, 0).await;
    let held = env.open(root.path(), "held", OWNER, HOUR_MS).await;
    let contents: [(&ArtifactRun, &str, &str, &[u8]); 4] = [
        (&alpha, "alpha", "a", &[1; 10]),
        (&alpha, "alpha", "b", &[2; 20]),
        (&alpha, "alpha", "c", &[3; 30]),
        (&beta, "beta", "d", &[4; 40]),
    ];
    for (run, _, id, bytes) in contents {
        put_consumed(run, inputs.path(), id, bytes).await;
    }
    put(&alpha, inputs.path(), "live", &[5; 7]).await;
    put_consumed(&held, inputs.path(), "e", &[6; 5]).await;
    let charged_before =
        alpha.usage().await.unwrap().charged_bytes + beta.usage().await.unwrap().charged_bytes;
    let gc = env.gc(root.path()).await;

    // Every expired consumption is eligible, in deterministic eligibility order.
    let everything = GcPolicy {
        target_free_bytes: u64::MAX,
        idle_after_ms: u64::MAX,
    };
    let full = gc.dry_run(everything).await.unwrap();
    assert_eq!(full.outcome, GcOutcome::TargetUnreachable);
    assert!(sorted_by_eligibility(&full.items));
    let mut offered: Vec<_> = full
        .items
        .iter()
        .map(|i| {
            (
                i.id.as_str(),
                i.file_bytes,
                i.logical_bytes,
                i.evidence.as_str(),
            )
        })
        .collect();
    offered.sort();
    assert_eq!(
        offered,
        [
            ("a", Some(10), 10, "consumption:receiver/a"),
            ("b", Some(20), 20, "consumption:receiver/b"),
            ("c", Some(30), 30, "consumption:receiver/c"),
            ("d", Some(40), 40, "consumption:receiver/d"),
        ]
    );

    // Target a deficit that needs exactly the two oldest candidates.
    let first = full.items[0].file_bytes.unwrap();
    let second = full.items[1].file_bytes.unwrap();
    let deficit = first + 1;
    let available = CAPACITY - tree_bytes(root.path());
    let policy = GcPolicy {
        target_free_bytes: available + deficit,
        idle_after_ms: u64::MAX,
    };
    let dry = gc.dry_run(policy).await.unwrap();
    assert_eq!(dry.mode, GcMode::DryRun);
    assert_eq!(dry.op_id, None);
    assert_eq!(dry.outcome, GcOutcome::TargetReached);
    assert_eq!(dry.items, full.items[..2]);
    assert_eq!(dry.deficit_bytes, deficit);
    assert_eq!(dry.pre_available_bytes, available);
    assert_eq!(
        (dry.files_removed, dry.bytes_reclaimed),
        (2, first + second)
    );
    assert_eq!(dry.budget_released_bytes, first + second);
    assert_eq!(dry.skipped.beyond_target.count, 2);
    assert_eq!(dry.skipped.active, ClassTotals { count: 1, bytes: 7 });
    assert_eq!(dry.skipped.unexpired, ClassTotals { count: 1, bytes: 5 });
    assert_eq!(dry.skipped.idle_unfinished, ClassTotals::default());
    assert_eq!((dry.runs_scanned, dry.skipped.foreign_runs), (3, 0));
    assert_eq!(dry.projected_available_bytes, available + first + second);
    // A dry run unlinks nothing, writes no receipt and keeps every budget charged.
    assert_eq!(dry.post_available_bytes, Some(available));
    assert!(!dry.target_met);
    assert!(env.stored_receipts().await.is_empty());
    for (_, run, id, bytes) in contents {
        assert_eq!(fs::read(payload(root.path(), run, id)).unwrap(), bytes);
    }

    let executed = gc.execute("gc-1", policy).await.unwrap();
    assert_eq!(executed.mode, GcMode::Execute);
    assert_eq!(executed.op_id.as_deref(), Some("gc-1"));
    assert_eq!(executed.error, None);
    // The execution reclaimed exactly what the dry run reported.
    assert_eq!(
        (
            &executed.items,
            executed.outcome,
            executed.deficit_bytes,
            executed.pre_available_bytes,
            executed.files_removed,
            executed.bytes_reclaimed,
            executed.budget_released_bytes,
            executed.missing_payloads,
            executed.skipped,
            executed.projected_available_bytes,
        ),
        (
            &dry.items,
            dry.outcome,
            dry.deficit_bytes,
            dry.pre_available_bytes,
            dry.files_removed,
            dry.bytes_reclaimed,
            dry.budget_released_bytes,
            dry.missing_payloads,
            dry.skipped,
            dry.projected_available_bytes,
        )
    );
    let post = available + first + second;
    assert_eq!(executed.post_available_bytes, Some(post));
    assert_eq!(executed.post_free_gb, Some(post / 1_000_000_000));
    assert!(executed.target_met);
    for item in &executed.items {
        assert!(!run_dir(root.path(), "alpha")
            .join(digest(item.id.as_bytes()))
            .exists());
        assert!(!run_dir(root.path(), "beta")
            .join(digest(item.id.as_bytes()))
            .exists());
    }
    let removed: Vec<_> = executed.items.iter().map(|i| i.id.as_str()).collect();
    for (_, run, id, bytes) in contents.iter().filter(|c| !removed.contains(&c.2)) {
        assert_eq!(fs::read(payload(root.path(), run, id)).unwrap(), *bytes);
    }
    assert_eq!(
        fs::read(payload(root.path(), "alpha", "live")).unwrap(),
        [5; 7]
    );
    assert_eq!(fs::read(payload(root.path(), "held", "e")).unwrap(), [6; 5]);
    let charged_after =
        alpha.usage().await.unwrap().charged_bytes + beta.usage().await.unwrap().charged_bytes;
    assert_eq!(
        charged_before - charged_after,
        executed.budget_released_bytes
    );

    // The receipt is durable in Membus with its request.
    let stored = env.stored_receipts().await;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0]["request"]["op_id"], "gc-1");
    assert_eq!(stored[0]["request"]["owner"], OWNER);
    let finished: GcReceipt =
        serde_json::from_value(stored[0]["state"]["Finished"].clone()).unwrap();
    assert_eq!(finished, executed);

    // A replay returns the stored receipt and removes nothing more.
    let before_replay = tree_bytes(root.path());
    assert_eq!(gc.execute("gc-1", policy).await.unwrap(), executed);
    assert_eq!(tree_bytes(root.path()), before_replay);
    let different = GcPolicy {
        target_free_bytes: u64::MAX,
        ..policy
    };
    assert_eq!(
        gc.execute("gc-1", different).await,
        Err(Error::OperationMismatch)
    );

    // Once the target is met, a new execution selects nothing.
    let settled = gc.execute("gc-2", policy).await.unwrap();
    assert_eq!(settled.outcome, GcOutcome::TargetAlreadyMet);
    assert!(settled.items.is_empty() && settled.target_met);
    assert_eq!(settled.skipped.beyond_target.count, 2);
    assert_eq!(tree_bytes(root.path()), before_replay);
    assert_eq!(env.stored_receipts().await.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gc_never_removes_live_inflight_unexpired_foreign_or_untracked_scratchpads() {
    let env = TestEnv::start().await;
    let root = TempDir::new().unwrap();
    let other_root = TempDir::new().unwrap();
    let inputs = TempDir::new().unwrap();
    let live = env.open(root.path(), "live", OWNER, 0).await;
    let idle = env.open(root.path(), "idle", OWNER, HOUR_MS).await;
    let foreign = env.open(root.path(), "foreign", "someone-else", 0).await;
    let elsewhere = env.open(other_root.path(), "elsewhere", OWNER, 0).await;
    put(&live, inputs.path(), "fresh", &[1; 6]).await;
    put_consumed(&live, inputs.path(), "done", &[2; 8]).await;
    put_consumed(&idle, inputs.path(), "kept", &[3; 5]).await;
    put(&idle, inputs.path(), "waiting", &[4; 3]).await;
    put_consumed(&foreign, inputs.path(), "theirs", &[5; 9]).await;
    put_consumed(&elsewhere, inputs.path(), "outside", &[6; 11]).await;
    let stray = run_dir(root.path(), "live").join("stray");
    fs::write(&stray, b"xyz").unwrap();

    // Reproduce an in-flight write: a durable reservation with a partial payload file.
    let client = env.client().await;
    let run_hash = digest(&serde_json::to_vec(&(DEFAULT_NAMESPACE, "live")).unwrap());
    let run_key = format!("artifact-run/v1/{run_hash}");
    let reserved_key = format!("run-artifact/v1/{run_hash}/{}", digest(b"reserved"));
    let stored = client
        .get(DEFAULT_NAMESPACE, run_key.as_bytes())
        .await
        .unwrap()
        .unwrap();
    let mut row: serde_json::Value = serde_json::from_slice(&stored.value).unwrap();
    let charged = row["usage"]["charged_bytes"].as_u64().unwrap();
    let count = row["usage"]["artifact_count"].as_u64().unwrap();
    row["usage"]["charged_bytes"] = (charged + 4).into();
    row["usage"]["artifact_count"] = (count + 1).into();
    client
        .cas(
            DEFAULT_NAMESPACE,
            run_key.as_bytes(),
            &serde_json::to_vec(&row).unwrap(),
            Ack::Flush,
            ExpectedVersion::Version(stored.meta.version),
        )
        .await
        .unwrap();
    let writing = br#"{"id":"reserved","bytes":4,"state":"Writing"}"#;
    client
        .put(
            DEFAULT_NAMESPACE,
            reserved_key.as_bytes(),
            writing,
            Ack::Flush,
        )
        .await
        .unwrap();
    let partial = payload(root.path(), "live", "reserved");
    fs::write(&partial, b"12").unwrap();

    let gc = env.gc(root.path()).await;
    let recent = gc
        .dry_run(GcPolicy {
            target_free_bytes: u64::MAX,
            idle_after_ms: u64::MAX,
        })
        .await
        .unwrap();
    assert_eq!(
        recent.skipped.active,
        ClassTotals {
            count: 3,
            bytes: 13
        }
    );
    assert_eq!(recent.skipped.idle_unfinished, ClassTotals::default());
    assert_eq!(recent.skipped_live(), 3);

    let all = GcPolicy {
        target_free_bytes: u64::MAX,
        idle_after_ms: 0,
    };
    let dry = gc.dry_run(all).await.unwrap();
    let executed = gc.execute("sweep", all).await.unwrap();
    for receipt in [&dry, &executed] {
        let ids: Vec<_> = receipt.items.iter().map(|i| i.id.as_str()).collect();
        assert_eq!(ids, ["done"]);
        assert_eq!(receipt.outcome, GcOutcome::TargetUnreachable);
        assert_eq!((receipt.files_removed, receipt.bytes_reclaimed), (1, 8));
        // The in-flight reservation is active; unconsumed payloads idle for 0 ms are idle.
        assert_eq!(receipt.skipped.active, ClassTotals { count: 1, bytes: 4 });
        assert_eq!(
            receipt.skipped.idle_unfinished,
            ClassTotals { count: 2, bytes: 9 }
        );
        assert_eq!(
            receipt.skipped.unexpired,
            ClassTotals { count: 1, bytes: 5 }
        );
        assert_eq!(receipt.skipped.beyond_target, ClassTotals::default());
        assert_eq!(receipt.skipped.changed, ClassTotals::default());
        assert_eq!(receipt.skipped_live(), 3);
        assert_eq!((receipt.runs_scanned, receipt.skipped.foreign_runs), (2, 1));
        assert!(!receipt.target_met);
    }
    assert!(!payload(root.path(), "live", "done").exists());

    // Everything live, unexpired, foreign, outside the root or untracked is untouched.
    let kept: [(&Path, &str, &str, &[u8]); 6] = [
        (root.path(), "live", "fresh", &[1; 6]),
        (root.path(), "live", "reserved", b"12"),
        (root.path(), "idle", "kept", &[3; 5]),
        (root.path(), "idle", "waiting", &[4; 3]),
        (root.path(), "foreign", "theirs", &[5; 9]),
        (other_root.path(), "elsewhere", "outside", &[6; 11]),
    ];
    for (base, run, id, bytes) in kept {
        assert_eq!(
            fs::read(payload(base, run, id)).unwrap(),
            bytes,
            "{run}/{id}"
        );
    }
    assert_eq!(fs::read(&stray).unwrap(), b"xyz");
    for run in ["live", "idle", "foreign"] {
        assert!(run_dir(root.path(), run).join(".lock").is_file());
    }
    let reservation = client
        .get(DEFAULT_NAMESPACE, reserved_key.as_bytes())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reservation.value, writing);
    assert_eq!(live.usage().await.unwrap().charged_bytes, 6 + 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gc_fails_closed_before_any_removal_when_a_payload_is_not_a_regular_file() {
    let env = TestEnv::start().await;
    let root = TempDir::new().unwrap();
    let inputs = TempDir::new().unwrap();
    let run = env.open(root.path(), "loop", OWNER, 0).await;
    put_consumed(&run, inputs.path(), "first", &[1; 4]).await;
    put_consumed(&run, inputs.path(), "second", &[2; 6]).await;
    let first = payload(root.path(), "loop", "first");
    let second = payload(root.path(), "loop", "second");
    fs::remove_file(&second).unwrap();
    fs::create_dir(&second).unwrap();
    let gc = env.gc(root.path()).await;
    let all = GcPolicy {
        target_free_bytes: u64::MAX,
        idle_after_ms: 0,
    };

    assert_eq!(gc.dry_run(all).await, Err(Error::Corrupt));
    let failed = gc.execute("gc-fail", all).await.unwrap();
    assert_eq!(failed.outcome, GcOutcome::Failed);
    assert_eq!(failed.error.as_deref(), Some("Corrupt"));
    assert!(failed.items.is_empty());
    assert_eq!((failed.files_removed, failed.bytes_reclaimed), (0, 0));
    assert_eq!(fs::read(&first).unwrap(), [1; 4]);
    assert!(second.is_dir());
    assert_eq!(run.usage().await.unwrap().charged_bytes, 10);
    // The failure is the stored outcome of this operation ID.
    assert_eq!(gc.execute("gc-fail", all).await.unwrap(), failed);
    let stored = env.stored_receipts().await;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0]["state"]["Finished"]["outcome"], "failed");

    // With the entry gone the payload counts as missing and the budget is still released.
    fs::remove_dir(&second).unwrap();
    let repaired = gc.execute("gc-repaired", all).await.unwrap();
    assert_eq!(repaired.outcome, GcOutcome::TargetUnreachable);
    assert_eq!(
        (
            repaired.files_removed,
            repaired.bytes_reclaimed,
            repaired.missing_payloads,
            repaired.budget_released_bytes
        ),
        (1, 4, 1, 10)
    );
    assert!(!first.exists());
    assert_eq!(run.usage().await.unwrap().charged_bytes, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gc_cli_requires_one_explicit_mode_and_prints_a_replayable_receipt() {
    use std::process::Command;

    let env = TestEnv::start().await;
    let root = TempDir::new().unwrap();
    let inputs = TempDir::new().unwrap();
    let owner = "cli-owner";
    let run = env.open(root.path(), "cli", owner, 0).await;
    put_consumed(&run, inputs.path(), "x", b"\x00\xff\n").await;
    let file = payload(root.path(), "cli", "x");
    let Endpoint::Tcp(address) = env.endpoint() else {
        panic!("expected loopback test endpoint");
    };
    let invoke = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_scratch"));
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            command.creation_flags(0x0800_0000);
        }
        command
            .args(["artifact", "gc"])
            .args(args)
            .args([
                "--endpoint",
                &format!("tcp://{address}"),
                "--contract-digest",
            ])
            .arg(membus_scratchpads::contract_digest())
            .arg("--scratch-root")
            .arg(root.path())
            .args(["--caller", owner])
            .output()
            .unwrap()
    };
    let max = u64::MAX.to_string();
    let refused: [&[&str]; 5] = [
        &[],
        &["--dry-run", "--execute", "--op-id", "x"],
        &["--execute"],
        &["--dry-run", "--op-id", "x"],
        &["--dry-run", "extra"],
    ];
    for args in refused {
        assert_eq!(invoke(args).status.code(), Some(2), "{args:?}");
    }
    assert!(file.exists());

    let met = invoke(&["--dry-run", "--target-free-bytes", "0"]);
    assert!(met.status.success() && met.stderr.is_empty(), "{met:?}");
    let met: GcReceipt = serde_json::from_slice(&met.stdout).unwrap();
    assert_eq!(met.outcome, GcOutcome::TargetAlreadyMet);
    assert_eq!(
        met.skipped.beyond_target,
        ClassTotals { count: 1, bytes: 3 }
    );

    let dry = invoke(&["--dry-run", "--target-free-bytes", &max]);
    assert!(dry.status.success(), "{dry:?}");
    assert!(String::from_utf8_lossy(&dry.stderr).starts_with("advisory: "));
    let dry: GcReceipt = serde_json::from_slice(&dry.stdout).unwrap();
    assert_eq!(
        (dry.mode, dry.files_removed, dry.bytes_reclaimed),
        (GcMode::DryRun, 1, 3)
    );
    assert!(file.exists());

    let executed = invoke(&["--execute", "--op-id", "cli-1", "--target-free-bytes", &max]);
    assert!(executed.status.success(), "{executed:?}");
    let receipt: GcReceipt = serde_json::from_slice(&executed.stdout).unwrap();
    assert_eq!(receipt.mode, GcMode::Execute);
    assert_eq!(receipt.op_id.as_deref(), Some("cli-1"));
    assert_eq!(receipt.items, dry.items);
    assert_eq!((receipt.files_removed, receipt.bytes_reclaimed), (1, 3));
    assert_eq!(receipt.outcome, GcOutcome::TargetUnreachable);
    assert!(receipt.post_available_bytes.is_some() && receipt.post_free_gb.is_some());
    assert!(!file.exists());
    let replay = invoke(&["--execute", "--op-id", "cli-1", "--target-free-bytes", &max]);
    assert_eq!(replay.stdout, executed.stdout);
    assert_eq!(run.usage().await.unwrap().charged_bytes, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_run_lock_never_stalls_the_survey_of_sibling_runs_or_loses_the_held_run() {
    let env = TestEnv::start().await;
    let root = TempDir::new().unwrap();
    let inputs = TempDir::new().unwrap();
    let names = ["busy", "s1", "s2", "s3", "s4"];
    let mut runs = Vec::new();
    for (n, name) in names.iter().enumerate() {
        let run = env.open(root.path(), name, OWNER, 0).await;
        put_consumed(
            &run,
            inputs.path(),
            &format!("{name}-p"),
            &vec![n as u8 + 1; 10 + n],
        )
        .await;
        runs.push(run);
    }
    let held_hash = run_hash("busy");
    let held_file = payload(root.path(), "busy", "busy-p");
    let held_charged = runs[0].usage().await.unwrap().charged_bytes;
    // Runs are surveyed in hash order. The held run has siblings on both sides of it, so
    // the survey must get past it to reach the later ones.
    assert!(
        names[1..].iter().any(|name| run_hash(name) > held_hash)
            && names[1..].iter().any(|name| run_hash(name) < held_hash),
        "fixture needs siblings surveyed before and after the held run"
    );
    let gc = env.gc(root.path()).await.with_lock_wait(LOCK_WAIT);
    let everything = GcPolicy {
        target_free_bytes: u64::MAX,
        idle_after_ms: u64::MAX,
    };

    let source = inputs.path().join("late-source");
    fs::write(&source, [9u8; 3]).unwrap();
    let writer_run = ArtifactRun::new(
        env.client().await,
        DEFAULT_NAMESPACE,
        root.path(),
        "busy",
        OWNER,
    )
    .unwrap();
    let lock = hold_run_lock(root.path(), "busy");
    // A writer that needs the same lock keeps waiting; only the collector's wait is bounded.
    let writer = tokio::spawn(async move {
        writer_run
            .publish("late", File::open(&source).unwrap())
            .await
    });

    let dry = tokio::time::timeout(STALL_LIMIT, gc.dry_run(everything))
        .await
        .expect("a held run lock stalled the dry run")
        .unwrap();
    assert_eq!(dry.contended_runs, [held_hash.as_str()]);
    assert_eq!(dry.runs_scanned, 5);
    assert_eq!(dry.runs.unleased, 4, "every sibling was classified");
    let mut offered: Vec<_> = dry.items.iter().map(|i| i.id.as_str()).collect();
    offered.sort();
    assert_eq!(offered, ["s1-p", "s2-p", "s3-p", "s4-p"]);
    assert!(dry.items.iter().all(|i| i.run != held_hash));
    assert_eq!(dry.skipped.contended, ClassTotals::default());

    let audit = ReclaimAudit::new(env.client().await, DEFAULT_NAMESPACE, root.path(), OWNER)
        .unwrap()
        .with_probe(modelled_volume(root.path()))
        .with_lock_wait(LOCK_WAIT);
    let report = tokio::time::timeout(STALL_LIMIT, audit.dry_run(everything))
        .await
        .expect("a held run lock stalled the audit")
        .unwrap();
    assert!(!report.verified);
    let refused: Vec<_> = report
        .verification
        .checks
        .iter()
        .filter(|check| !check.holds)
        .map(|check| check.name.as_str())
        .collect();
    assert!(refused.contains(&"no_run_lock_contended"), "{refused:?}");

    let executed = tokio::time::timeout(STALL_LIMIT, gc.execute("contended", everything))
        .await
        .expect("a held run lock stalled the execution")
        .unwrap();
    assert_eq!(executed.outcome, GcOutcome::TargetUnreachable);
    assert_eq!(executed.error, None);
    assert_eq!(executed.contended_runs, [held_hash.as_str()]);
    assert_eq!(executed.files_removed, 4);
    for name in &names[1..] {
        assert!(
            !payload(root.path(), name, &format!("{name}-p")).exists(),
            "{name}"
        );
    }
    assert_eq!(fs::read(&held_file).unwrap(), vec![1u8; 10]);
    assert!(
        !writer.is_finished(),
        "the writer cannot finish while the lock is held"
    );
    // The receipt naming the contended run is durable: a replay returns it unchanged.
    let replay = gc.execute("contended", everything).await.unwrap();
    assert_eq!(replay, executed);

    // Contrasting case: once the holder releases, the waiting writer completes and the next
    // collection reclaims the held run's expired payload, keeping the new one.
    drop(lock);
    tokio::time::timeout(STALL_LIMIT, writer)
        .await
        .expect("the writer never took the released lock")
        .unwrap()
        .unwrap();
    assert_eq!(
        runs[0].usage().await.unwrap().charged_bytes,
        held_charged + 3
    );
    let released = gc.execute("released", everything).await.unwrap();
    assert!(released.contended_runs.is_empty());
    assert_eq!(
        released
            .items
            .iter()
            .map(|i| i.id.as_str())
            .collect::<Vec<_>>(),
        ["busy-p"]
    );
    assert!(!held_file.exists());
    assert_eq!(
        fs::read(payload(root.path(), "busy", "late")).unwrap(),
        [9u8; 3]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_lock_taken_after_selection_leaves_that_payload_and_removes_the_rest() {
    let env = TestEnv::start().await;
    let root = TempDir::new().unwrap();
    let inputs = TempDir::new().unwrap();
    let first = env.open(root.path(), "first", OWNER, 0).await;
    let second = env.open(root.path(), "second", OWNER, 0).await;
    put_consumed(&first, inputs.path(), "f", &[1; 12]).await;
    put_consumed(&second, inputs.path(), "s", &[2; 21]).await;
    let second_hash = run_hash("second");
    let second_charged = second.usage().await.unwrap().charged_bytes;

    // Ordered schedule: the competing holder takes the second run's lock immediately before
    // the execution's lock-held re-check of that run, and keeps it.
    let held: Arc<Mutex<Option<File>>> = Arc::default();
    let order: Arc<Mutex<Vec<String>>> = Arc::default();
    let armed = Arc::new(AtomicBool::new(true));
    let observer = {
        let (held, order, armed) = (held.clone(), order.clone(), armed.clone());
        let (root, second_hash) = (root.path().to_path_buf(), second_hash.clone());
        Arc::new(move |item: &GcItem| {
            order.lock().unwrap().push(item.id.clone());
            if item.run == second_hash && armed.swap(false, Ordering::SeqCst) {
                *held.lock().unwrap() = Some(hold_run_lock(&root, "second"));
            }
        })
    };
    let gc = env
        .gc(root.path())
        .await
        .with_lock_wait(LOCK_WAIT)
        .with_removal_observer(observer);
    let everything = GcPolicy {
        target_free_bytes: u64::MAX,
        idle_after_ms: u64::MAX,
    };
    let receipt = tokio::time::timeout(STALL_LIMIT, gc.execute("late-holder", everything))
        .await
        .expect("a run lock taken after selection stalled the execution")
        .unwrap();

    let mut reached = order.lock().unwrap().clone();
    reached.sort();
    assert_eq!(
        reached,
        ["f", "s"],
        "both selected payloads reached removal"
    );
    assert_eq!(receipt.error, None);
    assert_eq!(receipt.contended_runs, [second_hash.as_str()]);
    assert_eq!(
        receipt.skipped.contended,
        ClassTotals {
            count: 1,
            bytes: 21
        }
    );
    assert_eq!(receipt.skipped.changed, ClassTotals::default());
    assert_eq!(
        receipt
            .items
            .iter()
            .map(|i| i.id.as_str())
            .collect::<Vec<_>>(),
        ["f"]
    );
    assert_eq!((receipt.files_removed, receipt.bytes_reclaimed), (1, 12));
    assert!(!payload(root.path(), "first", "f").exists());
    assert_eq!(
        fs::read(payload(root.path(), "second", "s")).unwrap(),
        [2u8; 21]
    );
    assert!(
        held.lock().unwrap().is_some(),
        "the competing holder still has the lock"
    );
    // The contended payload is still accounted to its run, so a later collection retries it.
    held.lock().unwrap().take();
    assert_eq!(second.usage().await.unwrap().charged_bytes, second_charged);
    let retried = gc.execute("after-release", everything).await.unwrap();
    assert!(retried.contended_runs.is_empty());
    assert_eq!(
        retried
            .items
            .iter()
            .map(|i| i.id.as_str())
            .collect::<Vec<_>>(),
        ["s"]
    );
    assert!(!payload(root.path(), "second", "s").exists());
}
