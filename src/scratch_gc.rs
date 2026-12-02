//! Watermark-targeted garbage collection of consumed, expired run artifact payloads.
//!
//! A collection covers every run that the calling owner holds in one scratch root. Its only
//! candidates are payloads whose explicit consumption receipt has passed its retention
//! deadline (or whose removal an earlier reap already fenced). Unconsumed payloads, active
//! or idle, in-flight write reservations, consumed payloads inside their retention window,
//! runs of other owners, untracked files, run locks and directories are never removed.
//!
//! Selection is deterministic. Candidates are ordered by eligibility time, run hash and
//! artifact ID. The free-space deficit is the target (700 GB by default) minus the space
//! available on the root's volume, read once before selection. The shortest prefix of the
//! ordered candidates whose measured payload bytes cover the deficit is selected; nothing is
//! selected when the target is already met. A dry run reports exactly that selection and
//! changes nothing. An execution re-checks every selected payload under its run lock,
//! removes it through the same fenced path as an explicit reap, stops at the first error,
//! and stores a structured reclamation receipt in Membus under its operation ID.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use membus::{Ack, Client, ExpectedVersion};
use serde::{Deserialize, Serialize};

use crate::disk_telemetry::{
    watermark, ClassTotals, DEFAULT_IDLE_AFTER_MS, DEFAULT_WARN_FREE_BYTES,
};
use crate::run_artifacts::{
    bind_root, decode, map_membus_err, now_ms, run_binding, scan_all, ArtifactRun, ExpiredPayload,
    Reclaimed, RUN_PREFIX,
};
use crate::{digest, identifier, json, Error, Result};

/// Receipt schema version.
pub const GC_RECEIPT_FORMAT: u32 = 1;

/// Key prefix of stored reclamation receipts.
pub const GC_RECEIPT_PREFIX: &str = "scratch-gc/v1/";

const BYTES_PER_GB: u64 = 1_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GcMode {
    /// Report the selection. No record is written and no file is unlinked.
    DryRun,
    /// Remove the selection and store the receipt.
    Execute,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GcOutcome {
    /// Available space already met the target, so nothing was selected.
    TargetAlreadyMet,
    /// The reclaimed (or, for a dry run, selected) bytes cover the deficit.
    TargetReached,
    /// Every eligible payload together does not cover the deficit.
    TargetUnreachable,
    /// The execution stopped at its first error. Completed removals stay durable.
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GcPolicy {
    /// Free space to reach on the scratch root's volume, in bytes.
    pub target_free_bytes: u64,
    /// Unconsumed payloads without a write for this long are reported as idle. Both active
    /// and idle payloads are always retained; the interval only labels them.
    pub idle_after_ms: u64,
}

impl Default for GcPolicy {
    fn default() -> Self {
        Self {
            target_free_bytes: DEFAULT_WARN_FREE_BYTES,
            idle_after_ms: DEFAULT_IDLE_AFTER_MS,
        }
    }
}

/// Space on the volume holding the scratch root.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeSpace {
    pub available_bytes: u64,
    pub total_bytes: u64,
}

/// Reads the space of the volume holding a path.
pub type FreeSpaceProbe = Arc<dyn Fn(&Path) -> Result<VolumeSpace> + Send + Sync>;

/// Probe the real volume through the operating system.
pub fn volume_probe() -> FreeSpaceProbe {
    Arc::new(|path| {
        let advisory = watermark(path, 0)?;
        Ok(VolumeSpace {
            available_bytes: advisory.available_bytes,
            total_bytes: advisory.total_bytes,
        })
    })
}

/// One selected payload. In a dry run it would be removed; in an execution it was removed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcItem {
    /// Run hash, which is also the run's directory name under the scratch root.
    pub run: String,
    pub id: String,
    /// The explicit consumption receipt that makes the payload eligible.
    pub evidence: String,
    pub eligible_at_ms: u64,
    /// Logical bytes charged to the run budget.
    pub logical_bytes: u64,
    /// Exact length of the payload file, or `None` when it was already absent.
    pub file_bytes: Option<u64>,
}

/// Scratchpads left in place, as counts and logical bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcSkips {
    /// In-flight write reservations and unconsumed payloads written within the idle interval.
    pub active: ClassTotals,
    /// Unconsumed payloads with no write within the idle interval.
    pub idle_unfinished: ClassTotals,
    /// Consumed payloads still inside their retention window.
    pub unexpired: ClassTotals,
    /// Eligible payloads not needed to reach the target.
    pub beyond_target: ClassTotals,
    /// Selected payloads whose record changed before the lock-held re-check.
    pub changed: ClassTotals,
    /// Runs in this scratch root that belong to another owner. They are never opened.
    pub foreign_runs: u64,
}

/// Structured reclamation receipt. Execution receipts are stored in Membus.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcReceipt {
    pub format: u32,
    pub mode: GcMode,
    /// Operation ID of an execution. Dry runs have none.
    pub op_id: Option<String>,
    pub namespace: String,
    pub owner: String,
    pub root_binding: String,
    pub policy: GcPolicy,
    pub outcome: GcOutcome,
    pub error: Option<String>,
    pub runs_scanned: u64,
    pub pre_available_bytes: u64,
    pub total_bytes: u64,
    /// Target minus the space available before selection, or zero.
    pub deficit_bytes: u64,
    /// Selected payloads in removal order.
    pub items: Vec<GcItem>,
    /// Payload files unlinked (projected for a dry run).
    pub files_removed: u64,
    /// Exact bytes of the unlinked payload files (projected for a dry run).
    pub bytes_reclaimed: u64,
    /// Logical bytes returned to run budgets (projected for a dry run).
    pub budget_released_bytes: u64,
    /// Selected payloads whose file was already absent.
    pub missing_payloads: u64,
    pub skipped: GcSkips,
    /// Space available before selection plus the reclaimed bytes.
    pub projected_available_bytes: u64,
    /// Space measured after the collection, when the volume could be read.
    pub post_available_bytes: Option<u64>,
    /// `post_available_bytes` in whole decimal gigabytes, rounded down.
    pub post_free_gb: Option<u64>,
    /// True when the measured post-collection space meets the target.
    pub target_met: bool,
    pub started_at_ms: u64,
    pub finished_at_ms: u64,
}

impl GcReceipt {
    /// Number of payloads that a dry run or execution kept because they are still live.
    pub fn skipped_live(&self) -> u64 {
        self.skipped.active.count + self.skipped.idle_unfinished.count
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GcRequest {
    namespace: String,
    root_binding: String,
    owner: String,
    op_id: String,
    policy: GcPolicy,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum GcState {
    /// Written before anything is removed. A replay adopts it and runs again.
    Started {
        started_at_ms: u64,
    },
    Finished(Box<GcReceipt>),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GcRecord {
    request: GcRequest,
    state: GcState,
}

struct Candidate {
    run: String,
    payload: ExpiredPayload,
}

impl Candidate {
    fn item(&self, file_bytes: Option<u64>) -> GcItem {
        GcItem {
            run: self.run.clone(),
            id: self.payload.id.clone(),
            evidence: format!("consumption:{}", self.payload.reference),
            eligible_at_ms: self.payload.eligible_at_ms,
            logical_bytes: self.payload.logical_bytes,
            file_bytes,
        }
    }
}

/// Garbage collector for one owner's runs in one scratch root.
pub struct ScratchGc {
    client: Client,
    namespace: String,
    root: PathBuf,
    root_binding: String,
    owner: String,
    probe: FreeSpaceProbe,
}

impl ScratchGc {
    pub fn new(client: Client, namespace: &str, root: &Path, owner: &str) -> Result<Self> {
        identifier(owner)?;
        let (root, root_binding) = bind_root(root)?;
        Ok(Self {
            client,
            namespace: namespace.into(),
            root,
            root_binding,
            owner: owner.into(),
            probe: volume_probe(),
        })
    }

    /// Replace the volume probe, for example to model a volume in tests.
    pub fn with_probe(mut self, probe: FreeSpaceProbe) -> Self {
        self.probe = probe;
        self
    }

    /// Report what an execution with the same policy would remove. Changes nothing.
    pub async fn dry_run(&self, policy: GcPolicy) -> Result<GcReceipt> {
        let mut receipt = self.begin(GcMode::DryRun, None, policy)?;
        self.collect(&mut receipt).await?;
        self.finish(&mut receipt)?;
        Ok(receipt)
    }

    /// Remove the selection and store the receipt under `op_id`. A replay with the same
    /// request returns the stored receipt and removes nothing more; a different request
    /// under the same ID is refused. A failed execution returns and stores a receipt with
    /// [`GcOutcome::Failed`] that lists every removal completed before the error.
    pub async fn execute(&self, op_id: &str, policy: GcPolicy) -> Result<GcReceipt> {
        identifier(op_id)?;
        let request = GcRequest {
            namespace: self.namespace.clone(),
            root_binding: self.root_binding.clone(),
            owner: self.owner.clone(),
            op_id: op_id.into(),
            policy,
        };
        let key = self.receipt_key(op_id)?;
        let mut receipt = self.begin(GcMode::Execute, Some(op_id), policy)?;
        let version = match self.client.get(&self.namespace, &key).await {
            Ok(Some(row)) => {
                let (version, record): (_, GcRecord) = decode(&row)?;
                if record.request != request {
                    return Err(Error::OperationMismatch);
                }
                match record.state {
                    GcState::Finished(stored) => return Ok(*stored),
                    GcState::Started { .. } => version,
                }
            }
            Ok(None) => {
                let started = GcRecord {
                    request: request.clone(),
                    state: GcState::Started {
                        started_at_ms: receipt.started_at_ms,
                    },
                };
                self.store(&key, ExpectedVersion::Absent, &started).await?
            }
            Err(err) => return Err(map_membus_err(err)),
        };
        if let Err(err) = self.collect(&mut receipt).await {
            receipt.outcome = GcOutcome::Failed;
            receipt.error = Some(err.to_string());
        }
        if let Err(err) = self.finish(&mut receipt) {
            receipt.outcome = GcOutcome::Failed;
            receipt.error.get_or_insert(err.to_string());
        }
        let finished = GcRecord {
            request,
            state: GcState::Finished(Box::new(receipt.clone())),
        };
        self.store(&key, ExpectedVersion::Version(version), &finished)
            .await?;
        Ok(receipt)
    }

    fn begin(&self, mode: GcMode, op_id: Option<&str>, policy: GcPolicy) -> Result<GcReceipt> {
        let started_at_ms = now_ms()?;
        Ok(GcReceipt {
            format: GC_RECEIPT_FORMAT,
            mode,
            op_id: op_id.map(Into::into),
            namespace: self.namespace.clone(),
            owner: self.owner.clone(),
            root_binding: self.root_binding.clone(),
            policy,
            outcome: GcOutcome::TargetAlreadyMet,
            error: None,
            runs_scanned: 0,
            pre_available_bytes: 0,
            total_bytes: 0,
            deficit_bytes: 0,
            items: Vec::new(),
            files_removed: 0,
            bytes_reclaimed: 0,
            budget_released_bytes: 0,
            missing_payloads: 0,
            skipped: GcSkips::default(),
            projected_available_bytes: 0,
            post_available_bytes: None,
            post_free_gb: None,
            target_met: false,
            started_at_ms,
            finished_at_ms: started_at_ms,
        })
    }

    /// Survey, select and (for an execution) remove. Progress stays in `receipt` on error.
    async fn collect(&self, receipt: &mut GcReceipt) -> Result<()> {
        let space = (self.probe)(&self.root)?;
        receipt.pre_available_bytes = space.available_bytes;
        receipt.total_bytes = space.total_bytes;
        receipt.projected_available_bytes = space.available_bytes;
        receipt.deficit_bytes = receipt
            .policy
            .target_free_bytes
            .saturating_sub(space.available_bytes);
        let mut candidates = self.survey(receipt).await?;
        candidates.sort_by(|a, b| {
            (a.payload.eligible_at_ms, &a.run, &a.payload.id).cmp(&(
                b.payload.eligible_at_ms,
                &b.run,
                &b.payload.id,
            ))
        });
        let sizes: Vec<u64> = candidates
            .iter()
            .map(|c| c.payload.file_bytes.unwrap_or(0))
            .collect();
        let selected = select(&sizes, receipt.deficit_bytes);
        for skipped in &candidates[selected..] {
            receipt
                .skipped
                .beyond_target
                .add(skipped.payload.logical_bytes)?;
        }
        candidates.truncate(selected);
        for candidate in candidates {
            let file_bytes = match receipt.mode {
                GcMode::DryRun => candidate.payload.file_bytes,
                GcMode::Execute => {
                    let run = ArtifactRun::bound(
                        self.client.clone(),
                        &self.namespace,
                        &self.root,
                        self.root_binding.clone(),
                        &candidate.run,
                        &self.owner,
                    );
                    match run.reclaim_expired(&candidate.payload).await? {
                        Reclaimed::Removed { file_bytes } => file_bytes,
                        Reclaimed::Changed => {
                            receipt
                                .skipped
                                .changed
                                .add(candidate.payload.logical_bytes)?;
                            continue;
                        }
                    }
                }
            };
            record_removal(receipt, candidate.item(file_bytes))?;
        }
        receipt.outcome = if receipt.deficit_bytes == 0 {
            GcOutcome::TargetAlreadyMet
        } else if receipt.bytes_reclaimed >= receipt.deficit_bytes {
            GcOutcome::TargetReached
        } else {
            GcOutcome::TargetUnreachable
        };
        Ok(())
    }

    /// Classify every run of this owner in this root. Fails closed before any removal.
    async fn survey(&self, receipt: &mut GcReceipt) -> Result<Vec<Candidate>> {
        let now = now_ms()?;
        let mut candidates = Vec::new();
        let rows = scan_all(&self.client, &self.namespace, RUN_PREFIX.as_bytes()).await?;
        for row in rows {
            let run_hash = row
                .key
                .strip_prefix(RUN_PREFIX.as_bytes())
                .and_then(|hash| std::str::from_utf8(hash).ok())
                .filter(|hash| is_run_hash(hash))
                .ok_or(Error::Corrupt)?
                .to_string();
            let (owner, root_binding) = run_binding(&row)?;
            if root_binding != self.root_binding {
                continue;
            }
            if owner != self.owner {
                receipt.skipped.foreign_runs += 1;
                continue;
            }
            receipt.runs_scanned += 1;
            let run = ArtifactRun::bound(
                self.client.clone(),
                &self.namespace,
                &self.root,
                self.root_binding.clone(),
                &run_hash,
                &self.owner,
            );
            let survey = run.survey(receipt.policy.idle_after_ms, now).await?;
            merge(&mut receipt.skipped.active, survey.active)?;
            merge(&mut receipt.skipped.idle_unfinished, survey.idle_unfinished)?;
            merge(&mut receipt.skipped.unexpired, survey.unexpired)?;
            candidates.extend(survey.expired.into_iter().map(|payload| Candidate {
                run: run_hash.clone(),
                payload,
            }));
        }
        Ok(candidates)
    }

    /// Measure the volume after the collection and stamp the receipt.
    fn finish(&self, receipt: &mut GcReceipt) -> Result<()> {
        receipt.projected_available_bytes = receipt
            .pre_available_bytes
            .saturating_add(receipt.bytes_reclaimed);
        receipt.finished_at_ms = now_ms()?.max(receipt.started_at_ms);
        let space = (self.probe)(&self.root)?;
        receipt.post_available_bytes = Some(space.available_bytes);
        receipt.post_free_gb = Some(space.available_bytes / BYTES_PER_GB);
        receipt.target_met = space.available_bytes >= receipt.policy.target_free_bytes;
        Ok(())
    }

    fn receipt_key(&self, op_id: &str) -> Result<Vec<u8>> {
        let scope = json(&(&self.namespace, &self.root_binding, &self.owner, op_id))?;
        Ok(format!("{GC_RECEIPT_PREFIX}{}", digest(&scope)).into_bytes())
    }

    async fn store(&self, key: &[u8], expected: ExpectedVersion, record: &GcRecord) -> Result<u64> {
        let commit = self
            .client
            .cas(&self.namespace, key, &json(record)?, Ack::Flush, expected)
            .await
            .map_err(map_membus_err)?;
        commit.versions.first().copied().ok_or(Error::Corrupt)
    }
}

/// Length of the shortest prefix of `sizes` whose sum reaches `deficit`, or all of them.
/// Nothing is selected when there is no deficit.
pub fn select(sizes: &[u64], deficit: u64) -> usize {
    let mut covered = 0u64;
    for (index, size) in sizes.iter().enumerate() {
        if covered >= deficit {
            return index;
        }
        covered = covered.saturating_add(*size);
    }
    sizes.len()
}

fn record_removal(receipt: &mut GcReceipt, item: GcItem) -> Result<()> {
    let add = |total: &mut u64, bytes: u64| -> Result<()> {
        *total = total.checked_add(bytes).ok_or(Error::Corrupt)?;
        Ok(())
    };
    match item.file_bytes {
        Some(bytes) => {
            receipt.files_removed += 1;
            add(&mut receipt.bytes_reclaimed, bytes)?;
        }
        None => receipt.missing_payloads += 1,
    }
    add(&mut receipt.budget_released_bytes, item.logical_bytes)?;
    receipt.items.push(item);
    Ok(())
}

fn merge(total: &mut ClassTotals, more: ClassTotals) -> Result<()> {
    total.count = total.count.checked_add(more.count).ok_or(Error::Corrupt)?;
    total.bytes = total.bytes.checked_add(more.bytes).ok_or(Error::Corrupt)?;
    Ok(())
}

fn is_run_hash(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selection_takes_the_shortest_covering_prefix() {
        assert_eq!(select(&[10, 20, 30], 0), 0);
        assert_eq!(select(&[10, 20, 30], 1), 1);
        assert_eq!(select(&[10, 20, 30], 10), 1);
        assert_eq!(select(&[10, 20, 30], 11), 2);
        assert_eq!(select(&[10, 20, 30], 60), 3);
        assert_eq!(select(&[10, 20, 30], u64::MAX), 3);
        // An absent payload frees nothing, so it never ends the prefix by itself.
        assert_eq!(select(&[0, 0, 5], 1), 3);
        assert_eq!(select(&[u64::MAX, 1], u64::MAX), 1);
        assert_eq!(select(&[], 5), 0);
    }

    #[test]
    fn default_policy_targets_seven_hundred_decimal_gigabytes() {
        let policy = GcPolicy::default();
        assert_eq!(policy.target_free_bytes, 700 * BYTES_PER_GB);
        assert_eq!(policy.idle_after_ms, DEFAULT_IDLE_AFTER_MS);
    }

    #[test]
    fn run_hashes_are_exact_lowercase_sha256_hex() {
        assert!(is_run_hash(&digest(b"run")));
        assert!(!is_run_hash(&digest(b"run").to_uppercase()));
        assert!(!is_run_hash("../escape"));
        assert!(!is_run_hash(&digest(b"run")[1..]));
    }

    #[test]
    fn removals_count_files_bytes_and_missing_payloads() {
        let gc_item = |file_bytes| GcItem {
            run: "r".into(),
            id: "a".into(),
            evidence: "consumption:x".into(),
            eligible_at_ms: 1,
            logical_bytes: 4,
            file_bytes,
        };
        let mut receipt = GcReceipt {
            format: GC_RECEIPT_FORMAT,
            mode: GcMode::Execute,
            op_id: None,
            namespace: String::new(),
            owner: String::new(),
            root_binding: String::new(),
            policy: GcPolicy::default(),
            outcome: GcOutcome::TargetAlreadyMet,
            error: None,
            runs_scanned: 0,
            pre_available_bytes: 0,
            total_bytes: 0,
            deficit_bytes: 0,
            items: Vec::new(),
            files_removed: 0,
            bytes_reclaimed: 0,
            budget_released_bytes: 0,
            missing_payloads: 0,
            skipped: GcSkips::default(),
            projected_available_bytes: 0,
            post_available_bytes: None,
            post_free_gb: None,
            target_met: false,
            started_at_ms: 0,
            finished_at_ms: 0,
        };
        record_removal(&mut receipt, gc_item(Some(4))).unwrap();
        record_removal(&mut receipt, gc_item(None)).unwrap();
        assert_eq!(
            (
                receipt.files_removed,
                receipt.bytes_reclaimed,
                receipt.budget_released_bytes,
                receipt.missing_payloads,
                receipt.items.len()
            ),
            (1, 4, 8, 1, 2)
        );
        receipt.bytes_reclaimed = u64::MAX;
        assert_eq!(
            record_removal(&mut receipt, gc_item(Some(1))),
            Err(Error::Corrupt)
        );
    }
}
