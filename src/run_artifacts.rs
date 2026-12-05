//! Managed local run output with durable admission and consumption receipts in Membus.
//!
//! Give the store a private local directory and use one Membus authority for that directory.
//! Publish through this API so admission precedes any file write. Run a reap on a regular
//! cadence for each managed run. Reaping unlinks eligible payloads in place.
//!
//! A run may be leased to one or more session holders of the same owner. A lease binds the
//! run to the session until that session records an explicit closure witness; idleness,
//! process exit or an absent holder never end it. Garbage collection never touches a run
//! that any open (active or idle) or unknown session leases.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use membus::{
    Ack, Client, ExpectedVersion, MembusError, MutationOp, ScanOptions, StoredRecord, VersionGuard,
    WriteMutation,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::disk_telemetry::{
    watermark, ClassTotals, Footprint, ReclaimCandidate, ReclaimPlan, RetentionClass,
    WatermarkAdvisory,
};
use crate::v2_resident::ScratchpadsV2;
use crate::{digest, identifier, json, Capacity, Error, Holder, Result, Token};

const LOCK_FILE: &str = ".lock";
/// Pause between attempts to take a contended run lock.
const LOCK_RETRY: Duration = Duration::from_millis(10);
/// Key prefix of every run record in a namespace. The suffix is the run hash.
pub(crate) const RUN_PREFIX: &str = "artifact-run/v1/";
/// Key prefix of run leases. The suffix is the run hash, then the session token digest.
pub(crate) const LEASE_PREFIX: &str = "run-lease/v1/";
/// Key prefix of artifact records. The suffix is the run hash, then the artifact ID digest.
pub(crate) const ARTIFACT_PREFIX: &str = "run-artifact/v1/";

/// Why a payload may be reclaimed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReclaimCategory {
    /// A consumer explicitly acknowledged the payload and its retention deadline has passed.
    #[default]
    ConsumedExpired,
    /// Every session that leases the run carries an explicit closure witness, nothing was
    /// written after the last closure, and the run's retention has passed since it.
    Orphaned,
}

/// How garbage collection treats a whole run, decided from its leases under the run lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStanding {
    /// No session leases the run. Only expired consumptions are candidates.
    Unleased,
    /// An open (active or idle) or unknown session leases the run. Nothing is a candidate.
    LiveSession,
    /// Every leased session is closed, but the run was written after the last closure or its
    /// retention has not yet passed. Only expired consumptions are candidates.
    ClosedPending,
    /// Every leased session is closed and the run qualifies as an orphan.
    Orphaned,
}

/// A run's binding to one session holder. It ends only by that session's explicit closure.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunLease {
    pub session: Token,
    pub leased_at_ms: u64,
}

/// A reclaimable payload observed under its run lock.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ReclaimablePayload {
    pub id: String,
    pub category: ReclaimCategory,
    /// Logical bytes charged to the run budget. Zero for a residue whose budget is released.
    pub logical_bytes: u64,
    /// The explicit receipt or closure digest that makes the payload eligible.
    pub evidence: String,
    pub eligible_at_ms: u64,
    /// Exact length of the regular payload file, or `None` when it is already absent.
    pub file_bytes: Option<u64>,
}

/// Read-only classification of one run for garbage collection.
#[derive(Debug)]
pub(crate) struct RunSurvey {
    pub standing: RunStanding,
    /// Sessions that lease the run, in key order.
    pub leases: Vec<Token>,
    /// Latest write of any record that is not a tombstone.
    pub last_write_ms: Option<u64>,
    pub candidates: Vec<ReclaimablePayload>,
    /// In-flight write reservations and unconsumed payloads written within the idle interval.
    pub active: ClassTotals,
    /// Unconsumed payloads with no write within the idle interval. Always retained.
    pub idle_unfinished: ClassTotals,
    /// Consumed payloads still inside their retention window.
    pub unexpired: ClassTotals,
    /// Every payload of a run leased by a live session, whatever its state.
    pub live_session: ClassTotals,
}

/// Result of one lock-held reclamation attempt.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Reclaimed {
    /// The payload was fenced, unlinked and tombstoned. `None` when no file remained.
    Removed { file_bytes: Option<u64> },
    /// The run or record no longer carries the surveyed evidence, so nothing was touched.
    Changed,
    /// Another holder kept the run lock for the whole wait, so nothing was touched.
    Contended,
}

/// Lease-derived state of a run, read under its lock.
enum Leases {
    None,
    Live,
    /// Latest closure write time and a digest of every (session, closure witness) pair.
    Closed {
        closed_at_ms: u64,
        evidence: String,
    },
}

/// Regular files observed in the run directory, compared with the run's artifact records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryFootprint {
    /// Every regular file, including the run lock and untracked files.
    pub file_count: u64,
    pub file_bytes: u64,
    /// Entries that no live artifact record names. Reported, never removed.
    pub untracked_entries: u64,
    pub untracked_bytes: u64,
    /// Ready or consumed artifacts whose payload file is absent.
    pub missing_payloads: u64,
}

/// Read-only footprint of one run (loop), classified by retention.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunTelemetry {
    pub usage: RunUsage,
    /// Logical payload bytes of live artifact records by retention class.
    pub footprint: Footprint,
    pub directory: DirectoryFootprint,
    /// Removed artifacts kept as consumption receipts. They hold no payload bytes.
    pub tombstones: u64,
    pub watermark: WatermarkAdvisory,
    pub observed_at_ms: u64,
}

struct ScannedArtifact {
    written_at_ms: u64,
    record: ArtifactRecord,
}

impl ArtifactRecord {
    /// `None` for tombstones. Unconsumed payloads are unfinished and are always retained.
    fn class(&self, written_at_ms: u64, now: u64, idle_after_ms: u64) -> Option<RetentionClass> {
        match &self.state {
            ArtifactState::Writing | ArtifactState::Removing(None) => Some(RetentionClass::Active),
            ArtifactState::Ready(_) => Some(RetentionClass::unfinished(
                written_at_ms,
                now,
                idle_after_ms,
            )),
            ArtifactState::Consumed(..) | ArtifactState::Removing(Some(_)) => {
                Some(RetentionClass::OwnerCompleted)
            }
            ArtifactState::Removed(_) | ArtifactState::Orphaned(_) => None,
        }
    }

    fn tombstone(&self) -> bool {
        matches!(
            self.state,
            ArtifactState::Removed(_) | ArtifactState::Orphaned(_)
        )
    }

    fn consumption(&self) -> Option<&Consumption> {
        match &self.state {
            ArtifactState::Consumed(_, receipt) | ArtifactState::Removing(Some(receipt)) => {
                Some(receipt)
            }
            _ => None,
        }
    }

    fn payload_expected(&self) -> bool {
        matches!(
            self.state,
            ArtifactState::Ready(_) | ArtifactState::Consumed(..)
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunPolicy {
    /// Maximum aggregate logical payload bytes, including unfinished reservations.
    pub disk_budget_bytes: u64,
    /// Maximum number of distinct published artifact IDs, including deletion receipts.
    pub artifact_limit: u64,
    /// Time from the first acknowledged consumption to eligibility for deletion.
    pub retention_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunUsage {
    pub policy: RunPolicy,
    pub charged_bytes: u64,
    pub artifact_count: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Consumption {
    pub reference: String,
    pub consumed_at_ms: u64,
    pub expires_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Artifact {
    pub id: String,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Default, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReapResult {
    pub expired: u64,
    pub abandoned: u64,
    /// Logical bytes released from the run's budget, including abandoned reservations.
    pub released_bytes: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunRecord {
    owner: String,
    root_binding: String,
    usage: RunUsage,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ArtifactRecord {
    id: String,
    bytes: u64,
    state: ArtifactState,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum ArtifactState {
    Writing,
    Ready(String),
    Consumed(String, Consumption),
    Removing(Option<Consumption>),
    Removed(Consumption),
    /// Reclaimed from an orphaned run. Written, with the budget release, before the unlink.
    Orphaned(OrphanReceipt),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OrphanReceipt {
    /// Digest of every leased session and its explicit closure witness.
    evidence: String,
    reclaimed_at_ms: u64,
    /// The consumption receipt the payload carried, kept so a consumer's replay still matches.
    consumption: Option<Consumption>,
}

/// One run in a private, locally mounted artifact root. The root must already exist.
///
/// The per-run lock is shared by local callers and must remain in place. The run ID,
/// owner, root and policy remain bound for the life of the run. Artifact IDs are exact
/// strings and never act as filesystem paths.
pub struct ArtifactRun {
    client: Client,
    namespace: String,
    run_key: Vec<u8>,
    artifact_prefix: String,
    lease_prefix: String,
    directory: PathBuf,
    root_binding: String,
    owner: String,
}

impl ArtifactRun {
    pub fn new(
        client: Client,
        namespace: &str,
        root: &Path,
        run_id: &str,
        owner: &str,
    ) -> Result<Self> {
        identifier(run_id)?;
        identifier(owner)?;
        let (root, root_binding) = bind_root(root)?;
        let run_hash = digest(&json(&(namespace, run_id))?);
        Ok(Self::bound(
            client,
            namespace,
            &root,
            root_binding,
            &run_hash,
            owner,
        ))
    }

    /// Address an existing run by its hash under an already canonical, validated root.
    pub(crate) fn bound(
        client: Client,
        namespace: &str,
        root: &Path,
        root_binding: String,
        run_hash: &str,
        owner: &str,
    ) -> Self {
        Self {
            client,
            namespace: namespace.into(),
            run_key: format!("{RUN_PREFIX}{run_hash}").into_bytes(),
            artifact_prefix: format!("{ARTIFACT_PREFIX}{run_hash}/"),
            lease_prefix: format!("{LEASE_PREFIX}{run_hash}/"),
            directory: root.join(run_hash),
            root_binding,
            owner: owner.into(),
        }
    }

    /// Provision an immutable budget. An exact retry returns the current usage.
    pub async fn init(&self, policy: RunPolicy) -> Result<RunUsage> {
        if policy.disk_budget_bytes == 0 || policy.artifact_limit == 0 {
            return Err(Error::Invalid("run budgets must be positive".into()));
        }
        let mut lock = self.lock(true).await?;
        let record = match self.load::<RunRecord>(&self.run_key).await? {
            Some((_, record)) => {
                self.validate_run(&record)?;
                if record.usage.policy != policy {
                    return Err(Error::OperationMismatch);
                }
                record
            }
            None => {
                // A prior initialized directory belongs to its original resident.
                if lock.metadata().map_err(io_error)?.len() != 0 {
                    return Err(Error::Conflict);
                }
                expiration(now_ms()?, policy.retention_ms)?;
                let record = RunRecord {
                    owner: self.owner.clone(),
                    root_binding: self.root_binding.clone(),
                    usage: RunUsage {
                        policy,
                        charged_bytes: 0,
                        artifact_count: 0,
                    },
                };
                self.store(&self.run_key, ExpectedVersion::Absent, &record)
                    .await?;
                record
            }
        };
        if lock.metadata().map_err(io_error)?.len() == 0 {
            lock.write_all(b"initialized").map_err(io_error)?;
            lock.sync_all().map_err(io_error)?;
        }
        Ok(record.usage)
    }

    pub async fn usage(&self) -> Result<RunUsage> {
        Ok(self.run().await?.1.usage)
    }

    /// Reserve quota before streaming the declared number of bytes from a regular file.
    /// The source must be immutable for the duration of the call. An exact retry of a
    /// published ID returns its original identity without charging the run again.
    pub async fn publish(&self, id: &str, source: File) -> Result<Artifact> {
        let key = self.artifact_key(id)?;
        let metadata = source.metadata().map_err(io_error)?;
        if !metadata.is_file() {
            return Err(Error::Invalid(
                "artifact source must be a regular file".into(),
            ));
        }
        let bytes = metadata.len();
        let lock = self.lock(false).await?;
        let (mut run_version, mut run) = self.run().await?;
        let path = self.payload(id);
        if let Some((version, record)) = self.load_artifact(id).await? {
            match &record.state {
                ArtifactState::Ready(sha) | ArtifactState::Consumed(sha, _) => {
                    if record.bytes != bytes {
                        return Err(Error::OperationMismatch);
                    }
                    let sha = sha.clone();
                    let (_, actual) = blocking(lock, move || {
                        let actual = fingerprint(source, bytes)?;
                        if sha != actual {
                            return Err(Error::OperationMismatch);
                        }
                        plain_path(&path, false)?;
                        if fingerprint(File::open(path).map_err(io_error)?, bytes)? != sha {
                            return Err(Error::Corrupt);
                        }
                        Ok(actual)
                    })
                    .await?;
                    return Ok(Artifact {
                        id: id.into(),
                        bytes,
                        sha256: actual,
                    });
                }
                ArtifactState::Writing | ArtifactState::Removing(None) => {
                    (run_version, _) = self
                        .remove(&mut run, run_version, version, record, None)
                        .await?;
                }
                _ => return Err(Error::DocumentGone),
            }
        }
        ensure_absent(&path)?;
        run.usage.charged_bytes = run
            .usage
            .charged_bytes
            .checked_add(bytes)
            .filter(|&total| total <= run.usage.policy.disk_budget_bytes)
            .ok_or(Error::Capacity)?;
        if run.usage.artifact_count >= run.usage.policy.artifact_limit {
            return Err(Error::Capacity);
        }
        run.usage.artifact_count += 1;
        let mut record = ArtifactRecord {
            id: id.into(),
            bytes,
            state: ArtifactState::Writing,
        };
        let (_, version) = self
            .update_pair(
                run_version,
                &run,
                &key,
                ExpectedVersion::Absent,
                Some(&record),
            )
            .await?;
        let (lock, sha256) = blocking(lock, move || write_payload(&path, source, bytes)).await?;
        let _lock = lock;
        record.state = ArtifactState::Ready(sha256.clone());
        self.store(&key, ExpectedVersion::Version(version), &record)
            .await?;
        Ok(Artifact {
            id: id.into(),
            bytes,
            sha256,
        })
    }

    /// Stream an available artifact to the consumer after verifying its stored fingerprint.
    /// Successful delivery is separate from the consumer's explicit acknowledgement.
    pub async fn copy_to<W: Write + Send + 'static>(&self, id: &str, mut output: W) -> Result<()> {
        let lock = self.lock(false).await?;
        self.run().await?;
        let (_, record) = self.load_artifact(id).await?.ok_or(Error::NotFound)?;
        let sha = match record.state {
            ArtifactState::Ready(sha) => sha,
            ArtifactState::Consumed(sha, receipt) if !expired(&receipt, now_ms()?) => sha,
            ArtifactState::Writing => return Err(Error::ReconciliationRequired),
            _ => return Err(Error::DocumentGone),
        };
        let path = self.payload(id);
        blocking(lock, move || {
            plain_path(&path, false)?;
            let mut file = File::open(path).map_err(io_error)?;
            if transfer(&mut file, io::sink(), record.bytes)? != sha {
                return Err(Error::Corrupt);
            }
            file.rewind().map_err(io_error)?;
            if io::copy(&mut file.take(record.bytes), &mut output).map_err(io_error)?
                != record.bytes
            {
                return Err(Error::Corrupt);
            }
            output.flush().map_err(io_error)
        })
        .await?;
        Ok(())
    }

    /// Acknowledge exact consumption. Replay of the same receipt preserves the first deadline.
    pub async fn consume(&self, id: &str, reference: &str) -> Result<Consumption> {
        identifier(reference)?;
        let key = self.artifact_key(id)?;
        let _lock = self.lock(false).await?;
        let (_, run) = self.run().await?;
        let (version, mut record) = self.load_artifact(id).await?.ok_or(Error::NotFound)?;
        let sha = match record.state {
            ArtifactState::Ready(sha) => sha,
            ArtifactState::Consumed(_, receipt)
            | ArtifactState::Removing(Some(receipt))
            | ArtifactState::Removed(receipt) => {
                return if receipt.reference == reference {
                    Ok(receipt)
                } else {
                    Err(Error::OperationMismatch)
                };
            }
            ArtifactState::Orphaned(orphan) => {
                return match orphan.consumption {
                    Some(receipt) if receipt.reference == reference => Ok(receipt),
                    _ => Err(Error::DocumentGone),
                };
            }
            _ => return Err(Error::ReconciliationRequired),
        };
        let consumed_at_ms = now_ms()?;
        let expires_at_ms = expiration(consumed_at_ms, run.usage.policy.retention_ms)?;
        let receipt = Consumption {
            reference: reference.into(),
            consumed_at_ms,
            expires_at_ms,
        };
        record.state = ArtifactState::Consumed(sha, receipt.clone());
        self.store(&key, ExpectedVersion::Version(version), &record)
            .await?;
        Ok(receipt)
    }

    /// Delete expired payloads and recover abandoned writes for the exact run.
    /// Failed removals stay charged and are retried by the next call.
    pub async fn reap(&self) -> Result<ReapResult> {
        let _lock = self.lock(false).await?;
        let (mut run_version, mut run) = self.run().await?;
        let cutoff = now_ms()?;
        let mut result = ReapResult::default();
        let mut options = ScanOptions::default();
        loop {
            let page = self
                .client
                .scan_prefix(
                    &self.namespace,
                    self.artifact_prefix.as_bytes(),
                    options.clone(),
                    None,
                )
                .await
                .map_err(map_membus_err)?;
            for row in page.records {
                let (version, record): (_, ArtifactRecord) = decode(&row)?;
                if row.key != self.artifact_key(&record.id)? {
                    return Err(Error::Corrupt);
                }
                let receipt = match &record.state {
                    ArtifactState::Writing | ArtifactState::Removing(None) => None,
                    ArtifactState::Consumed(_, receipt) if expired(receipt, cutoff) => {
                        Some(receipt.clone())
                    }
                    ArtifactState::Removing(Some(receipt)) => Some(receipt.clone()),
                    ArtifactState::Removed(_) | ArtifactState::Orphaned(_) => {
                        // Retry the unlink if filesystem recovery restored the directory entry,
                        // or if an orphan reclamation stopped between its record and unlink.
                        unlink(&self.payload(&record.id))?;
                        continue;
                    }
                    _ => continue,
                };
                let bytes = record.bytes;
                let abandoned = receipt.is_none();
                (run_version, _) = self
                    .remove(&mut run, run_version, version, record, receipt)
                    .await?;
                result.abandoned += u64::from(abandoned);
                result.expired += u64::from(!abandoned);
                result.released_bytes += bytes;
            }
            match page.next_cursor {
                Some(cursor) if options.after_key.as_ref().is_none_or(|old| cursor > *old) => {
                    options.after_key = Some(cursor)
                }
                None if !page.truncated => return Ok(result),
                _ => return Err(Error::Corrupt),
            }
        }
    }

    /// Measure the run without changing it. Holds the run lock so records and files agree.
    pub async fn footprint(
        &self,
        idle_after_ms: u64,
        warn_below_bytes: u64,
    ) -> Result<RunTelemetry> {
        let lock = self.lock(false).await?;
        let (_, run) = self.run().await?;
        let artifacts = self.scan().await?;
        let now = crate::disk_telemetry::now_ms()?;
        let mut footprint = Footprint::default();
        let mut tombstones = 0u64;
        let mut expected = std::collections::BTreeMap::new();
        for item in &artifacts {
            let record = &item.record;
            match record.class(item.written_at_ms, now, idle_after_ms) {
                Some(class) => footprint.add(class, record.bytes)?,
                None => tombstones += 1,
            }
            if !record.tombstone() {
                expected.insert(digest(record.id.as_bytes()), record.payload_expected());
            }
        }
        let directory = self.directory.clone();
        let (_lock, (observed, advisory)) = blocking(lock, move || {
            let observed = observe_directory(&directory, &expected)?;
            Ok((observed, watermark(&directory, warn_below_bytes)?))
        })
        .await?;
        Ok(RunTelemetry {
            usage: run.usage,
            footprint,
            directory: observed,
            tombstones,
            watermark: advisory,
            observed_at_ms: now,
        })
    }

    /// Dry-run reclaim report. Candidates are only artifacts with an explicit consumption
    /// receipt; each becomes eligible at its receipt's deadline. Nothing is unlinked.
    pub async fn reclaim_plan(&self, warn_below_bytes: u64) -> Result<ReclaimPlan> {
        let lock = self.lock(false).await?;
        self.run().await?;
        let artifacts = self.scan().await?;
        let now = crate::disk_telemetry::now_ms()?;
        let mut plan = ReclaimPlan::new(
            "an explicit reap unlinks each eligible candidate's payload and releases its budget",
            now,
        );
        for item in artifacts {
            let record = item.record;
            let idle_after = crate::disk_telemetry::DEFAULT_IDLE_AFTER_MS;
            let Some(class) = record.class(item.written_at_ms, now, idle_after) else {
                continue;
            };
            match record.consumption() {
                Some(receipt) => plan.offer(ReclaimCandidate {
                    evidence: format!("consumption:{}", receipt.reference),
                    eligible_at_ms: receipt.expires_at_ms,
                    eligible_now: matches!(record.state, ArtifactState::Removing(_))
                        || expired(receipt, now),
                    bytes: record.bytes,
                    id: record.id,
                })?,
                None => plan.retained.add(class, record.bytes)?,
            }
        }
        let directory = self.directory.clone();
        let (_lock, advisory) =
            blocking(lock, move || watermark(&directory, warn_below_bytes)).await?;
        plan.watermark = Some(advisory);
        Ok(plan)
    }

    async fn scan(&self) -> Result<Vec<ScannedArtifact>> {
        let prefix = self.artifact_prefix.as_bytes();
        let rows = scan_all(&self.client, &self.namespace, prefix).await?;
        let mut artifacts = Vec::with_capacity(rows.len());
        for row in rows {
            let (_, record): (_, ArtifactRecord) = decode(&row)?;
            if row.key != self.artifact_key(&record.id)? {
                return Err(Error::Corrupt);
            }
            artifacts.push(ScannedArtifact {
                written_at_ms: row.meta.ts_ms,
                record,
            });
        }
        Ok(artifacts)
    }

    /// Bind the run to an open session holder that the run's owner registered. The holder's
    /// open edition guards the commit, so a concurrent closure refuses the lease, and the run
    /// lock orders the lease against every reclamation. An exact retry returns the stored
    /// lease. Only the session's explicit closure witness ends it.
    pub async fn lease(&self, session: &Token) -> Result<RunLease> {
        let key = self.lease_key(session)?;
        let holder_key = session.key("holder")?.into_bytes();
        let _lock = self.lock(false).await?;
        self.run().await?;
        if let Some((_, lease)) = self.load::<RunLease>(&key).await? {
            return if lease.session == *session {
                Ok(lease)
            } else {
                Err(Error::Corrupt)
            };
        }
        let holder = self.sessions().holder(session).await?;
        if holder.record.value.owner_claim != self.owner {
            return Err(Error::Unauthorized);
        }
        if holder.record.value.closure_ref.is_some() {
            return Err(Error::HolderClosed);
        }
        let lease = RunLease {
            session: session.clone(),
            leased_at_ms: now_ms()?,
        };
        let guard = |key: Vec<u8>, expected| VersionGuard {
            namespace: self.namespace.clone(),
            key,
            expected,
        };
        let guards = vec![
            guard(holder_key, ExpectedVersion::Version(holder.version)),
            guard(key.clone(), ExpectedVersion::Absent),
        ];
        let write = WriteMutation {
            namespace: self.namespace.clone(),
            key,
            op: MutationOp::Put {
                value: json(&lease)?,
            },
        };
        self.client
            .commit_tx(guards, vec![write], Ack::Flush)
            .await
            .map_err(map_membus_err)?;
        Ok(lease)
    }

    /// Every lease of the run, in key order. Reads only.
    pub async fn leases(&self) -> Result<Vec<RunLease>> {
        let prefix = self.lease_prefix.as_bytes();
        let rows = scan_all(&self.client, &self.namespace, prefix).await?;
        rows.iter()
            .map(|row| {
                let (_, lease): (_, RunLease) = decode(row)?;
                if row.key != self.lease_key(&lease.session)? {
                    return Err(Error::Corrupt);
                }
                Ok(lease)
            })
            .collect()
    }

    /// Read each leased session's closure. An open or unknown session keeps the run live.
    async fn lease_state(&self, leases: &[RunLease]) -> Result<Leases> {
        if leases.is_empty() {
            return Ok(Leases::None);
        }
        let sessions = self.sessions();
        let mut closed_at_ms = 0u64;
        let mut witnesses = Vec::with_capacity(leases.len());
        for lease in leases {
            let holder = Holder::Session(lease.session.clone());
            match sessions.holder_closure_stat(&holder).await {
                Ok((Some(witness), stat)) => {
                    closed_at_ms = closed_at_ms.max(stat.written_at_ms);
                    witnesses.push((&lease.session, witness));
                }
                Ok((None, _)) | Err(Error::UnknownHolder) => return Ok(Leases::Live),
                Err(err) => return Err(err),
            }
        }
        Ok(Leases::Closed {
            closed_at_ms,
            evidence: format!("sessions-closed-sha256:{}", digest(&json(&witnesses)?)),
        })
    }

    /// Classify the run and every artifact under the run lock, and measure each candidate
    /// payload file. Writes no record and unlinks nothing. A run leased by a live session
    /// yields no candidate. A non-regular payload entry fails closed. Returns `None`, having
    /// read nothing, when another holder keeps the run lock for all of `lock_wait`.
    pub(crate) async fn survey(
        &self,
        idle_after_ms: u64,
        now: u64,
        lock_wait: Duration,
    ) -> Result<Option<RunSurvey>> {
        let Some(lock) = self.lock_within(lock_wait).await? else {
            return Ok(None);
        };
        let (_, run) = self.run().await?;
        let leases = self.leases().await?;
        let state = self.lease_state(&leases).await?;
        let artifacts = self.scan().await?;
        let last_write_ms = last_write(&artifacts);
        let orphan = orphan(&state, run.usage.policy.retention_ms, last_write_ms, now);
        let standing = match (&state, &orphan) {
            (Leases::None, _) => RunStanding::Unleased,
            (Leases::Live, _) => RunStanding::LiveSession,
            (Leases::Closed { .. }, None) => RunStanding::ClosedPending,
            (Leases::Closed { .. }, Some(_)) => RunStanding::Orphaned,
        };
        let mut survey = RunSurvey {
            standing,
            leases: leases.into_iter().map(|lease| lease.session).collect(),
            last_write_ms,
            candidates: Vec::new(),
            active: ClassTotals::default(),
            idle_unfinished: ClassTotals::default(),
            unexpired: ClassTotals::default(),
            live_session: ClassTotals::default(),
        };
        for item in artifacts {
            let record = item.record;
            if standing == RunStanding::LiveSession {
                if !record.tombstone() {
                    survey.live_session.add(record.bytes)?;
                }
                continue;
            }
            let (category, logical_bytes, evidence, eligible_at_ms) = match &record.state {
                // A removal already fenced by an earlier reap only awaits its unlink.
                ArtifactState::Removing(Some(receipt)) => (
                    ReclaimCategory::ConsumedExpired,
                    record.bytes,
                    consumption_evidence(receipt),
                    receipt.expires_at_ms,
                ),
                ArtifactState::Consumed(_, receipt) if expired(receipt, now) => (
                    ReclaimCategory::ConsumedExpired,
                    record.bytes,
                    consumption_evidence(receipt),
                    receipt.expires_at_ms,
                ),
                ArtifactState::Writing | ArtifactState::Removing(None) => {
                    survey.active.add(record.bytes)?;
                    continue;
                }
                ArtifactState::Removed(_) => continue,
                // An orphan reclamation that stopped after its record only awaits its unlink.
                ArtifactState::Orphaned(receipt) => (
                    ReclaimCategory::Orphaned,
                    0,
                    orphan_evidence(&receipt.evidence),
                    receipt.reclaimed_at_ms,
                ),
                ArtifactState::Ready(_) | ArtifactState::Consumed(..) => match &orphan {
                    Some((evidence, eligible_at_ms)) => (
                        ReclaimCategory::Orphaned,
                        record.bytes,
                        orphan_evidence(evidence),
                        *eligible_at_ms,
                    ),
                    None => {
                        let totals = match &record.state {
                            ArtifactState::Consumed(..) => &mut survey.unexpired,
                            _ => match RetentionClass::unfinished(
                                item.written_at_ms,
                                now,
                                idle_after_ms,
                            ) {
                                RetentionClass::Active => &mut survey.active,
                                RetentionClass::IdleUnfinished => &mut survey.idle_unfinished,
                                RetentionClass::OwnerCompleted => return Err(Error::Corrupt),
                            },
                        };
                        totals.add(record.bytes)?;
                        continue;
                    }
                },
            };
            survey.candidates.push(ReclaimablePayload {
                id: record.id,
                category,
                logical_bytes,
                evidence,
                eligible_at_ms,
                file_bytes: None,
            });
        }
        let directory = self.directory.clone();
        let (_lock, mut survey) = blocking(lock, move || {
            for payload in &mut survey.candidates {
                payload.file_bytes = payload_len(&directory.join(digest(payload.id.as_bytes())))?;
            }
            Ok(survey)
        })
        .await?;
        // A finished orphan tombstone with no file left has nothing to reclaim.
        survey
            .candidates
            .retain(|c| c.logical_bytes != 0 || c.file_bytes.is_some());
        Ok(Some(survey))
    }

    /// Remove one surveyed payload only if, under the run lock, no live session leases the
    /// run and the record still carries the surveyed evidence and logical size. Anything else
    /// is left untouched. Leases are taken under the same lock, so the check cannot race one.
    /// A lock another holder keeps for all of `lock_wait` also leaves the payload untouched.
    pub(crate) async fn reclaim(
        &self,
        payload: &ReclaimablePayload,
        lock_wait: Duration,
    ) -> Result<Reclaimed> {
        let Some(_lock) = self.lock_within(lock_wait).await? else {
            return Ok(Reclaimed::Contended);
        };
        let (run_version, mut run) = self.run().await?;
        let state = self.lease_state(&self.leases().await?).await?;
        if matches!(state, Leases::Live) {
            return Ok(Reclaimed::Changed);
        }
        let Some((version, record)) = self.load_artifact(&payload.id).await? else {
            return Ok(Reclaimed::Changed);
        };
        let now = now_ms()?;
        if payload.category == ReclaimCategory::ConsumedExpired {
            let receipt = match &record.state {
                ArtifactState::Consumed(_, receipt) if expired(receipt, now) => receipt.clone(),
                ArtifactState::Removing(Some(receipt)) => receipt.clone(),
                _ => return Ok(Reclaimed::Changed),
            };
            if consumption_evidence(&receipt) != payload.evidence
                || record.bytes != payload.logical_bytes
            {
                return Ok(Reclaimed::Changed);
            }
            let (_, file_bytes) = self
                .remove(&mut run, run_version, version, record, Some(receipt))
                .await?;
            return Ok(Reclaimed::Removed { file_bytes });
        }
        if let ArtifactState::Orphaned(receipt) = &record.state {
            // The tombstone and budget release are durable; only the unlink remains.
            if payload.logical_bytes != 0 || orphan_evidence(&receipt.evidence) != payload.evidence
            {
                return Ok(Reclaimed::Changed);
            }
            let file_bytes = unlink(&self.payload(&record.id))?;
            return Ok(Reclaimed::Removed { file_bytes });
        }
        let artifacts = self.scan().await?;
        let retention_ms = run.usage.policy.retention_ms;
        let Some((evidence, _)) = orphan(&state, retention_ms, last_write(&artifacts), now) else {
            return Ok(Reclaimed::Changed);
        };
        if orphan_evidence(&evidence) != payload.evidence || record.bytes != payload.logical_bytes {
            return Ok(Reclaimed::Changed);
        }
        let consumption = match record.state {
            ArtifactState::Ready(_) => None,
            ArtifactState::Consumed(_, receipt) => Some(receipt),
            _ => return Ok(Reclaimed::Changed),
        };
        run.usage.charged_bytes = run
            .usage
            .charged_bytes
            .checked_sub(record.bytes)
            .ok_or(Error::Corrupt)?;
        let tombstone = ArtifactRecord {
            state: ArtifactState::Orphaned(OrphanReceipt {
                evidence,
                reclaimed_at_ms: now,
                consumption,
            }),
            ..record
        };
        let key = self.artifact_key(&tombstone.id)?;
        // Record the decision before the unlink; a stop in between leaves only a residue.
        self.update_pair(
            run_version,
            &run,
            &key,
            ExpectedVersion::Version(version),
            Some(&tombstone),
        )
        .await?;
        let file_bytes = unlink(&self.payload(&tombstone.id))?;
        Ok(Reclaimed::Removed { file_bytes })
    }

    fn lease_key(&self, session: &Token) -> Result<Vec<u8>> {
        session.validate()?;
        Ok(format!("{}{}", self.lease_prefix, digest(&json(session)?)).into_bytes())
    }

    /// Read-only view of the session holders in this namespace.
    fn sessions(&self) -> ScratchpadsV2 {
        // The default capacity refuses every write.
        ScratchpadsV2::new(
            self.client.clone(),
            self.namespace.clone(),
            Capacity::default(),
        )
    }

    async fn remove(
        &self,
        run: &mut RunRecord,
        run_version: u64,
        mut version: u64,
        mut record: ArtifactRecord,
        receipt: Option<Consumption>,
    ) -> Result<(u64, Option<u64>)> {
        let key = self.artifact_key(&record.id)?;
        let expected = ExpectedVersion::Version(version);
        if !matches!(record.state, ArtifactState::Removing(_)) {
            // Fence a late publish before touching the file, even after an ambiguous reply.
            record.state = ArtifactState::Removing(receipt.clone());
            version = self.store(&key, expected, &record).await?;
        }
        let remaining = run
            .usage
            .charged_bytes
            .checked_sub(record.bytes)
            .ok_or(Error::Corrupt)?;
        let path = self.payload(&record.id);
        let unlinked = unlink(&path)?;
        run.usage.charged_bytes = remaining;
        let tombstone = match receipt {
            Some(receipt) => {
                record.state = ArtifactState::Removed(receipt);
                Some(&record)
            }
            None => {
                run.usage.artifact_count = run
                    .usage
                    .artifact_count
                    .checked_sub(1)
                    .ok_or(Error::Corrupt)?;
                None
            }
        };
        let (new_version, _) = self
            .update_pair(
                run_version,
                run,
                &key,
                ExpectedVersion::Version(version),
                tombstone,
            )
            .await?;
        Ok((new_version, unlinked))
    }

    async fn run(&self) -> Result<(u64, RunRecord)> {
        let (version, record) = self.load(&self.run_key).await?.ok_or(Error::NotFound)?;
        self.validate_run(&record)?;
        Ok((version, record))
    }

    fn validate_run(&self, record: &RunRecord) -> Result<()> {
        if record.owner != self.owner {
            return Err(Error::Unauthorized);
        }
        if record.root_binding != self.root_binding {
            return Err(Error::Conflict);
        }
        if record.usage.charged_bytes > record.usage.policy.disk_budget_bytes
            || record.usage.artifact_count > record.usage.policy.artifact_limit
        {
            return Err(Error::Corrupt);
        }
        Ok(())
    }

    fn artifact_key(&self, id: &str) -> Result<Vec<u8>> {
        identifier(id)?;
        Ok(format!("{}{}", self.artifact_prefix, digest(id.as_bytes())).into_bytes())
    }

    fn payload(&self, id: &str) -> PathBuf {
        self.directory.join(digest(id.as_bytes()))
    }

    async fn load_artifact(&self, id: &str) -> Result<Option<(u64, ArtifactRecord)>> {
        let record = self.load::<ArtifactRecord>(&self.artifact_key(id)?).await?;
        if record.as_ref().is_some_and(|(_, stored)| stored.id != id) {
            return Err(Error::Corrupt);
        }
        Ok(record)
    }

    async fn load<T: DeserializeOwned>(&self, key: &[u8]) -> Result<Option<(u64, T)>> {
        self.client
            .get(&self.namespace, key)
            .await
            .map_err(map_membus_err)?
            .as_ref()
            .map(decode)
            .transpose()
    }

    async fn store(
        &self,
        key: &[u8],
        expected: ExpectedVersion,
        value: &impl Serialize,
    ) -> Result<u64> {
        let commit = self
            .client
            .cas(&self.namespace, key, &json(value)?, Ack::Flush, expected)
            .await
            .map_err(map_membus_err)?;
        commit.versions.first().copied().ok_or(Error::Corrupt)
    }

    async fn update_pair(
        &self,
        version: u64,
        run: &RunRecord,
        artifact_key: &[u8],
        artifact_version: ExpectedVersion,
        artifact: Option<&ArtifactRecord>,
    ) -> Result<(u64, u64)> {
        let mutations = [
            (
                &self.run_key[..],
                ExpectedVersion::Version(version),
                Some(json(run)?),
            ),
            (
                artifact_key,
                artifact_version,
                artifact.map(json).transpose()?,
            ),
        ];
        let (guards, writes) = mutations
            .into_iter()
            .map(|(key, expected, value)| {
                (
                    VersionGuard {
                        namespace: self.namespace.clone(),
                        key: key.to_vec(),
                        expected,
                    },
                    WriteMutation {
                        namespace: self.namespace.clone(),
                        key: key.to_vec(),
                        op: value.map_or(MutationOp::Remove, |value| MutationOp::Put { value }),
                    },
                )
            })
            .unzip();
        let commit = self
            .client
            .commit_tx(guards, writes, Ack::Flush)
            .await
            .map_err(map_membus_err)?;
        match commit.versions.as_slice() {
            [run, artifact] => Ok((*run, *artifact)),
            _ => Err(Error::Corrupt),
        }
    }

    /// Take the run lock, waiting as long as another holder keeps it.
    async fn lock(&self, init: bool) -> Result<File> {
        let lock = self.open_lock(init)?;
        while !try_lock(&lock)? {
            tokio::time::sleep(LOCK_RETRY).await;
        }
        Ok(lock)
    }

    /// Take the run lock of an existing run, waiting at most `wait`. `None` means another
    /// holder kept the lock for the whole wait, so the caller must leave the run untouched.
    async fn lock_within(&self, wait: Duration) -> Result<Option<File>> {
        let lock = self.open_lock(false)?;
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            if try_lock(&lock)? {
                return Ok(Some(lock));
            }
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                return Ok(None);
            }
            tokio::time::sleep(LOCK_RETRY.min(left)).await;
        }
    }

    fn open_lock(&self, init: bool) -> Result<File> {
        if init {
            match fs::create_dir(&self.directory) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
                Err(err) => return Err(io_error(err)),
            }
        }
        plain_path(&self.directory, true)?;
        let path = self.directory.join(LOCK_FILE);
        match path.symlink_metadata() {
            Ok(metadata) => validate_path(&metadata, false)?,
            Err(err) if init && err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(io_error(err)),
        }
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(init)
            .truncate(false)
            .open(path)
            .map_err(io_error)
    }
}

/// Try the exclusive lock once. `false` means another holder has it.
fn try_lock(lock: &File) -> Result<bool> {
    match lock.try_lock() {
        Ok(()) => Ok(true),
        Err(std::fs::TryLockError::WouldBlock) => Ok(false),
        Err(std::fs::TryLockError::Error(err)) => Err(io_error(err)),
    }
}

/// Sum regular files in the run directory and compare names with live artifact records.
/// `expected` maps payload file names to whether the payload must be present.
fn observe_directory(
    directory: &Path,
    expected: &std::collections::BTreeMap<String, bool>,
) -> Result<DirectoryFootprint> {
    let mut observed = DirectoryFootprint::default();
    let mut present = std::collections::BTreeSet::new();
    for entry in fs::read_dir(directory).map_err(io_error)? {
        let entry = entry.map_err(io_error)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let metadata = entry.path().symlink_metadata().map_err(io_error)?;
        let bytes = if metadata.is_file() {
            metadata.len()
        } else {
            0
        };
        if metadata.is_file() {
            observed.file_count += 1;
            observed.file_bytes = observed
                .file_bytes
                .checked_add(bytes)
                .ok_or(Error::Corrupt)?;
        }
        if name == LOCK_FILE {
            continue;
        }
        if expected.contains_key(&name) && metadata.is_file() {
            present.insert(name);
        } else {
            observed.untracked_entries += 1;
            observed.untracked_bytes += bytes;
        }
    }
    observed.missing_payloads = expected
        .iter()
        .filter(|(name, required)| **required && !present.contains(*name))
        .count() as u64;
    Ok(observed)
}

pub(crate) fn decode<T: DeserializeOwned>(row: &StoredRecord) -> Result<(u64, T)> {
    Ok((
        row.meta.version,
        serde_json::from_slice(&row.value).map_err(|_| Error::Corrupt)?,
    ))
}

fn io_error(err: io::Error) -> Error {
    Error::Unavailable(err.to_string())
}

pub(crate) fn map_membus_err(err: MembusError) -> Error {
    match err {
        MembusError::Conflict { .. } | MembusError::TxConflict(_) => Error::Conflict,
        MembusError::Corruption(_) => Error::Corrupt,
        MembusError::InvalidArgument(message) => Error::Invalid(message),
        // A disconnected caller cannot know whether a durable reservation settled.
        MembusError::Closed | MembusError::Io(_) => Error::Uncertain(err.to_string()),
        other => Error::Unavailable(other.to_string()),
    }
}

pub(crate) fn now_ms() -> Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| duration.as_millis().try_into().ok())
        .ok_or_else(|| Error::Unavailable("invalid system clock".into()))
}

fn expired(receipt: &Consumption, cutoff: u64) -> bool {
    cutoff >= receipt.expires_at_ms
}

/// Latest write of any record that is not a tombstone.
fn last_write(artifacts: &[ScannedArtifact]) -> Option<u64> {
    artifacts
        .iter()
        .filter(|item| !item.record.tombstone())
        .map(|item| item.written_at_ms)
        .max()
}

/// Closure evidence and eligibility time when the run is an orphan now: every leased session
/// is closed, no live record was written after the last closure, and the run's retention has
/// passed since that closure.
fn orphan(
    leases: &Leases,
    retention_ms: u64,
    last_write_ms: Option<u64>,
    now: u64,
) -> Option<(String, u64)> {
    let Leases::Closed {
        closed_at_ms,
        evidence,
    } = leases
    else {
        return None;
    };
    if last_write_ms.is_some_and(|written| written > *closed_at_ms) {
        return None;
    }
    let eligible_at_ms = closed_at_ms.checked_add(retention_ms)?;
    (now >= eligible_at_ms).then(|| (evidence.clone(), eligible_at_ms))
}

fn consumption_evidence(receipt: &Consumption) -> String {
    format!("consumption:{}", receipt.reference)
}

fn orphan_evidence(evidence: &str) -> String {
    format!("orphan:{evidence}")
}

fn expiration(consumed_at: u64, retention: u64) -> Result<u64> {
    consumed_at
        .checked_add(retention)
        .ok_or_else(|| Error::Invalid("retention deadline overflows the clock".into()))
}

fn validate_path(metadata: &fs::Metadata, directory: bool) -> Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const REPARSE_POINT: u32 = 0x400;
        if metadata.file_attributes() & REPARSE_POINT != 0 {
            return Err(Error::Corrupt);
        }
    }
    if (directory && metadata.is_dir()) || (!directory && metadata.is_file()) {
        Ok(())
    } else {
        Err(Error::Corrupt)
    }
}

fn plain_path(path: &Path, directory: bool) -> Result<()> {
    validate_path(&path.symlink_metadata().map_err(io_error)?, directory)
}

fn ensure_absent(path: &Path) -> Result<()> {
    match path.symlink_metadata() {
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(Error::Conflict),
        Err(err) => Err(io_error(err)),
    }
}

/// Unlink a regular payload file and return its exact length, or `None` if it was absent.
fn unlink(path: &Path) -> Result<Option<u64>> {
    let Some(bytes) = payload_len(path)? else {
        return Ok(None);
    };
    fs::remove_file(path).map_err(io_error)?;
    Ok(Some(bytes))
}

/// Exact length of a regular payload file. Absence is `None`; any other entry is corrupt.
fn payload_len(path: &Path) -> Result<Option<u64>> {
    match path.symlink_metadata() {
        Ok(meta) => {
            validate_path(&meta, false)?;
            Ok(Some(meta.len()))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(io_error(err)),
    }
}

/// Canonicalize a scratch root, require a plain directory and derive its stable binding.
pub(crate) fn bind_root(root: &Path) -> Result<(PathBuf, String)> {
    let root = root.canonicalize().map_err(io_error)?;
    plain_path(&root, true)?;
    let binding = digest(root.as_os_str().as_encoded_bytes());
    Ok((root, binding))
}

/// Owner and root binding of a stored run record, without exposing the record itself.
pub(crate) fn run_binding(row: &StoredRecord) -> Result<(String, String)> {
    let (_, record): (_, RunRecord) = decode(row)?;
    Ok((record.owner, record.root_binding))
}

/// Read every record under `prefix`, failing closed on a cursor that does not advance.
pub(crate) async fn scan_all(
    client: &Client,
    namespace: &str,
    prefix: &[u8],
) -> Result<Vec<StoredRecord>> {
    let mut rows = Vec::new();
    let mut options = ScanOptions::default();
    loop {
        let page = client
            .scan_prefix(namespace, prefix, options.clone(), None)
            .await
            .map_err(map_membus_err)?;
        rows.extend(page.records);
        match page.next_cursor {
            Some(cursor) if options.after_key.as_ref().is_none_or(|old| cursor > *old) => {
                options.after_key = Some(cursor)
            }
            None if !page.truncated => return Ok(rows),
            _ => return Err(Error::Corrupt),
        }
    }
}

// The blocking worker owns the lock until all file I/O finishes, even if the caller cancels.
async fn blocking<T: Send + 'static>(
    lock: File,
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<(File, T)> {
    tokio::task::spawn_blocking(move || Ok((lock, work()?)))
        .await
        .map_err(|err| Error::Unavailable(err.to_string()))?
}

fn fingerprint(mut source: File, bytes: u64) -> Result<String> {
    source.rewind().map_err(io_error)?;
    transfer(&mut source, io::sink(), bytes)
}

fn write_payload(path: &Path, mut source: File, bytes: u64) -> Result<String> {
    source.rewind().map_err(io_error)?;
    let mut file = File::create_new(path).map_err(io_error)?;
    let sha = transfer(&mut source, &mut file, bytes)?;
    file.sync_all().map_err(io_error)?;
    Ok(sha)
}

// The copy reads one extra byte for validation and never writes past the reservation.
fn transfer(source: &mut File, mut output: impl Write, mut remaining: u64) -> Result<String> {
    let mut hash = Sha256::new();
    let mut buffer = [0; 64 * 1024];
    while remaining != 0 {
        let length = remaining.min(buffer.len() as u64) as usize;
        let count = source.read(&mut buffer[..length]).map_err(io_error)?;
        if count == 0 {
            return Err(Error::Corrupt);
        }
        hash.update(&buffer[..count]);
        output.write_all(&buffer[..count]).map_err(io_error)?;
        remaining -= count as u64;
    }
    if source.read(&mut buffer[..1]).map_err(io_error)? != 0 {
        return Err(Error::Corrupt);
    }
    Ok(format!("{:x}", hash.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn closed(at: u64) -> Leases {
        Leases::Closed {
            closed_at_ms: at,
            evidence: "e".into(),
        }
    }

    #[test]
    fn only_runs_whose_every_lease_is_closed_can_be_orphans() {
        assert_eq!(orphan(&Leases::None, 0, None, u64::MAX), None);
        assert_eq!(orphan(&Leases::Live, 0, None, u64::MAX), None);
        assert_eq!(
            orphan(&closed(10), 0, None, 10),
            Some(("e".to_string(), 10))
        );
    }

    #[test]
    fn orphans_wait_for_retention_after_the_last_closure() {
        assert_eq!(orphan(&closed(10), 5, Some(3), 14), None);
        assert_eq!(
            orphan(&closed(10), 5, Some(3), 15),
            Some(("e".to_string(), 15))
        );
        // A deadline past the clock's range never arrives.
        assert_eq!(orphan(&closed(10), u64::MAX, None, u64::MAX), None);
    }

    #[test]
    fn a_write_after_the_last_closure_keeps_the_run() {
        assert_eq!(orphan(&closed(10), 0, Some(11), u64::MAX), None);
        assert_eq!(
            orphan(&closed(10), 0, Some(10), u64::MAX),
            Some(("e".to_string(), 10))
        );
    }
}
