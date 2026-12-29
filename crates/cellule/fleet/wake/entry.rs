// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellule.

//! The wake-entry gate: the durable discovery entry an armed alarm needs and
//! the service that holds it, without depending on application execution.
use crate::asyncrt;
use crate::wake::{Maintenance, Schedule};
use cellule_logic::wake::{AlarmSnapshot, PublicationId};
use std::collections::BTreeMap;
#[cfg(cellule_internal_tests)]
use std::collections::HashMap;
#[cfg(cellule_internal_tests)]
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// The arm-time wake-entry gate, output-gate style (matching Durable
/// Objects): `setAlarm()` resolves optimistically on the committed local
/// write — it never yields the cell's event scheduling to remote I/O — and
/// the cell's response edge is withheld until every wake-entry PUT that this
/// event registered before its response boundary has landed. Invariant: an
/// arm the caller has OBSERVED acknowledged (received the response) is found
/// by a durable entry, its own or an older one that is due no later.
pub struct ArmGate {
    pub bucket: crate::bucket::Bucket,
    pub flusher: Arc<crate::wake::WakeFlusher>,
}

pub(crate) type ArmGateRx = tokio::sync::oneshot::Receiver<Result<(), String>>;
type ArmGateTx = tokio::sync::oneshot::Sender<Result<(), String>>;

/// One alarm of one cell.
type Installation = (String, Option<PublicationId>);
type Uploads = Mutex<BTreeMap<Installation, Vec<ArmGateTx>>>;

#[derive(Default)]
pub(crate) struct WakeEntryService {
    pub(crate) gate: OnceLock<ArmGate>,
    /// The gates that wait for each entry on its way to the bucket.
    uploads: Arc<Uploads>,
    maintenance: Arc<Schedule>,
    #[cfg(cellule_internal_tests)]
    pub(crate) test_pending: Mutex<HashMap<String, Vec<ArmGateRx>>>,
    #[cfg(cellule_internal_tests)]
    pub(crate) scripted: Mutex<std::collections::VecDeque<ArmGateRx>>,
    #[cfg(cellule_internal_tests)]
    pub(crate) scripted_by_cell: Mutex<HashMap<String, std::collections::VecDeque<ArmGateRx>>>,
    #[cfg(cellule_internal_tests)]
    pub(crate) drop_next_gated_reply_task: AtomicBool,
    #[cfg(all(test, cellule_internal_tests))]
    pub(crate) egress_gate_samples: Mutex<HashMap<(String, cellule_logic::Channel), u64>>,
}

pub fn set_arm_gate(gate: ArmGate) {
    let _ = asyncrt::services().wake_entry().gate.set(gate);
}

/// Drop what this node knows about the entries of a writer that it gave up. It
/// can have become the owner again since, with entries of a later epoch.
///
/// Maintenance under way deletes entries only as far as no alarm rests on them.
/// It has to know those alarms until it ends, and then calls this once more.
pub fn forget_wake_entry(cell: &str, epoch: u64) {
    let services = asyncrt::services();
    let service = services.wake_entry();
    if let Some(gate) = service.gate.get() {
        if !service.maintenance.give_up(cell, epoch) {
            gate.flusher.forget(cell, epoch);
        }
    }
}

/// Ensure coverage only. Retirement additionally requires the host's bound
/// replication and ownership proof, which the Actor supplies separately.
pub(crate) async fn publish_observed_wake_entry(
    cell: &str,
    alarm: AlarmSnapshot,
) -> anyhow::Result<()> {
    let services = asyncrt::services();
    if let Some(gate) = services.wake_entry().gate.get() {
        gate.flusher.publish(&gate.bucket, cell, alarm).await?;
    }
    Ok(())
}

/// Whether the bucket holds an entry of this very alarm. Only then can the cell
/// leave memory: a scan would wake it too early for an older entry.
pub(crate) fn covered(cell: &str, alarm: AlarmSnapshot) -> bool {
    let services = asyncrt::services();
    let gate = services.wake_entry().gate.get();
    gate.is_some_and(|gate| gate.flusher.covered(cell, alarm))
}

/// Note an alarm whose entries need maintenance, and return the maintenance to
/// run unless the cell has one ahead already.
pub(crate) fn schedule_maintenance(cell: &str, alarm: AlarmSnapshot) -> Option<Maintenance> {
    let services = asyncrt::services();
    let service = services.wake_entry();
    service.gate.get()?;
    service.maintenance.observe(cell, alarm, asyncrt::mono_ms())
}

pub(crate) async fn maintain_wake_entry(
    cell: &str,
    alarm: AlarmSnapshot,
    host: &impl crate::wake::AlarmHost,
    ownership: &crate::actor::Ownership,
    node: &str,
    deadline: Duration,
) -> anyhow::Result<()> {
    let services = asyncrt::services();
    let Some(gate) = services.wake_entry().gate.get() else {
        return Ok(());
    };
    let flusher = &gate.flusher;
    let work = flusher.maintain(&gate.bucket, cell, alarm, host, ownership, node);
    let result = asyncrt::timeout(deadline, work).await;
    // The activity that installed the alarm can have ended before the entry was
    // stored. The core then still holds the alarm for one without.
    host.report_alarm(cell);
    result.unwrap_or_else(|_| anyhow::bail!("timed out"))
}

/// Finish the maintenance that a cell has ahead or under way. A cell that left
/// memory before it would be woken again by the entries of its past alarms.
/// That costs no more than a needless start, so a slow bucket cannot hold up
/// the eviction for longer than the limit.
pub(crate) async fn finish_maintenance(cell: &str, limit: Duration) {
    let ended = asyncrt::services().wake_entry().maintenance.hurry(cell);
    if let Some(ended) = ended {
        let _ = asyncrt::timeout(limit, ended).await;
    }
}

/// An entry on its way to the bucket. Every gate of the installation gets its
/// result. If the upload is cancelled, the gates fail.
struct Upload {
    uploads: Arc<Uploads>,
    /// None once the gates have their result.
    installation: Option<Installation>,
}

impl Upload {
    /// Add a gate. Only the first one of an installation has to upload.
    fn join(uploads: &Arc<Uploads>, installation: Installation, gate: ArmGateTx) -> Option<Self> {
        let mut waiting = uploads.lock().unwrap();
        let gates = waiting.entry(installation.clone()).or_default();
        gates.push(gate);
        (gates.len() == 1).then(|| Self {
            uploads: uploads.clone(),
            installation: Some(installation),
        })
    }

    fn finish(mut self, result: Result<(), String>) {
        for gate in self.take_gates() {
            let _ = gate.send(result.clone());
        }
    }

    /// After this, a gate of the same installation starts an upload of its own.
    fn take_gates(&mut self) -> Vec<ArmGateTx> {
        let installation = self.installation.take();
        installation
            .and_then(|installation| self.uploads.lock().unwrap().remove(&installation))
            .unwrap_or_default()
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        self.take_gates();
    }
}

/// Launch the durable PUT and return the response edge that observes it. None
/// if an entry in the bucket already finds the alarm in time.
/// Registration is separate because production binds the receiver to a cell
/// event, while a scripted host binds it to its simulated request.
pub(crate) fn launch_arm_gate(cell: &str, alarm: AlarmSnapshot) -> Option<ArmGateRx> {
    let services = asyncrt::services();
    #[cfg(cellule_internal_tests)]
    if let Some(rx) = services
        .wake_entry()
        .scripted_by_cell
        .lock()
        .unwrap()
        .get_mut(cell)
        .and_then(std::collections::VecDeque::pop_front)
    {
        return Some(rx);
    }
    #[cfg(cellule_internal_tests)]
    if let Some(rx) = services.wake_entry().scripted.lock().unwrap().pop_front() {
        return Some(rx);
    }
    let service = services.wake_entry();
    let gate = service.gate.get()?;
    alarm.at_ms()?;
    if gate.flusher.rely(cell, alarm) {
        return None;
    }
    let (tx, rx) = tokio::sync::oneshot::channel();
    let cell = cell.to_string();
    let installation = (cell.clone(), alarm.source().map(|source| source.id));
    let Some(upload) = Upload::join(&service.uploads, installation, tx) else {
        return Some(rx);
    };
    // A transaction can finish inside a poll that closure has already entered.
    // Refusal drops the sender and leaves a failed proof gate, never a panic
    // or a missing gate that could be mistaken for discovery coverage.
    if let Ok(task) = asyncrt::try_spawn(async move {
        let gate = services.wake_entry().gate.get().unwrap();
        let result = gate
            .flusher
            .publish(&gate.bucket, &cell, alarm)
            .await
            .map_err(|error| format!("setAlarm wake entry: {error:#}"));
        upload.finish(result);
    }) {
        task.detach();
    }
    Some(rx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn closing_inside_an_entered_poll_refuses_discovery_without_panicking(
    ) -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let bucket = crate::bucket::Bucket::open_dev(&directory.path().join("fleet.sqlite"))?;
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let gates = domain
            .run(async {
                set_arm_gate(ArmGate {
                    bucket,
                    flusher: Arc::new(crate::wake::WakeFlusher::new()),
                });
                domain.close();
                let gate = launch_arm_gate(
                    "Order:closing",
                    cellule_logic::wake::AlarmSnapshot::committed(
                        Some(100),
                        cellule_logic::wake::AlarmSource {
                            id: cellule_logic::wake::PublicationId {
                                epoch: 1,
                                sequence: 1,
                            },
                            position: 1,
                        },
                    ),
                )
                .expect("refused discovery must still hold the output gate");
                vec![gate]
            })
            .await?;
        assert!(
            crate::host_turn::await_arm_gates(gates).await.is_err(),
            "refused publication fabricated discovery proof"
        );
        domain.shutdown().await;
        Ok(())
    }

    fn alarm(sequence: u64, at_ms: i64) -> AlarmSnapshot {
        let id = PublicationId { epoch: 1, sequence };
        let position = sequence;
        AlarmSnapshot::committed(
            Some(at_ms),
            cellule_logic::wake::AlarmSource { id, position },
        )
    }

    #[test]
    fn a_gate_that_comes_after_the_result_has_an_upload_of_its_own() {
        let uploads = Arc::new(Uploads::default());
        let installation = || ("Order:a".to_string(), None);
        let join = || {
            let (tx, rx) = tokio::sync::oneshot::channel();
            (Upload::join(&uploads, installation(), tx), rx)
        };
        let (first, mut failed) = join();
        let (none, mut joined) = join();
        assert!(none.is_none());
        let mut first = first.expect("the first gate uploads the entry");
        // The result is out, but the task of the upload has not ended yet.
        for gate in first.take_gates() {
            gate.send(Err("refused".into())).unwrap();
        }
        let (second, mut retried) = join();
        drop(first);
        assert_eq!(failed.try_recv(), Ok(Err("refused".into())));
        assert_eq!(joined.try_recv(), Ok(Err("refused".into())));
        second.expect("a new upload").finish(Ok(()));
        assert_eq!(retried.try_recv(), Ok(Ok(())));

        // A cancelled upload fails its gates and leaves nothing behind.
        let (cancelled, mut waiting) = join();
        drop(cancelled);
        assert!(waiting.try_recv().is_err());
        assert!(uploads.lock().unwrap().is_empty());
    }

    /// A host that proves its alarm only when the test says so.
    struct Proving {
        alarm: AlarmSnapshot,
        begun: tokio::sync::Notify,
        proved: tokio::sync::Notify,
    }

    impl crate::wake::AlarmHost for Proving {
        fn alarm_snapshot(&self, _cell: &str) -> anyhow::Result<AlarmSnapshot> {
            Ok(self.alarm)
        }

        async fn prove_alarm(
            &self,
            _cell: &str,
            _epoch: u64,
            position: u64,
        ) -> anyhow::Result<(u64, cellule_logic::ProofSource)> {
            self.begun.notify_one();
            self.proved.notified().await;
            Ok((position, cellule_logic::ProofSource::Bucket))
        }

        fn report_alarm(&self, _cell: &str) {}
    }

    /// Its successor finds the alarm of a lost cell by an entry that maintenance
    /// here may be about to delete.
    #[tokio::test]
    async fn maintenance_under_way_spares_what_a_lost_cell_rests_on() -> anyhow::Result<()> {
        const CELL: &str = "Order:a";
        const NODE: &str = "node-a";
        let directory = tempfile::tempdir()?;
        let bucket = crate::bucket::Bucket::open_dev(&directory.path().join("fleet.sqlite"))?;
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let work = async {
            set_arm_gate(ArmGate {
                bucket: bucket.clone(),
                flusher: Arc::new(crate::wake::WakeFlusher::new()),
            });
            let owner = crate::ownership_store::BucketOwnership::new(
                bucket.clone(),
                bucket.clone(),
                NODE.into(),
                "probe-key".into(),
            );
            owner.prepare_lineage().await?;
            let admitted = std::future::ready(Ok(()));
            let claim = owner.claim_owner(CELL, cellule_logic::CasGuard::Absent, 1, admitted);
            let claimed = matches!(claim.await, Ok(cellule_logic::CasOutcome::Applied));
            anyhow::ensure!(claimed, "the cell has another owner");
            let ownership = crate::actor::Ownership::Bucket(Arc::new(owner));

            publish_observed_wake_entry(CELL, alarm(1, 300_000)).await?;
            let mut cleared = alarm(2, 0);
            cleared = AlarmSnapshot::committed(None, cleared.source().unwrap());
            let mut maintenance = schedule_maintenance(CELL, cleared).unwrap();
            let host = Proving {
                alarm: cleared,
                begun: Default::default(),
                proved: Default::default(),
            };
            let limit = Duration::from_secs(20);
            let run = maintain_wake_entry(CELL, cleared, &host, &ownership, NODE, limit);
            let meanwhile = async {
                host.begun.notified().await;
                assert!(launch_arm_gate(CELL, alarm(3, 900_000)).is_none());
                forget_wake_entry(CELL, 1);
                host.proved.notify_one();
            };
            futures_util::join!(run, meanwhile).0?;
            let retired = bucket.list("wake/retired/").await?;
            anyhow::ensure!(retired.is_empty(), "a scan may delete the last entry");
            let id = alarm(1, 300_000).source().unwrap().id;
            let entry = cellule_logic::wake::entry_key(300_000, CELL, id);
            anyhow::ensure!(bucket.get(&entry).await?.is_some(), "no entry is left");

            // Nothing stays behind once the maintenance has ended.
            assert_eq!(maintenance.next().await, None);
            assert_eq!(maintenance.given_up, Some(1));
            forget_wake_entry(CELL, 1);
            assert!(launch_arm_gate(CELL, alarm(4, 900_000)).is_some());
            Ok(())
        };
        let result = domain.run(work).await;
        domain.shutdown().await;
        result?
    }

    #[tokio::test]
    async fn gates_of_one_alarm_share_its_upload_and_later_alarms_need_none() -> anyhow::Result<()>
    {
        const CELL: &str = "Order:a";
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("fleet.sqlite");
        let bucket = crate::bucket::Bucket::open_dev(&path)?;
        let store = rusqlite::Connection::open(&path)?;
        store.execute_batch(
            "CREATE TABLE puts(key TEXT);
             CREATE TRIGGER count_puts BEFORE INSERT ON __sys_local_objects
             BEGIN INSERT INTO puts VALUES (new.key); END;",
        )?;
        let puts = || store.query_row("SELECT count(*) FROM puts", [], |row| row.get::<_, u64>(0));
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let stored = async {
            set_arm_gate(ArmGate {
                bucket,
                flusher: Arc::new(crate::wake::WakeFlusher::new()),
            });
            let gates = std::iter::repeat_with(|| launch_arm_gate(CELL, alarm(1, 300_000)))
                .take(3)
                .collect::<Option<Vec<_>>>()
                .expect("an alarm without an entry needs a gate");
            crate::host_turn::await_arm_gates(gates).await?;
            assert_eq!(puts().unwrap(), 1, "each gate uploaded the entry");
            // The minute of the entry and every later one are found in time.
            assert!(launch_arm_gate(CELL, alarm(2, 359_999)).is_none());
            assert!(launch_arm_gate(CELL, alarm(3, 9_000_000)).is_none());
            assert!(!covered(CELL, alarm(3, 9_000_000)));
            assert_eq!(puts().unwrap(), 1);
            let earlier = launch_arm_gate(CELL, alarm(4, 299_999)).expect("no entry is due then");
            crate::host_turn::await_arm_gates(vec![earlier]).await?;
            assert_eq!(puts().unwrap(), 2);
            Ok::<_, String>(())
        };
        domain.run(stored).await?.map_err(anyhow::Error::msg)?;
        domain.shutdown().await;
        Ok(())
    }
}
