// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One self-contained node-log row covers a contiguous group of commits.
//! Larger writes go directly to the archive. Neither the follower nor
//! recovery has to fetch staged objects to understand a retained row.

use super::journal::{Group, Journal};
use anyhow::{ensure, Context, Result};
use cellar_pglite::{archive::Piece, Position};
use serde::{Deserialize, Serialize};

pub(super) const PEER_BYTES: u64 = 128 * 1024;
const FRAME_BYTES: usize = 192 * 1024;
const MAGIC: &[u8] = b"CPG1";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    pub cell: String,
    pub epoch: u64,
    pub generation: u64,
    pub base: Piece,
    pub previous: Position,
    pub group: Group,
}

impl Record {
    pub fn entry(&self) -> Result<crate::ltx_repl::ShipEntry> {
        let mut bytes = MAGIC.to_vec();
        serde_json::to_writer(&mut bytes, self)?;
        ensure!(
            bytes.len() <= FRAME_BYTES,
            "oversized PostgreSQL fleet frame"
        );
        Ok(crate::ltx_repl::ShipEntry {
            cell: self.cell.clone(),
            epoch: self.epoch,
            txid: self.group.wal.end.ticket,
            bytes,
        })
    }

    pub fn decode(cell: &str, epoch: u64, ticket: u64, bytes: &[u8]) -> Result<Self> {
        ensure!(
            bytes.len() <= FRAME_BYTES,
            "oversized PostgreSQL fleet record"
        );
        let body = bytes.strip_prefix(MAGIC).context("mixed log engines")?;
        let record: Self = serde_json::from_slice(body)?;
        let wal = &record.group.wal;
        ensure!(
            record.cell == cell
                && record.epoch == epoch
                && record.generation != 0
                && wal.end.ticket == ticket
                && wal.pieces.len() == 1
                && record.group.inline.len() as u64 <= PEER_BYTES,
            "invalid PostgreSQL fleet row identity or length"
        );
        record.base.validate()?;
        wal.validate(record.previous)?;
        wal.pieces[0].check(&record.group.inline)?;
        Ok(record)
    }
}

/// Used by both boot recovery and dead-session takeover. Rows from a
/// complete follower suffix arrive in ascending transaction order. Do
/// not claim a newer generation here: this is still the predecessor's WAL.
pub(crate) async fn fold(
    replication: &crate::ltx_repl::LtxRepl,
    cell: &str,
    epoch: u64,
    rows: &[(u64, bytes::Bytes)],
) -> Result<usize> {
    let (store, prefix) = replication.retirement_storage();
    let mut journal = Journal::load(store, &prefix, cell).await?;
    let mut uploaded = 0;
    for (ticket, bytes) in rows {
        let record = Record::decode(cell, epoch, *ticket, bytes)?;
        if journal.fold(record).await? {
            uploaded += 1;
        }
    }
    Ok(uploaded)
}

use super::{asyncrt, Client, Proof};
use crate::{ltx_repl::PendingProof, node_log::NodeLogManager};
use cellar_logic::{exposure::Grant, ProofSource};
use std::sync::{atomic::Ordering, Arc};

#[derive(Clone)]
pub(super) struct Credit {
    manager: Arc<NodeLogManager>,
    epoch: u64,
    grant: Option<Grant>,
    ticket: u64,
    deadline: u64,
}

pub(crate) struct PeerProof {
    proof: Arc<Proof>,
    credit: Credit,
}

impl PeerProof {
    pub(crate) fn valid(&self) -> bool {
        let credit = &self.credit;
        !self.proof.stopped.load(Ordering::Acquire)
            && self
                .proof
                .replication
                .as_ref()
                .and_then(|r| r.postgres_manager())
                .is_some_and(|active| Arc::ptr_eq(&active, &credit.manager))
            && credit.manager.postgres_eligible(credit.epoch, credit.grant)
    }

    pub(crate) async fn bucket(self) -> bool {
        loop {
            let changed = self.proof.changed.notified();
            if self.proof.ticket.load(Ordering::Acquire) >= self.credit.ticket {
                return true;
            }
            if self.proof.stopped.load(Ordering::Acquire)
                || asyncrt::timeout_at(self.credit.deadline, changed)
                    .await
                    .is_err()
            {
                return false;
            }
        }
    }
}

impl Client {
    pub(crate) async fn output(
        &self,
        position: u64,
    ) -> Result<(u64, ProofSource, Option<PendingProof>)> {
        let peer = self.proof.peer.lock().unwrap().clone();
        let covered = self.covered(0)?;
        if covered >= position {
            return Ok((covered, ProofSource::Bucket, None));
        }
        let credit = peer
            .filter(|p| p.ticket >= position)
            .context("missing PostgreSQL proof")?;
        let ticket = credit.ticket;
        let proof = PeerProof {
            proof: self.proof.clone(),
            credit,
        };
        if proof.valid() {
            return Ok((
                ticket,
                ProofSource::Fleet,
                Some(PendingProof::Postgres(proof)),
            ));
        }
        ensure!(proof.bucket().await, "lost PostgreSQL durability grant");
        Ok((ticket, ProofSource::Bucket, None))
    }
}

impl Proof {
    pub(super) fn published(&self, ticket: u64) {
        self.ticket.store(ticket, Ordering::Release);
        *self.peer.lock().unwrap() = None;
        self.changed.notify_waiters();
    }

    pub(super) fn fence(&self) {
        self.stopped.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }

    /// The owner never runs another statement until the archive catches
    /// up. A peer win can release this batch early but cannot move the
    /// physical slot, satisfy a drain, or allow the log epoch to seal.
    pub(super) async fn prove(
        &self,
        journal: &mut Journal,
        group: Group,
        deadline: u64,
        mut release: impl FnMut(),
    ) -> Result<()> {
        let ticket = group.wal.end.ticket;
        let lsn = group.wal.end.flushed.0;
        let manager = self.replication.as_ref().and_then(|r| r.postgres_manager());
        let round = if let Some(manager) = manager.filter(|_| !group.inline.is_empty()) {
            let record = journal.record(&group)?;
            let entry = record.entry()?;
            journal.pending = Some(record);
            manager
                .ship_postgres(entry, self.ticket.clone())
                .map(|round| (manager, round))
        } else {
            None
        };
        if let Some((manager, round)) = round {
            let mut publication = Box::pin(journal.append(group));
            asyncrt::select_biased! {
                "prefer the archive when both proofs are ready";
                result = &mut publication => result?,
                completion = round.confirmation => {
                    if completion.last_seq().is_some()
                        && manager.postgres_eligible(round.epoch, round.grant) {
                        *self.peer.lock().unwrap() = Some(Credit {
                            manager, epoch: round.epoch, grant: round.grant, ticket, deadline,
                        });
                        self.metrics.peer_wins.fetch_add(1, Ordering::Relaxed);
                        release();
                    }
                    drop(completion);
                    publication.await?;
                },
            }
        } else {
            journal.append(group).await?;
        }
        journal.pending = None;
        self.metrics.last_lsn.store(lsn, Ordering::Relaxed);
        self.published(ticket);
        Ok(())
    }
}

#[cfg(test)]
pub(crate) async fn unarchived_transaction(
    ltx: &crate::ltx_repl::LtxRepl,
    cell: &str,
    epoch: u64,
) -> Result<crate::ltx_repl::ShipEntry> {
    use cellar_pglite::{archive::Wal, wal::Lsn};
    let (store, prefix) = ltx.retirement_storage();
    let mut journal = Journal::claim(store, &prefix, cell, epoch, true).await?;
    journal.begin_snapshot()?;
    let base = journal.put(vec![1]).await?;
    let start = Lsn(8192);
    journal
        .replace(
            base,
            Position {
                flushed: start,
                ticket: 0,
            },
        )
        .await?;
    let inline = vec![42; 16384];
    journal
        .record(&Group {
            wal: Wal {
                start,
                end: Position {
                    flushed: Lsn(start.0 + inline.len() as u64),
                    ticket: 1,
                },
                pieces: vec![Piece::of(&inline)?],
            },
            inline,
        })?
        .entry()
}

#[cfg(test)]
pub(crate) async fn verify_takeover(
    ltx: &crate::ltx_repl::LtxRepl,
    cell: &str,
    epoch: u64,
) -> Result<()> {
    let (store, prefix) = ltx.retirement_storage();
    let journal = Journal::claim(store, &prefix, cell, epoch, false).await?;
    let group = journal
        .tail()
        .last()
        .context("missing recovered PostgreSQL transaction")?;
    assert_eq!(group.wal.end.ticket, 1);
    assert_eq!(journal.get(&group.wal.pieces[0]).await?, vec![42; 16384]);
    Ok(())
}
