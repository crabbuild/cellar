// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Fetch independent follower snapshots concurrently, then consume each group
//! in ensemble order. Only the gather owns the recovery heartbeat and row spool.
use super::{
    bundle_budget, log_tier, mono_ms, recovery_rows, startup_retry, tail_stream, ClaimBeat,
    NodeLogManager, PeerHttpError, SealReq, SealResp, TailRange, TailReq,
};
use anyhow::{Context, Result};
use cellule_logic::NodeLeaseRecord;
use futures_util::future::join_all;
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::{collections::BTreeSet, future::Future, sync::Arc, time::Duration};
use tracing::warn;

// Bound simultaneous streams and temporary snapshots even for a larger
// recorded ensemble. Finish the group before merging so a slow disk merge
// cannot leave a sibling's socket unpolled past its idle deadline.
pub(super) const MEMBER_READS: usize = 2;

/// How long a recovery waits for the other members once it has one complete
/// log. Every member holds every acknowledged frame, so the others can only
/// add frames that nobody was told about, and one of them may be frozen.
const STRAGGLER_GRACE: Duration = Duration::from_secs(2);

fn windows(ensemble: &BTreeSet<String>) -> impl Iterator<Item = Vec<&str>> {
    let mut members = ensemble.iter().map(String::as_str);
    std::iter::from_fn(move || {
        let group: Vec<_> = members.by_ref().take(MEMBER_READS).collect();
        (!group.is_empty()).then_some(group)
    })
}

enum Evidence {
    Complete,
    // A different epoch, known gap or long-expired unreachable member can
    // contribute to a loss diagnostic, never permission to seal.
    Unavailable,
    Undecided,
}

struct Observation {
    lease: Option<NodeLeaseRecord>,
    evidence: Evidence,
    tail: Option<tail_stream::Snapshot>,
    seal_ms: u64,
    transfer_ms: u64,
}

/// Read a group at the same time and answer in its order. `None` stands for a
/// member that was still silent when the recovery stopped waiting for it.
async fn observe_group<F: Future<Output = Observation>>(
    reads: impl Iterator<Item = F>,
    mut complete: bool,
) -> Vec<Option<Observation>> {
    let mut pending: FuturesUnordered<_> = reads
        .enumerate()
        .map(|(index, read)| async move { (index, read.await) })
        .collect();
    let mut observed = Vec::new();
    observed.resize_with(pending.len(), || None);
    let mut deadline = None;
    loop {
        if complete && deadline.is_none() {
            deadline = Some(mono_ms().saturating_add(STRAGGLER_GRACE.as_millis() as u64));
        }
        let next = match deadline {
            None => pending.next().await,
            Some(deadline) => crate::asyncrt::timeout_at(deadline, pending.next())
                .await
                .unwrap_or(None),
        };
        let Some((index, observation)) = next else {
            return observed;
        };
        complete |= matches!(observation.evidence, Evidence::Complete);
        observed[index] = Some(observation);
    }
}

pub(super) struct Gather {
    pub rows: recovery_rows::Rows,
    pub complete: usize,
    pub inconclusive: usize,
    pub witnesses: startup_retry::Witnesses,
    // Successful peer operations can overlap. The caller measures the
    // elapsed time of the whole gather separately as members_ms.
    pub seal_ms: u64,
    pub transfer_ms: u64,
}

fn classify(dead: &str, member: &str, epoch: u64, seal: &SealResp, range: TailRange) -> Evidence {
    if seal.held_fragment_epoch != Some(epoch) {
        return Evidence::Unavailable;
    }
    if range.fragment_epoch == epoch && seal.base == Some(range.base) && range.end == seal.end {
        if !range.complete {
            warn!(
                dead,
                member,
                base = range.base,
                end = range.end,
                "sealed follower returned an incomplete tail"
            );
            return Evidence::Unavailable;
        }
        if seal.fragment_epoch == epoch {
            return Evidence::Complete;
        }
    }
    warn!(dead, member, base=?seal.base, end=seal.end, tail_epoch=range.fragment_epoch,
        tail_base=range.base, tail_end=range.end, tail_complete=range.complete,
        "sealed follower returned inconsistent tail metadata");
    Evidence::Undecided
}

impl NodeLogManager {
    async fn post_tail(
        &self,
        member: &str,
        addr: &str,
        leader: &str,
        budget: &bundle_budget::Scope,
    ) -> Result<tail_stream::Snapshot> {
        let io = crate::asyncrt::timeout(
            Duration::from_secs(10),
            self.transport.open_stream(member, addr, "/peer/log/tail"),
        )
        .await
        .context("tail upgrade deadline")??;
        let (filesystem, directory) = self.ltx.recovery_scratch();
        // Each receive owns its own cancellation flag. A failed peer must
        // not cancel the disk work of a sibling that can supply the proof.
        tail_stream::receive(
            io,
            &TailReq {
                leader: leader.to_owned(),
            },
            budget.filesystem(filesystem),
            directory,
            Arc::default(),
        )
        .await
    }

    async fn sealed_member(
        &self,
        dead: &str,
        epoch: u64,
        member: &str,
        now: u64,
        budget: &bundle_budget::Scope,
    ) -> Observation {
        let mut observed = Observation {
            lease: self.ownership.read_node_lease(member).await.ok().flatten(),
            evidence: Evidence::Undecided,
            tail: None,
            seal_ms: 0,
            transfer_ms: 0,
        };
        let Some(lease) = &observed.lease else {
            return observed;
        };
        let seal = SealReq {
            leader: dead.to_owned(),
            epoch,
        };
        let seal_started = mono_ms();
        let sealed = match self
            .post::<_, SealResp>(member, &lease.addr, "/peer/log/seal", &seal)
            .await
        {
            Ok(sealed) => sealed,
            Err(error) => {
                // A restarting peer may serve intact fragments before it
                // renews its lease. Even an HTTP error proves it answered.
                let answered = error.downcast_ref::<PeerHttpError>().is_some()
                    || error.downcast_ref::<serde_json::Error>().is_some();
                let grace = self.ownership.lease_ttl_ms().saturating_mul(3).max(20_000);
                if !answered && lease.expires_ms.saturating_add(grace) < now {
                    observed.evidence = Evidence::Unavailable;
                }
                return observed;
            }
        };
        observed.seal_ms = mono_ms().saturating_sub(seal_started);
        if sealed.held_fragment_epoch.is_none() {
            return observed;
        }
        // A seal alone never certifies a witness. Require a verified tail
        // from this same member and compare both descriptions of its range.
        let transfer_started = mono_ms();
        match self.post_tail(member, &lease.addr, dead, budget).await {
            Ok(tail) => {
                observed.transfer_ms = mono_ms().saturating_sub(transfer_started);
                observed.evidence = classify(dead, member, epoch, &sealed, tail.range());
                observed.tail = Some(tail);
            }
            Err(error) => {
                warn!(member, dead, epoch, %error, "recovery could not read a sealed member's tail")
            }
        }
        observed
    }

    pub(super) async fn gather_sealed_members(
        &self,
        dead: &str,
        record: &log_tier::LogRecord,
        now: u64,
        beat: &mut ClaimBeat,
        budget: &bundle_budget::Scope,
        mut rows: recovery_rows::Rows,
    ) -> Result<Gather> {
        let mut witnesses = startup_retry::Witnesses::new(now);
        let mut complete = 0;
        let mut inconclusive = 0;
        let mut seal_ms = 0u64;
        let mut transfer_ms = 0u64;
        for group in windows(&record.ensemble) {
            self.beat_claim(dead, beat).await?;
            let reads = group
                .iter()
                .map(|member| self.sealed_member(dead, record.epoch, member, now, budget));
            // The outer wait covers lease reads and seals as well as tails.
            // Ownership loss drops every in-flight future in the group.
            let observations = self
                .recovery_wait(rows.cancellation(), Some((dead, beat)), async {
                    Ok(observe_group(reads, complete > 0).await)
                })
                .await?;
            for (member, observed) in group.into_iter().zip(observations) {
                let Some(observed) = observed else {
                    warn!(
                        dead,
                        member, "recovery has a complete log and leaves out a silent member"
                    );
                    witnesses.observe(member, None);
                    inconclusive += 1;
                    continue;
                };
                seal_ms = seal_ms.saturating_add(observed.seal_ms);
                transfer_ms = transfer_ms.saturating_add(observed.transfer_ms);
                witnesses.observe(member, observed.lease.as_ref());
                match observed.evidence {
                    Evidence::Complete => complete += 1,
                    Evidence::Undecided => inconclusive += 1,
                    Evidence::Unavailable => {}
                }
                // Keep readable rows even from a non-certifying member. The
                // caller still requires complete evidence before publication.
                if let Some(tail) = observed.tail {
                    rows = self
                        .recovery_io(rows.cancellation(), Some((dead, beat)), move || {
                            tail.gather_into(
                                rows,
                                recovery_rows::Priority::Preferred,
                                recovery_rows::Duplicates::Last,
                                None,
                            )
                        })
                        .await?;
                }
            }
        }
        Ok(Gather {
            rows,
            complete,
            inconclusive,
            witnesses,
            seal_ms,
            transfer_ms,
        })
    }

    pub(super) async fn gather_live_members(
        &self,
        cell: &str,
        record: &log_tier::LogRecord,
        budget: &bundle_budget::Scope,
        mut rows: recovery_rows::Rows,
    ) -> Result<(recovery_rows::Rows, usize)> {
        let mut complete = 0;
        for group in windows(&record.ensemble) {
            let reads = group.iter().map(|&member| async move {
                let lease = self
                    .ownership
                    .read_node_lease(member)
                    .await?
                    .context("missing member lease")?;
                self.post_tail(member, &lease.addr, &self.session, budget)
                    .await
            });
            let snapshots = join_all(reads).await;
            for (member, result) in group.into_iter().zip(snapshots) {
                let tail = match result {
                    Ok(tail) => tail,
                    Err(error) => {
                        warn!(cell, member, %error, "live-session fold could not read a follower tail");
                        continue;
                    }
                };
                let range = tail.range();
                if range.fragment_epoch != record.epoch {
                    warn!(
                        cell,
                        member,
                        record_epoch = record.epoch,
                        tail_epoch = range.fragment_epoch,
                        "live-session fold received a different fragment epoch"
                    );
                    continue;
                }
                if range.complete {
                    complete += 1;
                } else {
                    warn!(
                        cell,
                        member,
                        base = range.base,
                        end = range.end,
                        "live-session fold rejected an incomplete follower tail"
                    );
                }
                let cell = cell.to_owned();
                rows = self
                    .recovery_io(rows.cancellation(), None, move || {
                        tail.gather_into(
                            rows,
                            recovery_rows::Priority::Fallback,
                            recovery_rows::Duplicates::First,
                            Some(&cell),
                        )
                    })
                    .await?;
            }
        }
        Ok((rows, complete))
    }
}

#[cfg(test)]
#[path = "recovery_members_tests.rs"]
mod tests;
