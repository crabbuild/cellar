// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Revisit peer leases during startup recovery and follower recruitment.
use crate::ownership_store::BucketOwnership;
use cellule_logic::NodeLeaseRecord;
use futures_util::StreamExt;
use std::time::Duration;

/// Peers publish leases only after predecessor recovery. The immediate
/// maintenance pass can miss them. Recheck on the next two posture ticks,
/// skipping missed deadlines so a stalled read cannot cause a burst.
pub(super) struct Recruitment {
    started: u64,
    checked: u64,
}

impl Recruitment {
    pub(super) fn new(started: u64) -> Self {
        Self {
            started,
            checked: 0,
        }
    }

    pub(super) fn due(&mut self, now: u64) -> bool {
        let tick = now.saturating_sub(self.started) / super::POSTURE_TICK_MS;
        if tick <= self.checked || tick > 2 {
            return false;
        }
        self.checked = tick;
        true
    }
}

/// Anchor early checks to the start of the wait so lease reads do not push
/// the fourth check past 250 ms. Skip missed checks instead of catching up
/// in a burst. Only the authoritative heartbeat decides claim expiry.
pub(super) fn next_claim_poll_ms(waited_from: u64, now: u64) -> u64 {
    const INTERVAL_MS: u64 = 250;
    [25, 75, 175, INTERVAL_MS]
        .into_iter()
        .map(|offset| waited_from.saturating_add(offset))
        .find(|&deadline| deadline > now)
        .unwrap_or_else(|| now.saturating_add(INTERVAL_MS))
}

#[derive(Debug)]
pub(super) struct Witnesses {
    observed_ms: u64,
    members: Vec<(String, Option<NodeLeaseRecord>)>,
}

impl std::fmt::Display for Witnesses {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("node-log recovery is waiting for witness proof")
    }
}

impl std::error::Error for Witnesses {}

impl Witnesses {
    pub(super) fn new(observed_ms: u64) -> Self {
        Self {
            observed_ms,
            members: Vec::new(),
        }
    }

    pub(super) fn observe(&mut self, member: &str, lease: Option<&NodeLeaseRecord>) {
        self.members.push((member.to_owned(), lease.cloned()));
    }

    fn returned(&self, old: Option<&NodeLeaseRecord>, current: &NodeLeaseRecord, now: u64) -> bool {
        current.expires_ms > now
            && current.peer_protocol == crate::peer_auth::PROTOCOL_VERSION
            && old.is_none_or(|old| {
                old.lineage != current.lineage
                    || old.generation != current.generation
                    || old.addr != current.addr
                    || old.expires_ms <= self.observed_ms
            })
    }

    async fn any_returned<'a, F>(&'a self, read: impl Fn(&'a str) -> F) -> bool
    where
        F: std::future::Future<Output = anyhow::Result<Option<NodeLeaseRecord>>>,
    {
        // A stalled peer's lease read must not mask a returning sibling.
        // A wake only schedules a fresh recovery pass, so this scan can
        // stop at the first positive observation in completion order.
        for group in self.members.chunks(super::recovery_members::MEMBER_READS) {
            let mut pending = futures_util::stream::FuturesUnordered::new();
            for (member, old) in group {
                let result = read(member);
                pending.push(async move { (old, result.await) });
            }
            while let Some((old, read)) = pending.next().await {
                let Ok(Some(current)) = read else { continue };
                if self.returned(old.as_ref(), &current, crate::ownership_store::now_ms()) {
                    return true;
                }
            }
        }
        false
    }
}

pub(super) async fn wait(error: &anyhow::Error, ownership: &BucketOwnership, backoff: Duration) {
    let Some(witnesses) = error.downcast_ref::<Witnesses>() else {
        crate::asyncrt::sleep(backoff).await;
        return;
    };
    // Check the exact records used by the failed proof, including a change
    // between that failure and this wait. Heartbeats of an already-live peer
    // do not reset backoff. Read failures/absence cannot supply a wake signal.
    // The timeout includes all reads; no detached task survives cancellation.
    let _ = crate::asyncrt::timeout(backoff, async {
        loop {
            if witnesses
                .any_returned(|member| ownership.read_node_lease(member))
                .await
            {
                return;
            }
            crate::asyncrt::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    #[test]
    fn recruitment_skips_the_immediate_tick_and_stops_after_two_probes() {
        let mut checks = super::Recruitment::new(10_000);
        let due: Vec<_> = [0, 249, 250, 251, 500, 749, 750, 1_000, 30_000]
            .into_iter()
            .filter(|ms| checks.due(10_000 + ms))
            .collect();
        assert_eq!(due, [250, 500]);
    }

    #[test]
    fn delayed_recruitment_does_not_catch_up() {
        let mut checks = super::Recruitment::new(0);
        assert!(checks.due(600));
        assert!(!checks.due(601));
        assert!(!checks.due(850));
    }

    #[test]
    fn claim_observation_backs_off_to_four_reads_per_second() {
        let start = 1_000;
        let mut now = start;
        for offset in [25, 75, 175, 250, 500, 750, 1_000] {
            now = next_claim_poll_ms(start, now);
            assert_eq!(now, start + offset);
        }
    }

    #[test]
    fn claim_reads_consume_the_early_wait_budget_but_not_the_steady_interval() {
        let start = 1_000;
        // The first three reads finish 10, 20 and 30 ms after their deadlines.
        assert_eq!(next_claim_poll_ms(start, start + 35), start + 75);
        assert_eq!(next_claim_poll_ms(start, start + 95), start + 175);
        assert_eq!(next_claim_poll_ms(start, start + 205), start + 250);
        assert_eq!(next_claim_poll_ms(start, start + 280), start + 530);
    }

    #[test]
    fn stalled_claim_reads_skip_missed_deadlines() {
        let start = 1_000;
        assert_eq!(next_claim_poll_ms(start, start + 110), start + 175);
        assert_eq!(next_claim_poll_ms(start, start + 175), start + 250);
        assert_eq!(next_claim_poll_ms(start, start + 600), start + 850);
    }

    use super::*;
    use crate::{asyncrt::ExecutionDomain, bucket::Bucket, ownership_store::NodeLeaseWire};

    fn record(generation: &str, expires_ms: u64) -> NodeLeaseWire {
        NodeLeaseWire {
            discovery: None,
            profile: None,
            lineage: "11111111111111111111111111111111".into(),
            node: "witness".into(),
            addr: "127.0.0.1:1234".into(),
            expires_ms,
            probe_public_key: String::new(),
            peer_protocol: crate::peer_auth::PROTOCOL_VERSION,
            paced_handoff: false,
            generation: generation.into(),
            log: None,
            load: Default::default(),
        }
    }

    async fn fixture(
        bucket: &Bucket,
        old: &NodeLeaseWire,
    ) -> anyhow::Result<(BucketOwnership, anyhow::Error)> {
        bucket
            .put("nodes/witness.json", serde_json::to_vec(old)?)
            .await?;
        let ownership = BucketOwnership::new(
            bucket.clone(),
            bucket.clone(),
            "recoverer".into(),
            "generation".into(),
        );
        let prior = ownership.read_node_lease("witness").await?;
        let mut witnesses = Witnesses::new(crate::ownership_store::now_ms());
        witnesses.observe("witness", prior.as_ref());
        Ok((
            ownership,
            anyhow::anyhow!("original recovery still needs real proof").context(witnesses),
        ))
    }

    #[tokio::test]
    async fn lease_return_before_wait_wakes_without_waiting_for_ttl() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain
            .run(async {
                let bucket = Bucket::open_dev(&directory.path().join("store.sqlite"))?;
                for change in ["generation", "address", "lineage", "renewed"] {
                    let old = record("old", if change == "renewed" { 1 } else { u64::MAX });
                    let (ownership, error) = fixture(&bucket, &old).await?;
                    let mut current = record("old", u64::MAX);
                    match change {
                        "generation" => current.generation = "new".into(),
                        "address" => current.addr = "127.0.0.1:2345".into(),
                        "lineage" => current.lineage = "22222222222222222222222222222222".into(),
                        _ => {}
                    }
                    bucket
                        .put("nodes/witness.json", serde_json::to_vec(&current)?)
                        .await?;
                    crate::asyncrt::timeout(
                        Duration::from_secs(1),
                        wait(&error, &ownership, Duration::from_secs(30)),
                    )
                    .await?;
                    // Waking only changes scheduling. It cannot write or seal either
                    // node's state, or turn the original failure into success.
                    assert!(format!("{error:#}").contains("still needs real proof"));
                    assert!(bucket.get("nodes/recoverer.json").await?.is_none());
                    assert!(ownership
                        .read_node_lease("witness")
                        .await?
                        .unwrap()
                        .log_state
                        .is_none());
                }
                anyhow::Ok(())
            })
            .await?;
        domain.shutdown().await;
        result
    }

    #[tokio::test]
    async fn stalled_first_lookup_cannot_hide_a_returning_sibling() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain
            .run(async {
                let bucket = Bucket::open_dev(&directory.path().join("store.sqlite"))?;
                let (ownership, _) = fixture(&bucket, &record("new", u64::MAX)).await?;
                let mut witnesses = Witnesses::new(crate::ownership_store::now_ms());
                witnesses.observe("slow", None);
                witnesses.observe("witness", None);
                let slot = tokio::sync::Semaphore::new(1);
                let started = &tokio::sync::Notify::new();
                let slot_ref = &slot;
                let owner = &ownership;
                let returned = witnesses.any_returned(|member| async move {
                    if member == "slow" {
                        let _guard = slot_ref.try_acquire()?;
                        started.notify_one();
                        return std::future::pending().await;
                    }
                    started.notified().await;
                    assert_eq!(slot_ref.available_permits(), 0);
                    owner.read_node_lease(member).await
                });
                assert!(crate::asyncrt::timeout(Duration::from_secs(2), returned).await?);
                assert_eq!(slot.available_permits(), 1);
                anyhow::Ok(())
            })
            .await?;
        domain.shutdown().await;
        result
    }

    #[tokio::test]
    async fn unchanged_heartbeat_absence_and_invalid_reads_preserve_backoff() -> anyhow::Result<()>
    {
        let directory = tempfile::tempdir()?;
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain
            .run(async {
                let bucket = Bucket::open_dev(&directory.path().join("store.sqlite"))?;
                for mode in ["heartbeat", "missing", "corrupt", "expired", "protocol"] {
                    let (ownership, error) = fixture(&bucket, &record("old", u64::MAX - 1)).await?;
                    let mut current = record("old", u64::MAX);
                    match mode {
                        "missing" => bucket.delete("nodes/witness.json").await?,
                        "corrupt" => {
                            bucket
                                .put("nodes/witness.json", b"bad metadata".to_vec())
                                .await?
                        }
                        _ => {
                            if mode == "expired" {
                                current.generation = "new".into();
                                current.expires_ms = 1;
                            }
                            if mode == "protocol" {
                                current.generation = "new".into();
                                current.peer_protocol = 2;
                            }
                            bucket
                                .put("nodes/witness.json", serde_json::to_vec(&current)?)
                                .await?;
                        }
                    }
                    let start = crate::asyncrt::mono_ms();
                    wait(&error, &ownership, Duration::from_millis(40)).await;
                    assert!(
                        crate::asyncrt::mono_ms().saturating_sub(start) >= 40,
                        "{mode} interrupted backoff without a returning witness"
                    );
                }
                anyhow::Ok(())
            })
            .await?;
        domain.shutdown().await;
        result
    }

    #[tokio::test]
    async fn untagged_errors_preserve_backoff() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain
            .run(async {
                let bucket = Bucket::open_dev(&directory.path().join("store.sqlite"))?;
                let (ownership, _) = fixture(&bucket, &record("new", u64::MAX)).await?;
                let start = crate::asyncrt::mono_ms();
                wait(
                    &anyhow::anyhow!("live predecessor refusal"),
                    &ownership,
                    Duration::from_millis(40),
                )
                .await;
                assert!(crate::asyncrt::mono_ms().saturating_sub(start) >= 40);
                anyhow::Ok(())
            })
            .await?;
        domain.shutdown().await;
        result
    }
}
