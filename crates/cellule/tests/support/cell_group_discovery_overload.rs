// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Saturate one real resolver while continuing to challenge the other services.
//! The ordinary hot and uniform gates run immediately after this exercise.
use super::{super::super::FleetServiceDialError, ApplicationProbe, AssignmentLoad};
use crate::asyncrt::{mono_ms, sleep_until};
use anyhow::{ensure, Context, Result};

const BURSTS: usize = 600;
const INTERVAL_MS: u64 = 100;
const HOT: usize = 64;
const UNIFORM: usize = 64;
const SLOTS: usize = 32;

pub(super) fn enabled() -> Result<bool> {
    match std::env::var("CELLULE_TEST_DISCOVERY_OVERLOAD") {
        Ok(value) if value == "1" => Ok(true),
        Err(std::env::VarError::NotPresent) => Ok(false),
        _ => anyhow::bail!("expected CELLULE_TEST_DISCOVERY_OVERLOAD=1 or unset"),
    }
}

impl AssignmentLoad {
    pub(super) async fn sustain_overload(
        &self,
        mode: &str,
        check: impl Fn() -> Result<()>,
    ) -> Result<serde_json::Value> {
        ensure!(self.targets.len() == 996 && self.batch && self.shared);
        let before = self.catalog.object_traffic();
        let mut completion = Vec::with_capacity(BURSTS);
        let start = mono_ms();
        let mut check_max_ms = 0;
        for turn in 0..BURSTS {
            let scheduled = start + turn as u64 * INTERVAL_MS;
            sleep_until(scheduled).await;
            let targets = self.targets.clone();
            let burst = async move {
                // No outer semaphore or retry. Every excess dial must be
                // refused by the resolver, not by a timeout or TLS failure.
                let calls = (0..HOT + UNIFORM).map(|index| {
                    // The independent repair probe continuously checks index
                    // zero. Keep it in the uniform rotation and saturate a
                    // different resolver so that probe must still succeed.
                    let id = if index < HOT {
                        targets.len() - 1
                    } else {
                        (turn * UNIFORM + index - HOT) % (targets.len() - 1)
                    };
                    let (resolver, address, peer) = &targets[id];
                    ApplicationProbe::assign(resolver, *address, *peer)
                });
                let mut rejected = 0;
                for (index, result) in futures_util::future::join_all(calls)
                    .await
                    .into_iter()
                    .enumerate()
                {
                    if let Err(error) = result {
                        if index < HOT
                            && matches!(
                                error.downcast_ref::<FleetServiceDialError>(),
                                Some(FleetServiceDialError::Overloaded)
                            )
                        {
                            rejected += 1;
                        } else {
                            return Err(error.context(format!("burst {turn} dial {index}")));
                        }
                    }
                }
                ensure!(
                    rejected == HOT - SLOTS,
                    "burst {turn} rejected {rejected} hot dials"
                );
                Ok::<_, anyhow::Error>(())
            };
            self.domain.spawn_on(&self.remote, burst)?.await??;
            let elapsed = mono_ms().saturating_sub(scheduled);
            ensure!(elapsed < 2000, "burst {turn} fell behind by {elapsed} ms");
            completion.push(elapsed);
            if (turn + 1) % 10 == 0 {
                let started = mono_ms();
                check().with_context(|| format!("overload burst {turn}"))?;
                check_max_ms = check_max_ms.max(mono_ms().saturating_sub(started));
            }
        }
        sleep_until(start + BURSTS as u64 * INTERVAL_MS).await;
        let elapsed = mono_ms() - start;
        let after = self.catalog.object_traffic();
        let a = after.batches;
        let b = before.batches;
        let puts = a.puts - b.puts;
        ensure!((60_000..=62_000).contains(&elapsed));
        ensure!(puts > 0 && puts == a.conditional_puts - b.conditional_puts);
        ensure!(
            a.failures == b.failures && a.cancelled == b.cancelled && a.conflicts == b.conflicts
        );
        ensure!(
            after.individual.puts == before.individual.puts
                && after.authority.puts == before.authority.puts,
            "unexpected authority or individual heartbeat writes during overload"
        );
        completion.sort_unstable();
        Ok(serde_json::json!({
            "mode": mode, "elapsed_ms": elapsed, "bursts": BURSTS,
            "hot_verified": SLOTS * BURSTS, "overloaded": (HOT - SLOTS) * BURSTS,
            "uniform_verified": UNIFORM * BURSTS,
            "burst_p99_ms": completion[BURSTS * 99 / 100 - 1],
            "burst_max_ms": completion[BURSTS - 1], "check_max_ms": check_max_ms,
            "availability_gets": a.gets - b.gets, "availability_heads": a.heads - b.heads,
            "historical_gets": a.historical_gets - b.historical_gets,
            "historical_heads": a.historical_heads - b.historical_heads,
            "read_bytes": a.read_bytes - b.read_bytes, "puts": puts,
            "authority_puts": after.authority.puts - before.authority.puts,
        }))
    }
}
