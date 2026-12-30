// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Conservative scale-in preview. Keep valid seats and reserve every new
//! copy at peak, even after settlement. A sparse repair matrix represents
//! simultaneous loss of all seats on one host, one scenario at a time.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScaleInBatch {
    /// No two moves touch the same voter or target. Wait for *all* terminal
    /// receipts before advancing to the next batch.
    pub moves: Vec<ReplicaMove>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScaleInRepair {
    pub group: GroupHistory,
    pub failed: NodeId,
    pub replacement: NodeId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScaleInPreview {
    pub revision: [u8; 32],
    pub policy_revision: u64,
    pub assignments: Vec<TopologyTarget>,
    pub batches: Vec<ScaleInBatch>,
    /// One replacement per group and failed host across every stable prefix.
    /// A joint change must be reconciled first, never stack changes.
    pub repairs: Vec<ScaleInRepair>,
    /// Physical baseline plus all copy peaks and the component-wise maximum
    /// across mutually exclusive single-host repair scenarios.
    pub peaks: Vec<TopologyPeak>,
    pub search_work: u64,
}

/// Preview direct replacements on a fleet with exactly one node per host.
/// Bounded greedy search may return SearchExhausted or BalanceUnproven for a
/// feasible layout. Does not alter the catalog's limits or grant a permit.
pub fn preview_scale_in(
    view: &TopologyView,
    policy: TopologyPolicy,
    now_ms: u64,
    max_parallel: usize,
) -> Result<ScaleInPreview, TopologyError> {
    if !(1..=4096).contains(&max_parallel) || !policy.distinct_hosts {
        return Err(TopologyError::InvalidPolicy);
    }
    let model = Model::bounded(view, policy, None, now_ms, 10_000, 1_000_000)?;
    let mut hosts = BTreeSet::new();
    let mut ring = Vec::new();
    let zone = |n: usize| (view.nodes[n].region.as_str(), view.nodes[n].zone.as_str());
    let mut local = BTreeMap::new();
    for &index in model.nodes.values() {
        let n = &view.nodes[index];
        if !hosts.insert(&n.host) {
            return Err(TopologyError::FailureDomains);
        }
        if n.keep && n.receives_replicas {
            ring.push(index);
            local
                .entry(zone(index))
                .or_insert_with(|| (0, Vec::new()))
                .1
                .push(index);
        }
    }
    if view.nodes.iter().filter(|n| n.keep).count() < 4
        || view.nodes.iter().all(|n| n.keep)
        || ring.is_empty()
    {
        return Err(TopologyError::InvalidInput);
    }
    let mut work = Work {
        used: 0,
        limit: policy.max_work,
    };
    let mut peaks = model.base.clone();
    let mut batches: Vec<ScaleInBatch> = Vec::new();
    let mut busy: Vec<BTreeSet<usize>> = Vec::new();
    let mut first_open = 0;
    let mut assignments = Vec::with_capacity(model.groups.len());
    let mut paths = Vec::with_capacity(model.groups.len());
    let mut cursor = 0;
    let scope = |i: usize| view.nodes[i].ledger.scope;
    let id = |i| scope(i).node.node;
    for (g, group) in model.groups.iter().enumerate() {
        let mut voters = model.initial[g];
        let mut path = vec![voters];
        let mut earliest = 0;
        for seat in 0..3 {
            let source = voters[seat];
            if view.nodes[source].keep {
                continue;
            }
            let mut found = None;
            // Preserve the departing seat's domain when possible. The
            // fallback ring still checks every intermediate triple.
            let preferred =
                local
                    .get_mut(&zone(source))
                    .into_iter()
                    .flat_map(|(start, members)| {
                        (0..members.len()).map(move |_| {
                            let n = members[*start];
                            *start = (*start + 1) % members.len();
                            n
                        })
                    });
            let fallback = (0..ring.len()).map(|_| {
                let n = ring[cursor];
                cursor = (cursor + 1) % ring.len();
                n
            });
            for target in preferred.chain(fallback) {
                work.step()?;
                if model.occupied[g].contains(&target) || voters.contains(&target) {
                    continue;
                }
                let mut trial = voters;
                trial[seat] = target;
                let total = add(peaks[target], group.peak)?;
                if model.domains(trial) && model.fits(target, total) {
                    found = Some((target, total, trial));
                    break;
                }
            }
            let (target, total, trial) = found.ok_or(TopologyError::BalanceUnproven)?;
            peaks[target] = total;
            let touched = [voters[0], voters[1], voters[2], target];
            let mut batch = first_open.max(earliest);
            while batch < batches.len()
                && (batches[batch].moves.len() == max_parallel
                    || touched.iter().any(|n| busy[batch].contains(n)))
            {
                work.step()?;
                batch += 1;
            }
            earliest = batch + 1;
            if batch == batches.len() {
                busy.push(BTreeSet::new());
                batches.push(ScaleInBatch { moves: Vec::new() });
            }
            batches[batch].moves.push(ReplicaMove {
                group: group.scope,
                source: scope(source),
                target: scope(target),
                after: None,
            });
            busy[batch].extend(touched);
            // Never place a move into a full batch, even if a conflict caused
            // an earlier batch to remain partially occupied.
            while first_open < batches.len() && batches[first_open].moves.len() == max_parallel {
                first_open += 1;
            }
            voters = trial;
            path.push(voters);
        }
        assignments.push(TopologyTarget {
            group: group.scope,
            voters: voters.map(id),
        });
        paths.push(path);
    }
    // Reserve one repair per affected group per failure. Every replacement
    // must be valid at every prefix where that voter is present. Neither a
    // displaced source nor a future learner can be reused as a spare.
    let mut scenarios = BTreeMap::new();
    let mut maximum = vec![Resources::default(); view.nodes.len()];
    let mut repairs = Vec::new();
    let mut cursors = vec![0; view.nodes.len()];
    for (g, path) in paths.iter().enumerate() {
        let group = model.groups[g];
        let touched: BTreeSet<_> = path.iter().flatten().copied().collect();
        let mut failures: Vec<_> = touched.iter().copied().collect();
        failures.sort_by_key(|&n| id(n));
        for failed in failures {
            let mut found = None;
            for _ in 0..ring.len() {
                work.step()?;
                let target = ring[cursors[failed]];
                cursors[failed] = (cursors[failed] + 1) % ring.len();
                if touched.contains(&target) || model.occupied[g].contains(&target) {
                    continue;
                }
                if !path.iter().all(|voters| {
                    !voters.contains(&failed)
                        || model.domains(voters.map(|n| if n == failed { target } else { n }))
                }) {
                    continue;
                }
                let prior = scenarios
                    .get(&(failed, target))
                    .copied()
                    .unwrap_or_default();
                let growth = add(prior, group.peak)?;
                if model.fits(target, add(peaks[target], growth)?) {
                    found = Some((target, growth));
                    break;
                }
            }
            let (target, growth) =
                found.ok_or_else(|| TopologyError::RecoveryUnproven(id(failed)))?;
            scenarios.insert((failed, target), growth);
            maximum[target] = maximum[target].high_water(growth);
            repairs.push(ScaleInRepair {
                group: group.scope,
                failed: id(failed),
                replacement: id(target),
            });
        }
    }
    let peaks = model
        .nodes
        .values()
        .map(|&n| {
            Ok(TopologyPeak {
                scope: scope(n),
                resources: add(peaks[n], maximum[n])?,
            })
        })
        .collect::<Result<_, TopologyError>>()?;
    Ok(ScaleInPreview {
        revision: view.revision,
        policy_revision: policy.revision,
        assignments,
        batches,
        repairs,
        peaks,
        search_work: work.used,
    })
}
