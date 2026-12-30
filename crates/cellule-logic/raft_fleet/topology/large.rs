// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Avoid storing the cross product of groups and replacement nodes. Choice
//! order is independent of input ordering. All schedules still go through
//! the ordinary staged verifier, with fresh ledger charges and no source credit.
use super::*;

pub(super) fn assign(
    model: &mut Model<'_>,
    kept: &[usize],
    mut counts: Vec<usize>,
    floor: usize,
    remainder: usize,
    work: &mut Work,
) -> Result<(), TopologyError> {
    let nodes = &model.view.nodes;
    let mut quotas = vec![0; nodes.len()];
    // In exactly three distinct zones or regions, each domain must carry
    // exactly one seat per history. Round within that constraint, retaining
    // the busiest nodes first. This matters for a 334/333/333 deployment.
    let mut domains = BTreeMap::new();
    for &n in kept {
        let host = &nodes[n];
        let key = if model.policy.distinct_regions {
            (host.region.as_str(), "")
        } else if model.policy.distinct_zones {
            (host.region.as_str(), host.zone.as_str())
        } else {
            ("", "")
        };
        domains.entry(key).or_insert_with(Vec::new).push(n);
    }
    if domains.len() == 3 {
        for members in domains.values() {
            let extra = model
                .groups
                .len()
                .checked_sub(floor * members.len())
                .filter(|&n| n <= members.len())
                .ok_or(TopologyError::BalanceUnproven)?;
            for (i, &n) in members.iter().enumerate() {
                quotas[n] = floor + usize::from(i < extra);
            }
        }
    } else {
        for (i, &n) in kept.iter().enumerate() {
            quotas[n] = floor + usize::from(i < remainder);
        }
    }
    let mut open = BTreeSet::new();
    for &n in model.nodes.values() {
        if counts[n] < quotas[n] && nodes[n].receives_replicas {
            open.insert((counts[n], nodes[n].ledger.scope.node.node, n));
        }
    }
    let mut growth = vec![Resources::default(); nodes.len()];
    for (g, initial) in model.initial.iter().enumerate() {
        let mut voters = *initial;
        for seat in 0..3 {
            let source = voters[seat];
            if counts[source] <= quotas[source] {
                continue;
            }
            for &(load, id, target) in &open {
                work.step()?;
                let mut trial = voters;
                trial[seat] = target;
                if voters.contains(&target)
                    || model.occupied[g].contains(&target)
                    || !model.domains(trial)
                    || !model.fits(
                        target,
                        add(
                            add(model.base[target], growth[target])?,
                            model.groups[g].peak,
                        )?,
                    )
                {
                    continue;
                }
                growth[target] = add(growth[target], model.groups[g].resident)?;
                counts[source] -= 1;
                counts[target] += 1;
                open.remove(&(load, id, target));
                if counts[target] < quotas[target] {
                    open.insert((counts[target], id, target));
                }
                voters = trial;
                break;
            }
        }
        voters.sort_by_key(|n| nodes[*n].ledger.scope.node.node);
        model.desired[g] = voters;
    }
    if counts != quotas {
        return Err(TopologyError::BalanceUnproven);
    }
    Ok(())
}

/// Group each loss once. Charge the simultaneous peak of all new copies for
/// that loss, a conservative bound for any order of its serial repairs.
pub(super) fn recover(
    model: &Model<'_>,
    occupied: &[BTreeSet<usize>],
    retained: &[Resources],
    work: &mut Work,
) -> Result<Vec<NodeRecovery>, TopologyError> {
    let nodes = &model.view.nodes;
    let mut by_node = vec![Vec::new(); nodes.len()];
    for (g, voters) in model.desired.iter().enumerate() {
        for &n in voters {
            by_node[n].push(g);
        }
    }
    let kept: Vec<_> = model
        .nodes
        .values()
        .copied()
        .filter(|&n| nodes[n].keep)
        .collect();
    let targets: Vec<_> = kept
        .iter()
        .copied()
        .filter(|&n| nodes[n].receives_replicas)
        .collect();
    let scope = |n: usize| nodes[n].ledger.scope;
    let mut result = Vec::with_capacity(kept.len());
    for (offset, failed) in kept.into_iter().enumerate() {
        let mut moves = Vec::new();
        let mut peaks = BTreeMap::new();
        let mut cursor = offset;
        for &g in &by_node[failed] {
            let group = model.groups[g];
            let mut found = false;
            for _ in 0..targets.len() {
                work.step()?;
                let target = targets[cursor % targets.len()];
                cursor += 1;
                if occupied[g].contains(&target) {
                    continue;
                }
                let trial = model.desired[g].map(|n| if n == failed { target } else { n });
                if !model.domains(trial) {
                    continue;
                }
                let total = add(*peaks.get(&target).unwrap_or(&retained[target]), group.peak)?;
                if !model.fits(target, total) {
                    continue;
                }
                peaks.insert(target, total);
                moves.push(ReplicaMove {
                    group: group.scope,
                    source: scope(failed),
                    target: scope(target),
                    after: moves.len().checked_sub(1),
                });
                found = true;
                break;
            }
            if !found {
                return Err(TopologyError::RecoveryUnproven(scope(failed).node.node));
            }
        }
        let mut peaks: Vec<_> = peaks
            .into_iter()
            .map(|(n, resources)| TopologyPeak {
                scope: scope(n),
                resources,
            })
            .collect();
        peaks.sort_by_key(|p| p.scope.node.node);
        result.push(NodeRecovery {
            failed: scope(failed),
            moves,
            peaks,
        });
    }
    Ok(result)
}
