// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Replay the supplied schedule without invoking the placement search. All
//! batches are barriers. Within a batch the complete voter sets are disjoint.
use super::*;

pub fn verify_scale_in(
    view: &TopologyView,
    policy: TopologyPolicy,
    now_ms: u64,
    max_parallel: usize,
    plan: &ScaleInPreview,
) -> Result<(), TopologyError> {
    let invalid = TopologyError::InvalidInput;
    if plan.revision != view.revision
        || plan.policy_revision != policy.revision
        || !policy.distinct_hosts
        || !(1..=4096).contains(&max_parallel)
        || plan.assignments.len() != view.groups.len()
        || plan.peaks.len() != view.nodes.len()
        || plan.search_work > policy.max_work
    {
        return Err(invalid);
    }
    let model = Model::bounded(
        view,
        policy,
        Some(&plan.assignments),
        now_ms,
        10_000,
        1_000_000,
    )?;
    let survivors = view.nodes.iter().filter(|n| n.keep).count();
    if survivors < 4
        || survivors == view.nodes.len()
        || view
            .nodes
            .iter()
            .map(|n| &n.host)
            .collect::<BTreeSet<_>>()
            .len()
            != view.nodes.len()
    {
        return Err(invalid);
    }
    let mut paths: Vec<_> = model.initial.iter().map(|v| vec![*v]).collect();
    let mut charge = model.base.clone();
    for batch in &plan.batches {
        if batch.moves.is_empty() || batch.moves.len() > max_parallel {
            return Err(invalid);
        }
        let mut touched = BTreeSet::new();
        for movement in &batch.moves {
            let g = model
                .groups
                .binary_search_by_key(&movement.group, |g| g.scope)
                .map_err(|_| invalid)?;
            let source = *model.nodes.get(&movement.source.node.node).ok_or(invalid)?;
            let target = *model.nodes.get(&movement.target.node.node).ok_or(invalid)?;
            if movement.after.is_some()
                || view.nodes[source].ledger.scope != movement.source
                || view.nodes[target].ledger.scope != movement.target
                || view.nodes[source].keep
                || !view.nodes[target].keep
                || !view.nodes[target].receives_replicas
                || model.occupied[g].contains(&target)
            {
                return Err(invalid);
            }
            let mut voters = *paths[g].last().ok_or(invalid)?;
            if !voters.iter().all(|n| touched.insert(*n)) || !touched.insert(target) {
                return Err(invalid);
            }
            let seat = voters.iter().position(|n| *n == source).ok_or(invalid)?;
            voters[seat] = target;
            if !model.domains(voters) {
                return Err(TopologyError::FailureDomains);
            }
            paths[g].push(voters);
            charge[target] = add(charge[target], model.groups[g].peak)?;
        }
    }
    // Every intermediate seat requires coverage, including replaced old seats.
    // Consume each record once in canonical (history, failed node) order.
    let mut records = plan.repairs.iter();
    let mut debits = BTreeMap::<(usize, usize), Resources>::new();
    for (g, path) in paths.iter().enumerate() {
        let id = |n: usize| view.nodes[n].ledger.scope.node.node;
        let final_voters = path.last().ok_or(invalid)?.map(id);
        if model.indices(final_voters)? != model.desired[g] {
            return Err(invalid);
        }
        let seats: BTreeSet<_> = path.iter().flatten().copied().map(id).collect();
        for &failed in &seats {
            let repair = records.next().ok_or(TopologyError::Incomplete)?;
            let target = *model.nodes.get(&repair.replacement).ok_or(invalid)?;
            if repair.group != model.groups[g].scope
                || repair.failed != failed
                || seats.contains(&repair.replacement)
                || model.occupied[g].contains(&target)
                || !view.nodes[target].keep
                || !view.nodes[target].receives_replicas
            {
                return Err(invalid);
            }
            for triple in path {
                let survivors = triple.map(|n| if id(n) == failed { target } else { n });
                if !model.domains(survivors) {
                    return Err(TopologyError::FailureDomains);
                }
            }
            let debit = debits.entry((target, model.nodes[&failed])).or_default();
            *debit = add(*debit, model.groups[g].peak)?;
        }
    }
    if records.next().is_some() {
        return Err(invalid);
    }
    let mut peak = charge.clone();
    for ((target, _), debit) in debits {
        peak[target] = peak[target].high_water(add(charge[target], debit)?);
    }
    for (&i, reported) in model.nodes.values().zip(&plan.peaks) {
        if reported.scope != view.nodes[i].ledger.scope
            || reported.resources != peak[i]
            || !model.fits(i, peak[i])
        {
            return Err(invalid);
        }
    }
    Ok(())
}
