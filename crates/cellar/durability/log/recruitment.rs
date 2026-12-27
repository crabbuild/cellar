// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Which live nodes an owner in an ordinary fleet streams its log to.
//!
//! Every owner names its followers in its lease. The leases that a pass reads
//! to find live peers therefore also tell how many owners each peer serves.

use super::Member;
use crate::ownership_store::NodeLeaseWire;
use cellar_logic::fleet_placement::{spread, Follower};
use cellar_logic::log_evict::FollowerHealth;
use std::collections::BTreeMap;

/// Choose up to `target` followers for `owner`.
pub(super) fn choose(
    owner: &str,
    peers: &[NodeLeaseWire],
    health: &FollowerHealth,
    now_ms: u64,
    mono_ms: u64,
    target: usize,
) -> Vec<Member> {
    let live = || {
        peers
            .iter()
            .filter(|peer| peer.node != owner && peer.expires_ms > now_ms)
    };
    let mut owners = BTreeMap::<&str, usize>::new();
    for log in live().filter_map(|peer| peer.log.as_ref()) {
        if log.state == "open" {
            for follower in &log.ensemble {
                *owners.entry(follower).or_default() += 1;
            }
        }
    }
    let nodes = live()
        // Only a follower that cannot serve appends at all sits out a term. A
        // gray one stays a candidate, because the latency rule can judge it
        // again and the swap rate cap is what bounds flapping.
        .filter(|peer| !health.quarantined(&peer.node, mono_ms))
        .map(|peer| Follower {
            name: &peer.node,
            doubtful: health.doubtful(&peer.node, mono_ms),
            owners: owners.get(peer.node.as_str()).copied().unwrap_or(0),
        })
        .collect();
    let chosen = spread(owner, nodes, target);
    live()
        .filter(|peer| chosen.contains(&peer.node.as_str()))
        .map(|peer| Member {
            node: peer.node.clone(),
            addr: peer.addr.clone(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ownership_store::NodeLogWire;
    use cellar_logic::log_evict::EvictionPolicy;

    const NOW: u64 = 1_000_000;

    fn lease(node: &str, expires_ms: u64, followers: &[&str]) -> NodeLeaseWire {
        NodeLeaseWire {
            profile: None,
            lineage: "lineage".into(),
            node: node.into(),
            expires_ms,
            addr: format!("{node}:8081"),
            probe_public_key: String::new(),
            peer_protocol: 1,
            paced_handoff: true,
            generation: "generation".into(),
            log: (!followers.is_empty()).then(|| NodeLogWire {
                binding: None,
                state: "open".into(),
                epoch: 1,
                ensemble: followers.iter().map(|name| (*name).to_owned()).collect(),
                tiered: 0,
                may_have_fleet_acks: false,
                claimant: None,
                claimed_ms: None,
            }),
            load: Default::default(),
        }
    }

    fn chosen(peers: &[NodeLeaseWire], health: &FollowerHealth) -> Vec<String> {
        let mut names = choose("owner", peers, health, NOW, NOW, 2)
            .into_iter()
            .map(|member| {
                assert_eq!(member.addr, format!("{}:8081", member.node));
                member.node
            })
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    #[test]
    fn only_the_followers_of_live_owners_count_as_busy() {
        let calm = ["a", "b", "e", "f"];
        let mut peers = Vec::from(calm.map(|name| lease(name, NOW + 1, &["c", "d"])));
        peers.extend(["c", "d"].map(|name| lease(name, NOW + 1, &[])));
        let gone = ["gone-1", "gone-2", "gone-3", "gone-4", "gone-5"];
        peers.extend(gone.map(|name| lease(name, NOW, &calm)));
        let names = chosen(&peers, &FollowerHealth::default());
        assert_eq!(names.len(), 2);
        assert!(
            names.iter().all(|name| calm.contains(&name.as_str())),
            "{names:?}"
        );
    }

    #[test]
    fn a_repair_does_not_count_the_log_that_it_repairs() {
        let peers = [
            lease("a", NOW + 1, &["b", "e", "c", "d"]),
            lease("b", NOW + 1, &["a", "e", "c", "d"]),
            lease("e", NOW + 1, &["a", "b", "c", "d"]),
            lease("c", NOW + 1, &["a", "b", "e"]),
            lease("d", NOW + 1, &["a", "b", "e"]),
            lease("owner", NOW + 1, &["c", "d"]),
        ];
        assert_eq!(chosen(&peers, &FollowerHealth::default()), ["c", "d"]);
    }

    #[test]
    fn a_failed_follower_is_a_last_resort_and_an_incapable_one_is_none() {
        let policy = EvictionPolicy::default();
        let mut health = FollowerHealth::default();
        health.append_incapable(&policy, "a", NOW);
        health.append_failed(&policy, "b", NOW);
        let peers = ["a", "b", "c", "d"].map(|name| lease(name, NOW + 1, &[]));
        assert_eq!(chosen(&peers, &health), ["c", "d"]);
        assert_eq!(chosen(&peers[..2], &health), ["b"]);
    }
}
