// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Which live nodes an owner streams its log to.

use super::{Member, Profile};
use crate::ownership_store::NodeLeaseWire;
use cellule_logic::fleet_placement::{spread, Follower};
use cellule_logic::log_evict::FollowerHealth;
use cellule_logic::log_tier::FollowerPolicy;
use std::collections::{BTreeMap, BTreeSet};

/// Choose the followers for `owner` in an ordinary fleet.
///
/// Every owner names its followers in its lease. The leases that a pass reads
/// to find live peers therefore also tell how many owners each peer serves.
pub(super) fn choose(
    owner: &str,
    peers: &[NodeLeaseWire],
    followers: FollowerPolicy,
    health: &FollowerHealth,
    now_ms: u64,
    mono_ms: u64,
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
    let width = |nodes: &BTreeSet<&str>| {
        let width = nodes.len().min(followers.target());
        if followers.permits(width) {
            width
        } else {
            0
        }
    };
    let ready = health.recruits(live().map(|peer| peer.node.as_str()), width, mono_ms);
    let nodes = live()
        .filter(|peer| ready.contains(peer.node.as_str()))
        .map(|peer| Follower {
            name: &peer.node,
            doubtful: health.doubtful(&peer.node, mono_ms),
            owners: owners.get(peer.node.as_str()).copied().unwrap_or(0),
        })
        .collect();
    let chosen = spread(owner, nodes, followers.target());
    live()
        .filter(|peer| chosen.contains(&peer.node.as_str()))
        .map(|peer| Member {
            node: peer.node.clone(),
            addr: peer.addr.clone(),
        })
        .collect()
}

/// The nodes from which the policy of a protected fleet may choose now.
/// `serving` are the followers of an active ensemble.
pub(super) fn candidates<'a>(
    owner: &'a str,
    peers: &'a [NodeLeaseWire],
    profile: &'a Profile,
    serving: &[Member],
    health: &FollowerHealth,
    now_ms: u64,
    mono_ms: u64,
) -> BTreeMap<&'a str, &'a NodeLeaseWire> {
    let known = || {
        peers
            .iter()
            .filter(|peer| peer.node != owner && profile.expiry(peer, now_ms).is_some())
    };
    let width = |nodes: &BTreeSet<&'a str>| {
        let nodes = nodes.iter().map(|&node| (node, false));
        profile.select(owner, nodes).len()
    };
    let mut ready = health.recruits(known().map(|peer| peer.node.as_str()), width, mono_ms);
    // An idle ensemble confirms nothing, so a member that failed before it
    // opened can still look as if it had to rest.
    ready.extend(
        known()
            .map(|peer| peer.node.as_str())
            .filter(|node| serving.iter().any(|member| member.node == *node))
            .filter(|node| !health.quarantined(node, mono_ms)),
    );
    known()
        .map(|peer| (peer.node.as_str(), peer))
        .filter(|(node, _)| ready.contains(node))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ownership_store::NodeLogWire;
    use cellule_logic::log_evict::EvictionPolicy;

    const NOW: u64 = 1_000_000;

    fn lease(node: &str, expires_ms: u64, followers: &[&str]) -> NodeLeaseWire {
        NodeLeaseWire {
            discovery: None,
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
        chosen_at(peers, health, NOW)
    }

    fn chosen_at(peers: &[NodeLeaseWire], health: &FollowerHealth, mono_ms: u64) -> Vec<String> {
        let mut names = choose(
            "owner",
            peers,
            FollowerPolicy::ORDINARY,
            health,
            NOW,
            mono_ms,
        )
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
        health.append_failed(&policy, "b", 0, NOW);
        let peers = ["a", "b", "c", "d"].map(|name| lease(name, NOW + 1, &[]));
        assert_eq!(chosen(&peers, &health), ["c", "d"]);
        assert_eq!(chosen(&peers[..2], &health), ["b"]);
        // In a fleet of three, the other follower serves alone for a while.
        assert_eq!(chosen(&peers[1..3], &health), ["c"]);
        assert_eq!(chosen_at(&peers[1..3], &health, NOW + 2_000), ["b", "c"]);
    }
}
