// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
use super::*;

#[test]
fn protected_fleet_excludes_stale_topology_and_reused_disk_names() -> anyhow::Result<()> {
    let policy = FleetDurabilityPolicy {
        revision: 1,
        minimum_followers: 1,
        target_followers: 1,
        distinct_zones: true,
        observation_ms: 50,
        max_rows: 10,
        max_bytes: 1024,
        max_age_ms: 100,
        nodes: ["a", "b"]
            .into_iter()
            .enumerate()
            .map(|(i, n)| {
                (
                    n.into(),
                    FleetDisk {
                        host: n.into(),
                        zone: n.into(),
                        region: "region".into(),
                        disk: format!("{:032x}", i + 1),
                    },
                )
            })
            .collect(),
    };
    let mut stale = policy.clone();
    stale.nodes.get_mut("b").unwrap().zone = "old-zone".into();
    let profile = Profile {
        digest: policy.digest()?,
        policy,
        followers: FollowerPolicy::new(1, 1).unwrap(),
        spool: Default::default(),
        commit_buffers: crate::replication_work::Pool::new(1),
    };
    let mut lease = NodeLeaseWire {
        node: "b".into(),
        addr: "worker".into(),
        profile: Some(profile.digest.clone()),
        lineage: profile.policy.nodes["b"].disk.clone(),
        peer_protocol: crate::peer_auth::PROTOCOL_VERSION,
        generation: "generation".into(),
        expires_ms: 200,
        probe_public_key: String::new(),
        paced_handoff: true,
        log: None,
        load: Default::default(),
    };
    lease.load.sampled_ms = 100;
    assert_eq!(profile.expiry(&lease, 100), Some(150));
    assert_eq!(profile.expiry(&lease, 99), None);
    assert_eq!(profile.expiry(&lease, 150), None);
    lease.load.pressured = true;
    assert_eq!(profile.expiry(&lease, 101), None);
    lease.load.pressured = false;
    lease.load.draining = Some(true);
    assert_eq!(profile.expiry(&lease, 101), None);
    lease.load.draining = Some(false);
    for digest in [None, Some(stale.digest()?)] {
        lease.profile = digest;
        assert_eq!(profile.expiry(&lease, 101), None);
    }
    lease.profile = Some(profile.digest.clone());
    lease.lineage = "f".repeat(32);
    assert_eq!(profile.expiry(&lease, 101), None);
    Ok(())
}
