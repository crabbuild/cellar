// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Protected placement, with a deployment limit of 256 nodes.
use crate::log_tier::FollowerPolicy;

#[derive(Clone, Copy, Debug)]
pub struct Candidate<'a> {
    pub name: &'a str,
    pub host: &'a str,
    pub region: &'a str,
    pub zone: &'a str,
    pub disk: &'a str,
    pub retained: bool,
}

impl Candidate<'_> {
    fn separate(self, other: Self, zones: bool) -> bool {
        self.name != other.name
            && self.disk != other.disk
            && self.host != other.host
            && (!zones || (self.region, self.zone) != (other.region, other.zone))
    }
}

/// Consider all pairs, so a high ranked single candidate cannot mask a
/// legal pair. Preserve a legal installed set at equal width.
pub fn select<'a>(
    owner: Candidate<'a>,
    candidates: &[Candidate<'a>],
    policy: FollowerPolicy,
    zones: bool,
) -> Vec<&'a str> {
    if candidates.len() > 255 {
        return Vec::new();
    }
    let mut eligible = candidates
        .iter()
        .copied()
        .filter(|c| owner.separate(*c, zones))
        .collect::<Vec<_>>();
    eligible.sort_by_key(|c| (!c.retained, c.name));
    if policy.target() == 2 {
        for (i, first) in eligible.iter().enumerate() {
            if let Some(second) = eligible[i + 1..]
                .iter()
                .find(|second| first.separate(**second, zones))
            {
                return vec![first.name, second.name];
            }
        }
    }
    if policy.minimum() == 1 {
        return eligible.first().map(|c| c.name).into_iter().collect();
    }
    Vec::new()
}
