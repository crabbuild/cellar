// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One private EC2 instance per managed counter node. The managed directory
//! discovers new peers on admission, so the original five never need a restart.
use super::*;
use cellar::raft::hosting::FleetCapacityAttestation;
use serde::{Deserialize, Serialize};
use std::net::Ipv4Addr;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Host {
    pub node: u8,
    /// A separate fresh fleet can start balanced on ten nodes for comparison.
    #[serde(default)]
    pub start_balanced: bool,
    pub ip: Ipv4Addr,
    pub bucket: String,
    pub zone: String,
    pub cpu_millis: u32,
    pub memory_bytes: u64,
    pub available_bytes: u64,
    pub used_memory_bytes: u64,
    pub evidence: [u8; 32],
}

impl Host {
    pub fn peer(&self, local: u8, count: u8) -> Result<RaftPeerNode> {
        ensure!(self.node == local && (1..=count).contains(&local));
        ensure!(self.ip.is_private() && self.zone.starts_with("us-west-2"));
        ensure!(self.bucket.starts_with("cellar-scale-"));
        Ok(RaftPeerNode {
            node: NodeId::new([local; 16])?,
            disk: DiskLineage::new([local + 10; 16])?,
            process: ProcessGeneration::new(
                std::fs::read(format!("/config/process{local}"))?
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid process identity"))?,
            )?,
            label: format!("raft-node{local}"),
            server_name: "localhost".into(),
            control_address: (self.ip, 9100).into(),
            data_address: (self.ip, 9101).into(),
            query_address: (self.ip, 9102).into(),
        })
    }

    pub fn store(&self) -> AmazonS3Builder {
        // Use the instance profile, including its expiring session token.
        AmazonS3Builder::new()
            .with_bucket_name(&self.bucket)
            .with_region("us-west-2")
    }

    pub fn check(&self, capacity: &FleetCapacityAttestation) -> Result<()> {
        ensure!(
            capacity.boot.node == [self.node; 16]
                && capacity.cpu_millis == self.cpu_millis
                && capacity.memory_bytes == self.memory_bytes
                && capacity.used_memory_bytes >= self.used_memory_bytes
                && capacity.durable_bytes <= self.available_bytes
                && capacity.evidence_digest == self.evidence
                && capacity.evidence_reference == format!("ec2-1:{}", hex::encode(self.evidence)),
            "capacity does not match the local deployment measurement"
        );
        Ok(())
    }
}

pub fn key(name: &str) -> Result<[u8; 32]> {
    std::fs::read(format!("/config/{name}.key"))?
        .try_into()
        .map_err(|_| anyhow::anyhow!("invalid {name} key length"))
}
