// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Only named pages and signed-batch endpoint observations cross this
//! boundary. Never accept object keys, catalog writes or management data.
use super::*;
use crate::raft::fleet_catalog::{
    service_availability::ServiceAuthority, service_batches::Grant, service_grants::READ_MS,
};
use cellule_logic::{
    consensus::{ProcessGeneration, ProposalId},
    service_availability::{Sample, OFFSET_MS},
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(super) const PROTOCOL: &[u8] = b"cellule-service-reader-1";
pub(super) const QUERIES: u16 = 512;
pub(super) const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Query {
    Page { capability: Digest, after: [u8; 16] },
    Resolve([u8; 16]),
    Confirm([u8; 16]),
}

impl Query {
    pub(super) fn purpose(self) -> CatalogPurpose {
        match self {
            Self::Confirm(_) => CatalogPurpose::ClientConfirm,
            _ => CatalogPurpose::ClientResolve,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    pub catalog: Digest,
    pub sequence: u16,
    pub query: Query,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Answer {
    // Only a positively observed closed/unarmed gate or an unsigned
    // publication may send a reader back to its own direct authority.
    Direct,
    Missing,
    Denied,
    Busy,
    Failed,
    Page(Page),
    Endpoint(Box<Observation>),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Reply {
    pub catalog: Digest,
    pub sequence: u16,
    pub answer: Answer,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::raft::fleet_catalog) struct Page {
    pub revision: u64,
    pub index: Digest,
    pub root: Digest,
    pub members: Vec<([u8; 16], [u8; 16])>,
    pub remaining: usize,
    pub complete: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Availability {
    Expired,
    Unconfirmed,
    Live {
        sequence: u64,
        expires_at_ms: u64,
        remaining_ms: u64,
        wall_end: u64,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Observation {
    revision: u64,
    partition: u16,
    node: [u8; 16],
    boot: [u8; 16],
    process: [u8; 16],
    address: SocketAddr,
    server_name: String,
    capability: Digest,
    discovery: Digest,
    application: Option<Digest>,
    batch: Grant,
    names: Option<Digest>,
    denials: Option<Digest>,
    availability: Availability,
}

impl Observation {
    pub(super) fn new(status: FleetServiceStatus, now: Sample) -> Result<Self> {
        let target = status.endpoint;
        let availability = match status.availability {
            FleetServiceAvailability::Expired => Availability::Expired,
            FleetServiceAvailability::Unconfirmed => Availability::Unconfirmed,
            FleetServiceAvailability::Live {
                sequence,
                expires_at_ms,
            } => {
                let mono = status.deadline.ok_or(Error::Unconfirmed)?;
                let remaining_ms = mono
                    .saturating_sub(now.mono)
                    .min(status.wall_end.saturating_sub(now.wall));
                if remaining_ms == 0 || remaining_ms > READ_MS {
                    return Err(Error::Unconfirmed);
                }
                Availability::Live {
                    sequence,
                    expires_at_ms,
                    remaining_ms,
                    wall_end: status.wall_end,
                }
            }
        };
        Ok(Self {
            revision: target.revision,
            partition: target.partition,
            node: target.node.bytes(),
            boot: target.boot.bytes(),
            process: target.process.bytes(),
            address: target.address,
            server_name: target.server_name,
            capability: target.capability_digest,
            discovery: target.discovery_certificate,
            application: target.application_certificate,
            batch: target.batch.ok_or(Error::Conflict)?,
            names: status.authority.names,
            denials: status.authority.denials,
            availability,
        })
    }

    pub(super) fn status(
        self,
        catalog: Digest,
        node: NodeId,
        sent: Sample,
        now: Sample,
    ) -> Result<FleetServiceStatus> {
        let invalid = || Error::Corrupt("service reader response");
        if self.node != node.bytes()
            || self.revision < 2
            || !self.batch.valid(node)
            || self.address.port() == 0
            || self.address.ip().is_unspecified()
            || self.address.ip().is_multicast()
            || self.server_name.len() > 255
            || ServerName::try_from(self.server_name.as_str()).is_err()
            || self.capability == [0; 32]
            || self.discovery == [0; 32]
            || self
                .application
                .is_some_and(|pin| pin == [0; 32] || pin == self.discovery)
        {
            return Err(invalid());
        }
        let endpoint = FleetServiceEndpoint {
            catalog,
            node,
            revision: self.revision,
            partition: self.partition,
            address: self.address,
            server_name: self.server_name,
            boot: ProposalId::new(self.boot).map_err(|_| invalid())?,
            process: ProcessGeneration::new(self.process).map_err(|_| invalid())?,
            capability_digest: self.capability,
            discovery_certificate: self.discovery,
            application_certificate: self.application,
            batch: Some(self.batch),
        };
        let (availability, deadline, wall_end) = match self.availability {
            Availability::Expired => (FleetServiceAvailability::Expired, None, 0),
            Availability::Unconfirmed => (FleetServiceAvailability::Unconfirmed, None, 0),
            Availability::Live {
                sequence,
                expires_at_ms,
                remaining_ms,
                wall_end,
            } => {
                if sequence == 0 || wall_end > expires_at_ms.saturating_sub(OFFSET_MS) {
                    return Err(invalid());
                }
                let (deadline, wall_end) = translate(sent, now, remaining_ms, wall_end)?;
                (
                    FleetServiceAvailability::Live {
                        sequence,
                        expires_at_ms,
                    },
                    Some(deadline),
                    wall_end,
                )
            }
        };
        Ok(FleetServiceStatus {
            endpoint,
            availability,
            deadline,
            wall_end,
            authority: ServiceAuthority {
                names: self.names,
                denials: self.denials,
            },
        })
    }
}

// The two monotonic epochs are unrelated. Charge the entire exchange to
// the relay's remaining budget, and preserve its absolute wall-clock cap.
pub(super) fn translate(
    sent: Sample,
    now: Sample,
    remaining: u64,
    wall_end: u64,
) -> Result<(u64, u64)> {
    let mono = sent.mono.checked_add(remaining).ok_or(Error::Limit)?;
    let wall = wall_end.min(sent.wall.checked_add(remaining).ok_or(Error::Limit)?);
    if !(1..=READ_MS).contains(&remaining)
        || now.mono < sent.mono
        || now.wall < sent.wall
        || now.mono >= mono
        || now.wall >= wall
    {
        return Err(Error::Unconfirmed);
    }
    Ok((mono, wall))
}

pub(super) async fn receive<T: DeserializeOwned>(
    io: &mut (impl AsyncRead + Unpin),
    limit: usize,
) -> Result<T> {
    let len = usize::from(io.read_u16().await.map_err(|_| Error::Unconfirmed)?);
    if len == 0 || len > limit {
        return Err(Error::Limit);
    }
    let mut bytes = vec![0; len];
    io.read_exact(&mut bytes)
        .await
        .map_err(|_| Error::Unconfirmed)?;
    serde_json::from_slice(&bytes).map_err(|_| Error::Corrupt("service reader frame"))
}

pub(super) async fn send<T: Serialize>(
    io: &mut (impl AsyncWrite + Unpin),
    value: &T,
    limit: usize,
) -> Result<()> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Invalid("service reader frame"))?;
    if bytes.len() > limit {
        return Err(Error::Limit);
    }
    let len = u16::try_from(bytes.len()).map_err(|_| Error::Limit)?;
    io.write_u16(len).await.map_err(|_| Error::Unconfirmed)?;
    io.write_all(&bytes).await.map_err(|_| Error::Unconfirmed)?;
    io.flush().await.map_err(|_| Error::Unconfirmed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transfer_charges_round_trip_and_never_extends_either_clock() {
        let start = Sample {
            mono: 100,
            wall: 80_000,
        };
        let arrival = Sample {
            mono: 150,
            wall: 80_050,
        };
        assert_eq!(
            translate(start, arrival, 75, 80_055).unwrap(),
            (175, 80_055)
        );
        assert_eq!(
            translate(start, arrival, 75, 90_000).unwrap(),
            (175, 80_075)
        );
        for (now, life, wall) in [
            (arrival, 50, 90_000),
            (arrival, 75, 80_050),
            (arrival, READ_MS + 1, 90_000),
            (
                Sample {
                    mono: 99,
                    ..arrival
                },
                75,
                90_000,
            ),
            (
                Sample {
                    wall: 79_999,
                    ..arrival
                },
                75,
                90_000,
            ),
            (
                Sample {
                    mono: 175,
                    ..arrival
                },
                75,
                90_000,
            ),
            (
                Sample {
                    wall: 80_075,
                    ..arrival
                },
                75,
                90_000,
            ),
        ] {
            assert!(translate(start, now, life, wall).is_err());
        }
        let end = Sample {
            mono: u64::MAX,
            ..start
        };
        assert!(translate(end, end, 1, u64::MAX).is_err());
    }

    #[tokio::test]
    async fn invalid_lengths_refuse_before_reading_bodies() {
        for length in [0u16, MAX_REQUEST as u16 + 1, u16::MAX] {
            let mut bytes = length.to_be_bytes().to_vec();
            bytes.extend_from_slice(b"untouched");
            let mut input = bytes.as_slice();
            assert!(matches!(
                receive::<Request>(&mut input, MAX_REQUEST).await,
                Err(Error::Limit)
            ));
            assert_eq!(input, b"untouched");
        }
    }
}
