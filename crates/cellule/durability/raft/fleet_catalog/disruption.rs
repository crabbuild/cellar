// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One rooted slot serializes planned offline work across lifecycle modes.
use super::*;

pub(super) const SLOT_KEY: &str = "active-disruption";

pub(super) enum Disruption {
    Evacuation(evacuation::Record),
    Restart(maintenance::Record),
    Transition(managed_transitions::Record),
    Park(managed_park::Record),
    Recovery(managed_recovery_admission::Record),
}

impl Disruption {
    fn decode(bytes: &[u8]) -> Result<Self> {
        // Each decoder validates framing, canonical encoding, digest and its
        // complete domain contract. An unknown domain never grants authority.
        if let Ok(record) = decode::<evacuation::Record>(evacuation::ADMISSION_KIND, bytes, 4096) {
            return Ok(Self::Evacuation(record));
        }
        if let Ok(record) = decode::<maintenance::Record>(maintenance::KIND, bytes, 4096) {
            return Ok(Self::Restart(record));
        }
        if let Ok(record) = decode::<managed_park::Record>(managed_park::KIND, bytes, 4096) {
            return Ok(Self::Park(record));
        }
        if let Ok(record) = decode::<managed_recovery_admission::Record>(
            managed_recovery_admission::KIND,
            bytes,
            4096,
        ) {
            return Ok(Self::Recovery(record));
        }
        Ok(Self::Transition(decode(
            managed_transitions::KIND,
            bytes,
            4096,
        )?))
    }

    fn validate(&self, catalog: &FleetCatalog) -> Result<()> {
        match self {
            Self::Evacuation(record) => record.validate(catalog),
            Self::Restart(record) => record.validate(catalog),
            Self::Transition(record) => record.validate(catalog),
            Self::Park(record) => record.validate(catalog),
            Self::Recovery(record) => record.validate(catalog),
        }
    }

    pub(super) fn operation(&self) -> [u8; 16] {
        match self {
            Self::Evacuation(record) => record.operation(),
            Self::Restart(record) => record.request.operation,
            Self::Transition(record) => record.operation(),
            Self::Park(record) => record.operation(),
            Self::Recovery(record) => record.operation(),
        }
    }

    pub(super) fn evacuation(self) -> Result<evacuation::Record> {
        match self {
            Self::Evacuation(record) => Ok(record),
            other => Err(FleetCatalogError::DisruptionInProgress {
                operation: other.operation(),
            }),
        }
    }

    fn mutation(&self) -> Result<FleetMutation> {
        match self {
            Self::Evacuation(record) => record.mutation(),
            Self::Restart(record) => record.mutation(),
            Self::Transition(record) => record.mutation(),
            Self::Park(record) => record.mutation(),
            Self::Recovery(record) => record.mutation(),
        }
    }

    fn check_basis(&self, snapshot: &FleetSnapshot) -> Result<()> {
        match self {
            Self::Evacuation(record) => record.check_basis(snapshot),
            Self::Restart(record) => record.check_basis(snapshot),
            Self::Transition(record) => record.check_basis(snapshot),
            Self::Park(record) => record.check_basis(snapshot),
            Self::Recovery(record) => record.check_basis(snapshot),
        }
    }
}

impl FleetCatalog {
    pub(super) async fn active_disruption(
        &self,
        snapshot: &FleetSnapshot,
    ) -> Result<Option<Disruption>> {
        let bytes = self
            .inner
            .lookup(snapshot.head.tables[FleetTable::Policy.slot()], SLOT_KEY)
            .await?;
        match (snapshot.head.disruption, bytes) {
            (None, None) => Ok(None),
            (Some(digest), Some(bytes)) if hash(&bytes) == digest => {
                let record = Disruption::decode(&bytes)?;
                record.validate(self)?;
                let key = match &record {
                    Disruption::Transition(record) => record.key(),
                    Disruption::Park(record) => record.key(),
                    Disruption::Recovery(record) => record.key(),
                    _ => hex::encode(record.operation()),
                };
                let operation = self
                    .inner
                    .lookup(snapshot.head.tables[FleetTable::Operations.slot()], &key)
                    .await?;
                if operation.as_deref() != Some(bytes.as_slice()) {
                    return Err(FleetCatalogError::Corrupt("disruption operation reference"));
                }
                match &record {
                    Disruption::Evacuation(record) => {
                        self.confirm_evacuation(snapshot, record).await?;
                    }
                    Disruption::Restart(record) => {
                        self.confirm_restart(snapshot, record).await?;
                    }
                    Disruption::Transition(record) => {
                        self.confirm_managed_transition(snapshot, record).await?;
                    }
                    Disruption::Park(record) => {
                        self.confirm_managed_park(snapshot, record).await?;
                    }
                    Disruption::Recovery(record) => {
                        self.confirm_managed_stable_recovery(snapshot, record)
                            .await?;
                        if let Some(parent) = record.parent {
                            Box::pin(self.confirm_recovery_parent(snapshot, parent)).await?;
                        }
                    }
                }
                Ok(Some(record))
            }
            _ => Err(FleetCatalogError::Corrupt("disruption root/index mismatch")),
        }
    }

    // Only owned terminal paths may release a previously admitted slot.
    pub(super) fn next_disruption(
        &self,
        snapshot: &FleetSnapshot,
        mutation: &FleetMutation,
        previous: Option<[u8; 32]>,
        bytes: Option<&[u8]>,
        authority: resources::Authority,
    ) -> Result<[u8; 32]> {
        let bytes = bytes.ok_or(FleetCatalogError::Invalid("disruption slot deletion"))?;
        let record = Disruption::decode(bytes)?;
        let predecessor = match &record {
            Disruption::Recovery(r) => r.parent.map(|parent| parent.slot),
            _ => None,
        };
        if previous != predecessor {
            return Err(FleetCatalogError::Invalid("unsettled disruption slot"));
        }
        if matches!(record, Disruption::Restart(_) | Disruption::Evacuation(_)) {
            snapshot.permit_elective()?;
        }
        if matches!(record, Disruption::Transition(_))
            && authority != resources::Authority::ManagedTransition
        {
            return Err(FleetCatalogError::Invalid("managed transition authority"));
        }
        if matches!(record, Disruption::Park(_)) && authority != resources::Authority::ManagedPark {
            return Err(FleetCatalogError::Invalid("managed park authority"));
        }
        if matches!(record, Disruption::Recovery(_))
            != (authority == resources::Authority::ManagedStableRecovery)
        {
            return Err(FleetCatalogError::Invalid(
                "managed stable recovery authority",
            ));
        }
        record.validate(self)?;
        record.check_basis(snapshot)?;
        if record.mutation()? != *mutation {
            return Err(FleetCatalogError::Invalid(
                "non-atomic disruption admission",
            ));
        }
        Ok(hash(bytes))
    }
}
