// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exact-resource terminal catalog evidence for platform source destruction.

use super::{error::error, store, ErrorCode, Resource};
use crate::application::{Context, Result, Storage};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(crate) const METHOD: &str = "__catalogRetirementProof";

// The same scalar check gates name reuse and platform retirement proof. The
// operation primary key bounds each lookup and the receipt body stays in SQL.
const TERMINAL_RECEIPT: &str = "
    c.accepted_revision > 0
    AND c.desired_revision IS NULL
    AND c.pending_definition IS NULL
    AND c.pending_retirement IS NULL
    AND length(c.operation) = 32 AND length(CAST(c.operation AS BLOB)) = 32
    AND c.operation NOT GLOB '*[^0-9a-f]*'
    AND length(c.digest) = 64 AND length(CAST(c.digest AS BLOB)) = 64
    AND c.digest NOT GLOB '*[^0-9a-f]*'
    AND EXISTS (
        SELECT 1 FROM __sys_event_catalog_receipts AS r
        WHERE r.operation=c.operation
          AND r.resource=c.id AND r.kind='retire' AND r.digest=c.digest
          AND CASE WHEN json_valid(r.result) THEN
                  json_extract(r.result,'$.state')='deleted'
              AND json_extract(r.result,'$.resource')=c.id
              AND json_extract(r.result,'$.operation')=c.operation
          ELSE 0 END
    )";

/// A deleted row releases its live-name index entry. Its retained receipt
/// establishes that the predecessor can no longer own the name.
pub(super) fn require_reusable_name(db: &Storage, resource: &Resource) -> Result<()> {
    let conflicts = db.system_sql_read(
        &format!(
            "SELECT 1 AS invalid FROM __sys_event_catalog AS c
             WHERE c.name=?1 AND c.lifecycle='deleted'
               AND NOT COALESCE((c.tenant=?2 AND c.application=?3 AND {TERMINAL_RECEIPT}),0)
             LIMIT 1"
        ),
        &[
            resource.name.clone().into(),
            resource.tenant.clone().into(),
            resource.application.clone().into(),
        ],
    )?;
    if !conflicts.is_empty() {
        return Err(error(
            ErrorCode::UnsupportedProtocol,
            "retired catalog name has no matching terminal receipt",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetirementProof {
    pub resource: Resource,
    pub state: String,
    pub operation: String,
    pub digest: String,
    #[serde(with = "super::decimal")]
    pub revision: i64,
}

impl RetirementProof {
    pub(crate) fn validate(&self, expected: &Resource) -> Result<()> {
        self.resource.validate()?;
        store::validate_id(&self.operation)?;
        if &self.resource != expected
            || self.state != "deleted"
            || self.revision <= 0
            || self.digest.len() != 64
            || !self
                .digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(error(
                ErrorCode::InvalidRequest,
                "invalid terminal retirement proof",
            ));
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    resource: Resource,
}

pub(crate) fn inspect(context: &Context, body: &Value) -> Result<Value> {
    let caller = context.catalog_authority.as_ref().ok_or_else(|| {
        error(
            ErrorCode::Forbidden,
            "retirement evidence requires platform authority",
        )
    })?;
    let identity = context.identity().ok_or_else(|| {
        error(
            ErrorCode::Forbidden,
            "retirement evidence requires a catalog owner",
        )
    })?;
    caller.validate_target(&identity.scope, METHOD)?;
    let resource = caller.retired_resource().ok_or_else(|| {
        error(
            ErrorCode::Forbidden,
            "retirement evidence capability missing its resource",
        )
    })?;
    let request: Request = serde_json::from_value(body.clone())?;
    if &request.resource != resource {
        return Err(error(
            ErrorCode::Forbidden,
            "retirement proof request names another resource",
        ));
    }
    let proof = read_terminal(&context.storage()?, resource)?;
    Ok(serde_json::to_value(proof)?)
}

pub(super) fn read_terminal(db: &Storage, resource: &Resource) -> Result<RetirementProof> {
    let rows = db.system_sql_read(
        &format!(
            "SELECT c.id,c.name,c.tenant,c.application,c.family,c.lifecycle,c.accepted_revision,
                    c.operation,c.digest,COALESCE(({TERMINAL_RECEIPT}),0) AS terminal
             FROM __sys_event_catalog AS c WHERE c.id=?"
        ),
        &[resource.id.clone().into()],
    )?;
    let row = rows.first().ok_or_else(|| {
        error(
            ErrorCode::NotInitialized,
            "retirement destination has no retained catalog identity",
        )
    })?;
    let actual = Resource {
        id: store::text(row, "id")?,
        name: store::text(row, "name")?,
        tenant: store::text(row, "tenant")?,
        application: store::text(row, "application")?,
        family: store::text(row, "family")?,
    };
    if &actual != resource {
        return Err(error(
            ErrorCode::ConfigConflict,
            "retirement destination identity conflicts",
        ));
    }
    if store::text(row, "lifecycle")? != "deleted" {
        return Err(error(
            ErrorCode::PendingDelivery,
            "destination retirement is not terminal",
        ));
    }
    if store::number(row, "terminal")? != 1 {
        return Err(error(
            ErrorCode::UnsupportedProtocol,
            "terminal retirement receipt is missing or conflicts with catalog identity",
        ));
    }
    let proof = RetirementProof {
        resource: actual,
        state: "deleted".into(),
        operation: store::text(row, "operation")?,
        digest: store::text(row, "digest")?,
        revision: store::number(row, "accepted_revision")?,
    };
    proof.validate(resource)?;
    Ok(proof)
}
