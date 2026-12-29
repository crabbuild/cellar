// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

pub(crate) use cellule_guest::operations::{is_read, State};

pub(crate) enum Output {
    Value(serde_json::Value, Option<Vec<u8>>),
    ReadBatch(crate::read_batch::Reply),
}

pub(crate) async fn call(
    context: &cellule::sdk::Context,
    catalog: &cellule::sdk::rpc::Catalog,
    value: serde_json::Value,
    body: Option<Vec<u8>>,
    signal: Option<cellule::sdk::web::AbortSignal>,
    budget: Option<cellule::sdk::rpc::CallBudget>,
) -> anyhow::Result<(Output, cellule::sdk::rpc::ResponseOwner)> {
    use anyhow::Context as _;
    let digest = value
        .get("contract_digest")
        .and_then(serde_json::Value::as_str)
        .context("missing RPC contract digest")
        .context(crate::failure::Validation)?;
    let contract = catalog
        .contract(digest)
        .context("unregistered RPC contract")
        .context(crate::failure::Validation)?;
    let body = body
        .context("RPC call requires a byte attachment")
        .context(crate::failure::Validation)?;
    let bytes = cellule_guest::operations::call_response_bytes_in_budget(
        context, contract, value, body, signal, budget,
    )
    .await?;
    let (bytes, owner) = bytes.into_parts();
    Ok((Output::Value(serde_json::Value::Null, Some(bytes)), owner))
}

pub(crate) async fn execute(
    context: &cellule::sdk::Context,
    state: &State,
    name: &str,
    value: serde_json::Value,
    body: Option<Vec<u8>>,
    options: &crate::runtime::Options,
) -> anyhow::Result<Output> {
    use anyhow::Context as _;
    let limits = cellule_guest::Limits {
        max_value_bytes: options.max_value_bytes,
        max_body_bytes: options.max_body_bytes,
        max_batch_operations: options.max_batch_operations,
    };
    if name == "cell.fetch" {
        let body = body
            .context("Python cell fetch requires a byte body")
            .context(crate::failure::Validation)?;
        let (value, body) =
            cellule_guest::operations::fetch_bytes(context, value, body, &limits).await?;
        return Ok(Output::Value(value, Some(body)));
    }
    if body.is_some() {
        return Err(
            anyhow::anyhow!("unexpected Python operation body").context(crate::failure::Validation)
        );
    }
    if name == "storage.read_many" {
        return crate::read_batch::execute(context, value, options).map(Output::ReadBatch);
    }
    cellule_guest::operations::execute(context, state, name, value, &limits)
        .await
        .map(|value| Output::Value(value, None))
}
