// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

pub(crate) use cellule_guest::failure::{Validation, MIN_RESULT_BYTES};

pub(crate) fn result(
    name: &str,
    result: anyhow::Result<crate::operations::Output>,
    limit: usize,
) -> anyhow::Result<(String, Option<Vec<u8>>)> {
    use crate::operations::Output;
    let result = match result {
        Ok(Output::ReadBatch(reply)) => return Ok((reply.into_string(), None)),
        Ok(Output::Value(value, body)) => Ok((value, body)),
        Err(error) => Err(error),
    };
    cellule_guest::failure::result_parts(name, result, limit)
}
