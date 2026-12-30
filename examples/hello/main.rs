// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::support;
use anyhow::Result;
use cellule::sdk::{Context, Output, Request};

pub fn fetch(context: &Context, request: Request) -> Result<Output> {
    support::method(&request, &["GET"])?;
    support::json(
        context,
        serde_json::json!({
            "hello": "Cellule",
            "language": "Rust",
        }),
    )
}
