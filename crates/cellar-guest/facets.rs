// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Facets for language cells on shared groups.
//!
//! A shared parent opens a named child cell whose class the adapter declared
//! with the parent. The native facet manager owns the child's database inside
//! the parent image; this module only validates guest values and keeps the
//! invocation's handles. See `docs/design/multi-raft/cell-groups/facets.md`.

use crate::values::{self, field};
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{
    clone::StructuredValue,
    facets::{Facet, Startup},
    Context,
};
use serde_json::{json, Value};
use std::sync::Mutex;

/// The handles one invocation may open. Each `facet.get` allocates one, even
/// for a name already open, so a loop cannot grow the table without bound.
pub const HANDLES: usize = 64;

/// Facet handles opened by one invocation. A handle keeps the native child
/// it opened: after `facet.abort` or `facet.delete` it refuses, as a native
/// stub does, and a fresh `facet.get` opens the child again.
#[derive(Default)]
pub struct Session {
    handles: Mutex<Vec<Facet>>,
}

impl Session {
    fn handle(&self, value: &Value) -> Result<Facet> {
        let handle = value["handle"]
            .as_u64()
            .and_then(|handle| usize::try_from(handle).ok())
            .context("facet handle must be an integer")
            .context(crate::failure::Validation)?;
        self.handles
            .lock()
            .unwrap()
            .get(handle)
            .cloned()
            .context("unknown facet handle")
            .context(crate::failure::Validation)
    }
}

/// Only shared cells reach this function; adapters refuse facets elsewhere.
pub(crate) async fn execute(
    context: &Context,
    session: &Session,
    name: &str,
    value: Value,
    options: &crate::Limits,
) -> Result<Value> {
    values::check_depth(&value).context(crate::failure::Validation)?;
    ensure!(value.is_object(), crate::failure::Validation);
    match name {
        "facet.get" => {
            let startup = startup(&value).context(crate::failure::Validation)?;
            let facet = context
                .facets()?
                .get(context, field(&value, "name")?, move |context| {
                    Box::pin(async move {
                        let mut class = context.exported_cell_class(&startup.class)?;
                        if let Some(props) = &startup.props {
                            class = class.with_props(props)?;
                        }
                        Ok(Startup {
                            class,
                            id: startup.id,
                        })
                    })
                })?;
            let mut handles = session.handles.lock().unwrap();
            ensure!(handles.len() < HANDLES, crate::failure::Validation);
            handles.push(facet);
            Ok(json!({"handle": handles.len() - 1}))
        }
        "facet.fetch" => {
            let facet = session.handle(&value)?;
            let request = values::input(&value["request"], options.max_body_bytes)
                .context(crate::failure::Validation)?;
            let response = facet.fetch(context, request).await?;
            values::response(response, options.max_body_bytes).await
        }
        "facet.abort" => {
            let (facet, reason) = (|| {
                let reason = StructuredValue::from_json(value["reason"].clone())?;
                Ok::<_, anyhow::Error>((field(&value, "name")?, reason))
            })()
            .context(crate::failure::Validation)?;
            context.facets()?.abort(context, facet, reason).await?;
            Ok(Value::Null)
        }
        "facet.delete" => {
            let facet = field(&value, "name").context(crate::failure::Validation)?;
            context.facets()?.delete(context, facet).await?;
            Ok(Value::Null)
        }
        _ => anyhow::bail!("unsupported guest SDK operation: {name}"),
    }
}

/// The startup values the native callback needs, checked before any effect.
struct Declared {
    class: String,
    id: Option<StructuredValue>,
    props: Option<StructuredValue>,
}

fn startup(value: &Value) -> Result<Declared> {
    field(value, "name")?;
    let id = match &value["id"] {
        Value::Null => None,
        // A literal string names the child; omission inherits the parent's.
        Value::String(_) => Some(StructuredValue::from_json(value["id"].clone())?),
        _ => anyhow::bail!("facet id must be a string"),
    };
    let props = match &value["props"] {
        Value::Null => None,
        Value::Object(_) => Some(StructuredValue::from_json(value["props"].clone())?),
        _ => anyhow::bail!("facet props must be an object"),
    };
    Ok(Declared {
        class: field(value, "class")?.into(),
        id,
        props,
    })
}
