// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Facets for language cells on shared groups.
//!
//! A shared parent opens a named child cell whose class the adapter declared
//! with the parent. The native facet manager owns the child's database inside
//! the parent image; this module only validates guest values and keeps the
//! invocation's handles. See `docs/design/multi-raft/cell-groups/facets.md`.

use crate::values::{self, field};
use anyhow::{ensure, Context as _, Result};
use cellar::engine_api::RpcData;
use cellar::sdk::crypto::{DigestAlgorithm, DigestStream, HashAlgorithm};
use cellar::sdk::{
    clone::StructuredValue,
    facets::{Facet, Startup},
    Context,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

pub const DYNAMIC_CLASS: &str = "DynamicFacet";

/// Deployment-owned allowlist. No source supplied by a guest can opt in.
#[derive(Clone)]
pub struct Approved(Arc<BTreeSet<[u8; 32]>>);

impl Approved {
    pub fn new(hashes: impl IntoIterator<Item = [u8; 32]>) -> Result<Self> {
        let hashes: BTreeSet<_> = hashes.into_iter().collect();
        ensure!(
            (1..=64).contains(&hashes.len()),
            "expected 1 to 64 approved class digests"
        );
        Ok(Self(Arc::new(hashes)))
    }

    pub fn contract(&self, schema: [u8; 32]) -> [u8; 32] {
        let mut hash = DigestStream::new(DigestAlgorithm::Hash(HashAlgorithm::Sha256));
        hash.update(b"cellar-dynamic-facet-1");
        hash.update(&schema);
        for digest in self.0.iter() {
            hash.update(digest);
        }
        let mut result = [0; 32];
        result.copy_from_slice(&hash.finish());
        result
    }

    pub fn check<'a>(&self, props: &'a Value) -> Result<&'a str> {
        let code = field(props, "source").context(crate::failure::Validation)?;
        ensure!(
            (1..=256 * 1024).contains(&code.len()) && !code.contains('\0'),
            crate::failure::Validation
        );
        let mut hash = DigestStream::new(DigestAlgorithm::Hash(HashAlgorithm::Sha256));
        hash.update(code.as_bytes());
        let mut digest = [0; 32];
        digest.copy_from_slice(&hash.finish());
        ensure!(
            self.0.contains(&digest),
            cellar::sdk::consensus::CommandFailure::UnsupportedCapability
        );
        Ok(code)
    }
}

/// The handles one invocation may open. Each `facet.get` allocates one, even
/// for a name already open, so a loop cannot grow the table without bound.
pub const HANDLES: usize = 64;

/// Facet handles opened by one invocation. A handle keeps the native child
/// it opened: after `facet.abort` or `facet.delete` it refuses, as a native
/// stub does, and a fresh `facet.get` opens the child again.
#[derive(Default)]
pub struct Session {
    handles: Mutex<Vec<Facet>>,
    pub approved: Option<Approved>,
    pub alarm_classes: Option<Arc<BTreeSet<String>>>,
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
    let declaration = |value: &Value| -> Result<Declared> {
        let spec = startup(value).context(crate::failure::Validation)?;
        if spec.class == DYNAMIC_CLASS {
            if let Some(approved) = &session.approved {
                approved.check(&value["props"])?;
            }
        }
        Ok(spec)
    };
    match name {
        "facet.get" => {
            let startup = declaration(&value)?;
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
        "facet.rpc" => {
            let facet = session.handle(&value)?;
            let method = field(&value, "method").context(crate::failure::Validation)?;
            ensure!(
                (1..=128).contains(&method.len()) && value["args"].is_array(),
                crate::failure::Validation
            );
            let args = RpcData::Json(serde_json::to_string(&value["args"])?);
            let RpcData::Json(result) = facet.rpc(context, method, args).await? else {
                anyhow::bail!("expected a JSON facet response");
            };
            ensure!(
                result.len() <= options.max_value_bytes,
                cellar::sdk::ApplicationOverloaded
            );
            Ok(serde_json::from_str(&result)?)
        }
        "facet.upgrade" => {
            let expected = declaration(&value["expected"])?;
            let replacement = declaration(&value["replacement"])?;
            // An installed alarm targets the generation. Do not strand it
            // by allowing a replacement without an alarm handler.
            if let Some(classes) = &session.alarm_classes {
                ensure!(
                    !classes.contains(&expected.class) || classes.contains(&replacement.class),
                    cellar::sdk::consensus::CommandFailure::UnsupportedCapability
                );
            }
            let resolve = |spec: Declared| -> Result<_> {
                ensure!(spec.id.is_none(), crate::failure::Validation);
                let class = context.exported_cell_class(&spec.class)?;
                match spec.props {
                    Some(props) => class.with_props(&props),
                    None => Ok(class),
                }
            };
            context.facets()?.upgrade(
                context,
                field(&value, "name")?,
                resolve(expected)?,
                resolve(replacement)?,
            )?;
            Ok(Value::Null)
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

/// Facet RPC has an owned JSON boundary with no leases or external routes.
pub fn rpc_event(method: String, args: RpcData) -> Result<Value> {
    let RpcData::Json(args) = args else {
        anyhow::bail!("expected JSON facet arguments")
    };
    let args: Value = serde_json::from_str(&args)?;
    ensure!(
        (1..=128).contains(&method.len()) && args.is_array(),
        crate::failure::Validation
    );
    let event = json!({"method":method, "args":args});
    values::check_depth(&event)?;
    Ok(event)
}

pub fn rpc_output(value: Value) -> Result<cellar::sdk::Output> {
    values::check_depth(&value)?;
    Ok(cellar::sdk::Output::Rpc(RpcData::Json(
        serde_json::to_string(&value)?,
    )))
}
