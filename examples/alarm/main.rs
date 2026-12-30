// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::support;
use cellule::sdk::{Cell, Context, HandlerFuture, Invocation, Output};
use std::sync::Arc;

pub struct Alarm;

impl Cell for Alarm {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let storage = context.storage()?;
            match event {
                Invocation::Fetch(request) => {
                    support::method(&request, &["GET", "POST", "DELETE"])?;
                    if request.method == "POST" {
                        // A persisted alarm survives eviction and process restart.
                        storage.transaction_sync(|tx| {
                            let job = tx.get_json("job")?.and_then(|v| v.as_u64()).unwrap_or(0);
                            tx.put_json("job", &serde_json::json!(job + 1))?;
                            tx.put_json("status", &serde_json::json!("pending"))?;
                            tx.set_alarm(support::now_ms() + 500)
                        })?;
                    } else if request.method == "DELETE" {
                        storage.delete_alarm()?;
                    }
                    support::json(
                        &context,
                        serde_json::json!({
                            "alarm": storage.get_alarm()?,
                            "status": storage.get_json("status")?,
                        }),
                    )
                }
                Invocation::Alarm { .. } => {
                    // The alarm can arrive again after a crash or an error. Commit
                    // the effect and the ID of its job together.
                    storage.transaction_sync(|tx| {
                        let job = tx.get_json("job")?.unwrap_or_default();
                        if tx.get_json("done")?.as_ref() != Some(&job) {
                            tx.put_json("done", &job)?;
                            tx.put_json("status", &serde_json::json!("fired"))?;
                        }
                        Ok(())
                    })?;
                    Ok(Output::Done)
                }
                _ => Ok(Output::Done),
            }
        })
    }
}
