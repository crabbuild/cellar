// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A caller-controlled await between a proven checkpoint and a private
//! transaction. The control plane can resume or cancel, never write cell state.
use anyhow::{ensure, Result};
use cellule::sdk::{cell_queue::Error, Context};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::watch;

pub const HOLD: &str = "cell-queue-hold";
pub const CHECKPOINT: &str = "queue-checkpoint";

pub struct Gate(watch::Sender<&'static str>, std::sync::Mutex<Vec<String>>);

impl Default for Gate {
    fn default() -> Self {
        Self(watch::channel("idle").0, Default::default())
    }
}

impl Gate {
    fn advance(&self, from: &str, to: &'static str) -> Result<()> {
        ensure!(
            self.0.send_if_modified(|current| {
                if *current != from {
                    return false;
                }
                *current = to;
                true
            }),
            "unexpected callback stage"
        );
        Ok(())
    }

    pub fn completed(&self, id: String) -> Result<()> {
        let mut entries = self
            .1
            .lock()
            .map_err(|_| anyhow::anyhow!("queue completions poisoned"))?;
        ensure!(entries.len() < 3 && !entries.contains(&id));
        entries.push(id);
        Ok(())
    }

    pub fn control(&self, action: &str) -> Result<Value> {
        match action {
            "completions" => {
                let entries = self
                    .1
                    .lock()
                    .map_err(|_| anyhow::anyhow!("queue completions poisoned"))?;
                return Ok(json!(&*entries));
            }
            "observe" => (),
            "resume" => self.advance("held", "resuming")?,
            "cancel" => self.advance("reentered", "cancelling")?,
            _ => anyhow::bail!("unknown callback control"),
        }
        Ok(json!(*self.0.borrow()))
    }

    async fn wait(&self, stage: &str) -> Result<()> {
        self.0
            .subscribe()
            .wait_for(|current| *current == stage)
            .await?;
        Ok(())
    }

    pub async fn invoke(self: Arc<Self>, context: &Context, input: &str) -> Result<Value> {
        let id: String = serde_json::from_str(input)?;
        ensure!(id.len() == 34 && id.ends_with(":1"));
        self.advance("idle", "entered")?;
        let storage = context.storage()?;
        let checkpoint = id.clone();
        storage
            .transaction(context, move |tx| async move {
                ensure!(tx.get_json(CHECKPOINT)?.is_none());
                let queue = tx.queue("manual")?;
                let first = queue.enqueue(b"checkpoint")?;
                ensure!(queue.pop()?.is_some_and(|message| message.id == first));
                tx.put_json(CHECKPOINT, &json!(checkpoint))?;
                Ok(())
            })
            .await?;
        // The root transaction already waited for its own durable checkpoint.
        // An explicit sync here would commit a second one before the cut.
        let gate = self.clone();
        storage
            .transaction(context, move |tx| async move {
                let queue = tx.queue("manual")?;
                let private = queue.enqueue(b"private")?;
                tx.put_json("aborted", &json!(true))?;
                ensure!(matches!(queue.enqueue(b"full"), Err(Error::Capacity)));
                gate.advance("entered", "held")?;
                gate.wait("resuming").await?;
                tx.transaction_sync(|child| {
                    ensure!(child
                        .queue("manual")?
                        .pop()?
                        .is_some_and(|message| message.id == private));
                    child.rollback()
                })?;
                ensure!(
                    queue.stats()?.pending == 1 && tx.get_json("aborted")? == Some(json!(true))
                );
                gate.advance("resuming", "reentered")?;
                gate.wait("cancelling").await?;
                tx.rollback()
            })
            .await?;
        ensure!(storage.get_json("aborted")?.is_none());
        ensure!(storage.cell_queue("manual")?.stats()?.pending == 0);
        self.advance("cancelling", "cancelled")?;
        Ok(json!({"cancelled": id}))
    }
}
