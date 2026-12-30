// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Named queues in a root cell's transaction. Manual consumers pop messages.
//! Automatic consumers settle a leased delivery explicitly with their writes.

use super::{cell_storage, Context, Storage, TransactionStorage};
use crate::storage::cell_queue as db;
use cellule_logic::work::{Installation, Reason};
use std::{collections::BTreeMap, fmt};

pub(crate) type Policies = BTreeMap<String, Policy>;

/// Limits include delayed, leased and dead messages. The final failed attempt
/// leaves a dead letter until the application redrives or removes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Policy {
    pub max_messages: u32,
    pub max_message_bytes: u32,
    pub max_attempts: u32,
    /// Unsettled deliveries become eligible again after this many milliseconds.
    pub visibility_timeout_ms: u32,
    /// True delivers Invocation::CellQueue. False reserves this queue for pop.
    pub automatic: bool,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            max_messages: 1024,
            max_message_bytes: 65536,
            max_attempts: 5,
            visibility_timeout_ms: 30_000,
            automatic: true,
        }
    }
}

impl Policy {
    fn validate(self, name: &str) -> Result<()> {
        if name.is_empty()
            || name.len() > 128
            || name.as_bytes().contains(&0)
            || !(1..=10_000).contains(&self.max_messages)
            || !(1..=65536).contains(&self.max_message_bytes)
            || !(1..=1000).contains(&self.max_attempts)
            || !(1..=86_400_000).contains(&self.visibility_timeout_ms)
        {
            return Err(Error::InvalidPolicy);
        }
        Ok(())
    }
}

pub(crate) fn register(queues: &mut Policies, name: String, policy: Policy) -> Result<()> {
    policy.validate(&name)?;
    if queues.len() >= 32 || queues.contains_key(&name) {
        return Err(Error::InvalidPolicy);
    }
    queues.insert(name, policy);
    Ok(())
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    Access(cell_storage::Error),
    InvalidPolicy,
    InvalidDeadline,
    Capacity,
    PayloadTooLarge,
    WrongMode,
    StaleReceipt,
    NoDeadLetter,
    Storage(anyhow::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Access(e) => return e.fmt(f),
            Self::InvalidPolicy => "invalid or duplicate cell queue declaration",
            Self::InvalidDeadline => "invalid cell queue deadline",
            Self::Capacity => "cell queue capacity reached",
            Self::PayloadTooLarge => "cell queue message too large",
            Self::WrongMode => "cell queue delivery mode mismatch",
            Self::StaleReceipt => "cell queue lease expired or was replaced",
            Self::NoDeadLetter => "cell queue dead letter not found",
            Self::Storage(e) => return e.fmt(f),
        })
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Access(e) => Some(e),
            Self::Storage(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

impl From<cell_storage::Error> for Error {
    fn from(e: cell_storage::Error) -> Self {
        Self::Access(e)
    }
}

impl From<anyhow::Error> for Error {
    fn from(e: anyhow::Error) -> Self {
        e.downcast::<Self>().unwrap_or_else(Self::Storage)
    }
}

pub type MessageId = [u8; 16];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// Stable across retries and redrives. Use it to deduplicate outside effects.
    pub id: MessageId,
    pub body: Vec<u8>,
}

/// Opaque authority for one delivery attempt.
#[derive(Clone)]
pub struct Receipt {
    pub(crate) id: MessageId,
    pub(crate) lease: [u8; 16],
}

impl fmt::Debug for Receipt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receipt")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct Delivery {
    pub queue: String,
    pub message: Message,
    pub attempt: u32,
    pub leased_until_ms: i64,
    pub receipt: Receipt,
}

impl Delivery {
    // Match the strict due > now predicate used by every settlement.
    fn live_at(self, now_ms: i64) -> Option<Self> {
        (self.leased_until_ms > now_ms).then_some(self)
    }
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stats {
    /// Ready and delayed messages.
    pub pending: u32,
    pub leased: u32,
    pub dead: u32,
}

#[derive(Clone)]
pub struct CellQueue {
    view: cell_storage::View,
    name: String,
    policy: Policy,
}

impl Context {
    pub fn cell_queue(&self, name: &str) -> Result<CellQueue> {
        self.root_cell_storage()?.cell_queue(name)
    }
}

impl TransactionStorage {
    pub fn queue(&self, name: &str) -> Result<CellQueue> {
        self.storage().cell_queue(name)
    }
}

impl Storage {
    pub fn cell_queue(&self, name: &str) -> Result<CellQueue> {
        let (view, _) = cell_storage::View::acquire(self)?;
        let policy = if self.is_raft() {
            self.resources()
                .cell_queues
                .get()
                .and_then(|queues| queues.get(name))
                .copied()
        } else {
            let activation = self.native_activation()?;
            let class = activation
                .scope
                .split_once(':')
                .map_or(activation.scope.as_str(), |(class, _)| class);
            activation
                .worker_config
                .native_application
                .as_ref()
                .and_then(|app| app.cell_queue_policy(class, name))
        }
        .ok_or(cell_storage::Error::CapabilityMissing("cell queue"))?;
        policy.validate(name)?;
        Ok(CellQueue {
            view,
            name: name.into(),
            policy,
        })
    }
}

impl CellQueue {
    // Keep the row and its discovery deadline atomic even when the caller
    // catches a scheduling error and commits the surrounding transaction.
    fn change<T>(&self, op: impl FnOnce(&str) -> anyhow::Result<T>) -> Result<T> {
        self.view.write_scope(true)?;
        Ok(self.view.storage.tx(|tx| {
            let value = op(tx.framework_scope()?)?;
            if self.policy.automatic {
                rearm(tx)?;
            }
            Ok(value)
        })?)
    }

    pub fn enqueue(&self, body: &[u8]) -> Result<MessageId> {
        self.enqueue_at(body, crate::asyncrt::wall_ms())
    }

    /// Encode a JSON body without allocating beyond the queue's payload bound.
    pub fn enqueue_json(&self, body: &serde_json::Value) -> Result<MessageId> {
        self.view.write_scope(true)?;
        let mut bytes = vec![0; self.policy.max_message_bytes as usize];
        let mut output = std::io::Cursor::new(bytes.as_mut_slice());
        serde_json::to_writer(&mut output, body).map_err(|err| {
            if err.io_error_kind() == Some(std::io::ErrorKind::WriteZero) {
                Error::PayloadTooLarge
            } else {
                Error::Storage(err.into())
            }
        })?;
        let len = output.position() as usize;
        self.enqueue(&bytes[..len])
    }

    /// Schedule at an absolute Unix time in milliseconds.
    pub fn enqueue_at(&self, body: &[u8], at_ms: i64) -> Result<MessageId> {
        if body.len() > self.policy.max_message_bytes as usize {
            return Err(Error::PayloadTooLarge);
        }
        if at_ms < 0 {
            return Err(Error::InvalidDeadline);
        }
        self.change(|scope| db::enqueue(scope, &self.name, self.policy, body, at_ms))
    }

    /// Remove the earliest eligible manual message. Rollback restores it.
    pub fn pop(&self) -> Result<Option<Message>> {
        if self.policy.automatic {
            return Err(Error::WrongMode);
        }
        self.change(|scope| db::pop(scope, &self.name, crate::asyncrt::wall_ms()))
    }

    /// Commit the removal with the business mutation that consumed this job.
    pub fn ack(&self, receipt: &Receipt) -> Result<()> {
        self.settle(receipt, db::Settlement::Ack)
    }

    /// Release this attempt after a delay, or dead-letter it at the attempt limit.
    pub fn retry(&self, receipt: &Receipt, delay_ms: u32) -> Result<()> {
        self.settle(receipt, db::Settlement::Retry(delay_ms))
    }

    pub fn dead_letter(&self, receipt: &Receipt) -> Result<()> {
        self.settle(receipt, db::Settlement::Dead)
    }

    fn settle(&self, receipt: &Receipt, action: db::Settlement) -> Result<()> {
        if !self.policy.automatic {
            return Err(Error::WrongMode);
        }
        self.change(|scope| {
            db::settle(
                scope,
                &self.name,
                self.policy,
                receipt,
                action,
                crate::asyncrt::wall_ms(),
            )
        })
    }

    pub fn stats(&self) -> Result<Stats> {
        Ok(db::stats(self.view.scope()?, &self.name)?)
    }

    pub fn oldest_dead_letter(&self) -> Result<Option<Message>> {
        Ok(db::oldest_dead_letter(self.view.scope()?, &self.name)?)
    }

    /// Reset a dead letter's attempt count and make it eligible immediately.
    pub fn redrive(&self, id: MessageId) -> Result<()> {
        if !self.policy.automatic {
            return Err(Error::WrongMode);
        }
        self.change(|scope| db::redrive(scope, &self.name, id, crate::asyncrt::wall_ms()))
    }

    /// Permanently remove a dead letter, releasing its capacity.
    pub fn discard_dead_letter(&self, id: MessageId) -> Result<()> {
        self.change(|scope| db::discard(scope, &self.name, id))
    }
}

fn rearm(tx: &Storage) -> anyhow::Result<()> {
    match db::next(tx.framework_scope()?)? {
        Some((_, deadline)) => tx.schedule_work(Reason::CellQueue, deadline),
        None => tx.clear_current_work(Reason::CellQueue),
    }
}

/// Both hosts prove the lease and its retry deadline before entering user code.
/// A crash, error or omitted settlement leaves this same durable obligation.
pub(crate) async fn claim(
    context: &Context,
    installed: Installation,
) -> anyhow::Result<Option<Delivery>> {
    let storage = context.storage()?;
    if storage.work_installation(Reason::CellQueue)? != Some(installed) {
        return Ok(None);
    }
    let delivery = storage.tx(|tx| {
        let scope = tx.framework_scope()?;
        let now = crate::asyncrt::wall_ms();
        let mut delivery = None;
        if let Some((name, due)) = db::next(scope)? {
            if due <= now {
                let queue = tx.queue(&name)?;
                anyhow::ensure!(queue.policy.automatic, Error::WrongMode);
                delivery = db::claim(scope, name, queue.policy, now)?;
            }
        }
        rearm(tx)?;
        Ok(delivery)
    })?;
    let Some(delivery) = delivery else {
        return Ok(None);
    };
    storage.sync().await?;
    // A slow proof can outlast the lease. Never start user work with an
    // already stale receipt. The claim committed its own wake above, so
    // expiry still counts this attempt and triggers retry or dead-lettering.
    Ok(delivery.live_at(crate::asyncrt::wall_ms()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delivery() -> Delivery {
        Delivery {
            queue: "jobs".into(),
            message: Message {
                id: [1; 16],
                body: vec![],
            },
            attempt: 1,
            leased_until_ms: 100,
            receipt: Receipt {
                id: [1; 16],
                lease: [2; 16],
            },
        }
    }

    #[test]
    fn expired_during_proof_does_not_enter_handler() {
        assert!(delivery().live_at(99).is_some());
        assert!(delivery().live_at(100).is_none());
        assert!(delivery().live_at(101).is_none());
    }

    #[test]
    fn delivery_debug_omits_lease_authority() {
        let job = delivery();
        assert!(!format!("{job:?}").contains(&format!("{:?}", job.receipt.lease)));
    }
}
