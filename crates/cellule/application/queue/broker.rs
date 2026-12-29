// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use super::{sql::*, transfer};
use crate::application::storage::{SqlRow, SqlValue};
use crate::application::{decode_rpc, Cell, Invocation, Storage};
use crate::engine_api::{HttpResponse, RpcData};
use base64::Engine;
use cellule_logic::queue as policy;
use cellule_native::clone::Value as CloneValue;
use futures_util::TryStreamExt;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};

type Reply = std::result::Result<Value, String>;

struct GroupData {
    entries: Vec<Encoded>,
    calls: Vec<tokio::sync::oneshot::Sender<Reply>>,
    bytes: usize,
}

struct Group {
    data: Mutex<Option<GroupData>>,
    flush: tokio::sync::watch::Sender<bool>,
}

struct Broker {
    storage: Storage,
    queue: String,
    config: Arc<Config>,
    ready: AtomicBool,
    producer: Mutex<Option<Arc<Group>>>,
    callback: Option<crate::application::Handler>,
}

pub(crate) fn create_cell(context: &Context) -> Result<Arc<dyn Cell>> {
    create(context, None)
}

pub(crate) fn create_raft_cell(
    context: &Context,
    callback: crate::application::Handler,
) -> Result<Arc<dyn Cell>> {
    create(context, Some(callback))
}

fn create(
    context: &Context,
    callback: Option<crate::application::Handler>,
) -> Result<Arc<dyn Cell>> {
    let queue = context
        .identity()
        .and_then(|identity| identity.name.clone())
        .ok_or_else(|| error("Queue cell requires its resource name"))?;
    Ok(Arc::new(Broker {
        storage: context.storage()?,
        queue,
        config: context
            .queue_config
            .clone()
            .ok_or_else(|| error("Queue broker is not configured for this activation"))?,
        ready: AtomicBool::new(false),
        producer: Mutex::new(None),
        callback,
    }))
}

fn uuid(version: u8, time: Option<(u64, u16)>) -> Result<String> {
    let mut bytes = [0; 16];
    cellule_native::crypto::random_values(&mut bytes)?;
    if let Some((ms, sequence)) = time {
        bytes[..6].copy_from_slice(&ms.to_be_bytes()[2..]);
        bytes[6] = (sequence >> 8) as u8;
        bytes[7] = sequence as u8;
    }
    bytes[6] = (bytes[6] & 15) | (version << 4);
    bytes[8] = (bytes[8] & 63) | 128;
    let hex = bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    ))
}

fn message_id(at: i64) -> Result<String> {
    static LAST: Mutex<(u64, u16)> = Mutex::new((0, 0));
    let mut last = LAST.lock().unwrap();
    if at as u64 > last.0 {
        *last = (at as u64, 0);
    } else if last.1 == 0xfff {
        *last = (last.0 + 1, 0);
    } else {
        last.1 += 1;
    }
    uuid(7, Some(*last))
}

impl Broker {
    fn retention_cutoff(&self, at: i64) -> i64 {
        self.config
            .limits
            .retention_ms
            .map_or(i64::MIN, |ms| at.saturating_sub(ms))
    }

    fn exec(&self, query: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>> {
        self.storage.system_sql(query, params)
    }

    fn open(&self) -> Result<()> {
        if self.storage.is_raft() || !self.ready.load(Ordering::Acquire) {
            super::provision_storage(&self.storage)?;
            self.ready.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn meta(&self, key: &str) -> Result<Option<String>> {
        self.open()?;
        self.exec(
            "SELECT value FROM __sys_queue_meta WHERE name=?",
            &[key.into()],
        )?
        .first()
        .map(|row| text(row, "value"))
        .transpose()
    }

    fn set_meta(&self, key: &str, value: Option<String>) -> Result<()> {
        self.open()?;
        match value {
            Some(value) => {
                self.exec("INSERT INTO __sys_queue_meta(name,value) VALUES (?,?) ON CONFLICT(name) DO UPDATE SET value=excluded.value",&[key.into(),value.into()])?;
            }
            None => {
                self.exec("DELETE FROM __sys_queue_meta WHERE name=?", &[key.into()])?;
            }
        }
        Ok(())
    }

    fn paused(&self) -> Result<bool> {
        Ok(self.meta("paused")?.as_deref() == Some("1"))
    }

    fn consumer(&self) -> Option<Consumer> {
        self.config.consumers.get(&self.queue).cloned()
    }

    fn metadata(&self) -> super::metadata::Metadata<'_> {
        super::metadata::Metadata::new(
            &self.storage,
            self.config.limits.retention_ms,
            self.config.limits.max_admin_batch_size,
        )
    }

    fn metrics(&self, at: i64, waiting: bool) -> Result<Value> {
        self.open()?;
        self.metadata().metrics(at, waiting)
    }

    fn next_wake(&self, at: i64) -> Result<Option<i64>> {
        self.open()?;
        let paused = self.paused()?;
        let consumer = self.consumer();
        let capacity = match &consumer {
            Some(consumer) if !paused => self.has_capacity(at, consumer)?,
            _ => false,
        };
        let mut ready = Vec::new();
        if capacity {
            let max = consumer.as_ref().unwrap().max_batch_size as i64;
            ready.extend(self.exec("SELECT visible_at AS ready_at,seq FROM __sys_queue_messages INDEXED BY __sys_queue_messages_ready WHERE purge_on_settle=0 AND dlq_target IS NULL AND lease_id IS NULL AND visible_at<=? ORDER BY visible_at,seq LIMIT ?",&[at.into(),max.into()])?);
            ready.extend(self.exec("SELECT leased_until AS ready_at,seq FROM __sys_queue_messages INDEXED BY __sys_queue_messages_lease WHERE purge_on_settle=0 AND dlq_target IS NULL AND lease_id IS NOT NULL AND leased_until<=? ORDER BY leased_until,seq LIMIT ?",&[at.into(),max.into()])?);
            ready.sort_by_key(|row| {
                (
                    number(row, "ready_at").unwrap_or(i64::MAX),
                    number(row, "seq").unwrap_or(i64::MAX),
                )
            });
            ready.truncate(max as usize);
        }
        let visible = if capacity {
            self.exec("SELECT visible_at FROM __sys_queue_messages INDEXED BY __sys_queue_messages_ready WHERE purge_on_settle=0 AND dlq_target IS NULL AND lease_id IS NULL AND visible_at>? ORDER BY visible_at,seq LIMIT 1",&[at.into()])?.first().map(|row|number(row,"visible_at")).transpose()?
        } else {
            None
        };
        // Overdue ordinary leases enter the batch plan only when delivery
        // has capacity. A future expiry can free an occupied delivery slot.
        let lease = if !paused && consumer.is_some() {
            self.exec(NEXT_CONSUMER_LEASE, &[at.into()])?
                .first()
                .map(|row| number(row, "leased_until"))
                .transpose()?
        } else {
            None
        };
        // A purge still owns its leased rows while delivery is paused or full.
        let purge = self
            .exec(NEXT_PURGE_LEASE, &[])?
            .first()
            .map(|row| number(row, "leased_until"))
            .transpose()?;
        let sweep = if let Some(retention) = self.config.limits.retention_ms {
            let delivery = self
                .exec(
                    "SELECT enqueued_at FROM __sys_queue_messages
                     INDEXED BY __sys_queue_messages_retained
                     WHERE dlq_target IS NULL AND purge_on_settle=0
                     ORDER BY enqueued_at,seq LIMIT 1",
                    &[],
                )?
                .first()
                .map(|row| number(row, "enqueued_at").map(|at| at.saturating_add(retention)))
                .transpose()?;
            let transfer = super::transfers::retention_deadline(&self.storage, retention)?;
            delivery.into_iter().chain(transfer).min()
        } else {
            None
        };
        let receipts = if self.config.limits.retention_ms.is_some() {
            self.exec("SELECT expires_at AS next_sweep FROM __sys_queue_transfer_receipts ORDER BY expires_at,transfer_id LIMIT 1",&[])?.first().map(|row|number(row,"next_sweep")).transpose()?
        } else {
            None
        };
        let pending = super::transfers::next_retry(&self.storage, at)?;
        let mut batch = if ready.is_empty() {
            None
        } else {
            let consumer = consumer.unwrap();
            Some(if ready.len() >= consumer.max_batch_size {
                at
            } else {
                number(&ready[0], "ready_at")?.saturating_add(consumer.max_batch_timeout_ms)
            })
        };
        if let Some(pending) = pending {
            batch = Some(batch.map_or(pending, |batch| batch.min(pending)));
        }
        let sweep = [sweep, receipts, purge].into_iter().flatten().min();
        Ok(policy::rearm(at, batch, visible, lease, sweep))
    }

    async fn rearm(&self, context: &Context, at: i64, wait: bool) -> Result<()> {
        match self.next_wake(at)? {
            None if self.storage.is_raft() => self.storage.cancel_raft_work("queue"),
            Some(deadline) if self.storage.is_raft() => {
                self.storage.arm_raft_work("queue", deadline)
            }
            None => self.storage.delete_alarm(),
            Some(deadline) if wait => {
                crate::native_worker::queue_alarm_wait(context, deadline, at).await
            }
            Some(deadline) => crate::native_worker::queue_alarm(context, deadline, at),
        }
    }

    fn enqueue(
        self: &Arc<Self>,
        context: &Context,
        entries: Vec<Encoded>,
    ) -> Result<tokio::sync::oneshot::Receiver<Reply>> {
        ensure!(
            !entries.is_empty()
                && entries.len() <= usize::from(self.config.limits.max_batch_messages),
            "QUEUE_ERROR: producer batch exceeds the host message count limit"
        );
        let mut total = 0usize;
        for entry in &entries {
            ensure!(
                entry.body.len() <= self.config.limits.max_message_bytes
                    && entry.delay
                        <= crate::application::limits::current()
                            .queue
                            .max_delay_seconds,
                "QUEUE_ERROR: message exceeds the host size or delay limit"
            );
            total = total
                .checked_add(entry.body.len())
                .ok_or_else(|| error("batch size overflow"))?;
        }
        ensure!(
            total <= self.config.limits.max_batch_bytes,
            "QUEUE_ERROR: producer batch exceeds the host byte limit"
        );
        context.check_binding_turn()?;
        let bytes = entries.iter().map(|entry| entry.body.len()).sum::<usize>();
        let (reply, receive) = tokio::sync::oneshot::channel();
        if self.storage.is_raft() {
            // One admitted Raft invocation owns this transaction. Cross-call
            // timer batching would retain another invocation's Storage authority.
            self.open()?;
            let at = clock::capture(&self.storage, now())?;
            self.storage.transaction_sync(|_| {
                for entry in &entries { self.exec("INSERT INTO __sys_queue_messages(id,body,content_type,size,enqueued_at,visible_at) VALUES (?,?,?,?,?,?)",&[message_id(at)?.into(),SqlValue::Blob(entry.body.clone()),entry.content_type.clone().into(),(entry.body.len() as i64).into(),at.into(),at.saturating_add(i64::from(entry.delay)*1000).into()])?; }
                Ok(())
            })?;
            let _ = reply.send(Ok(self.metrics(at, false)?));
            return Ok(receive);
        }
        let mut pending = self.producer.lock().unwrap();
        if pending.as_ref().is_some_and(|group| {
            let data = group.data.lock().unwrap();
            data.as_ref().is_none_or(|data| {
                data.calls.len() + 1 > 64
                    || data.entries.len().saturating_add(entries.len())
                        > usize::from(self.config.limits.max_batch_messages)
                    || data.bytes.saturating_add(bytes) > self.config.limits.max_batch_bytes
            })
        }) {
            if let Some(group) = pending.take() {
                let _ = group.flush.send(true);
            }
        }
        let group = match pending.as_ref() {
            Some(group) => group.clone(),
            None => {
                let (flush, mut signal) = tokio::sync::watch::channel(false);
                let group = Arc::new(Group {
                    data: Mutex::new(Some(GroupData {
                        entries: Vec::new(),
                        calls: Vec::new(),
                        bytes: 0,
                    })),
                    flush,
                });
                *pending = Some(group.clone());
                let broker = self.clone();
                let flushed = group.clone();
                let context_copy = context.clone();
                let ms = self.config.limits.producer_group_ms;
                context.wait_until(async move {
                crate::asyncrt::select_biased!{"a full producer group flushes before its owner-local timer";_=signal.changed()=>{},_=crate::asyncrt::sleep(std::time::Duration::from_millis(ms))=>{},}
                broker.flush(&context_copy,flushed).await;Ok(())
            })?;
                group
            }
        };
        let mut data = group.data.lock().unwrap();
        let data = data.as_mut().expect("pending group is not flushing");
        data.entries.extend(entries);
        data.calls.push(reply);
        data.bytes += bytes;
        if data.calls.len() == 64
            || data.entries.len() >= usize::from(self.config.limits.max_batch_messages)
            || data.bytes >= self.config.limits.max_batch_bytes
        {
            pending.take();
            let _ = group.flush.send(true);
        }
        Ok(receive)
    }

    async fn flush(self: &Arc<Self>, context: &Context, group: Arc<Group>) {
        let Some(data) = group.data.lock().unwrap().take() else {
            return;
        };
        {
            let mut pending = self.producer.lock().unwrap();
            if pending
                .as_ref()
                .is_some_and(|pending| Arc::ptr_eq(pending, &group))
            {
                pending.take();
            }
        }
        let at = now();
        let result=async {
            self.open()?;self.storage.transaction_sync(|_| {for entry in &data.entries {self.exec("INSERT INTO __sys_queue_messages(id,body,content_type,size,enqueued_at,visible_at) VALUES (?,?,?,?,?,?)",&[message_id(at)?.into(),SqlValue::Blob(entry.body.clone()),entry.content_type.clone().into(),(entry.body.len() as i64).into(),at.into(),at.saturating_add(i64::from(entry.delay)*1000).into()])?;}Ok(())})?;
            self.rearm(context,at,true).await?;self.metrics(at,false)
        }.await.map_err(|error:anyhow::Error|error.to_string());
        for reply in data.calls {
            let _ = reply.send(result.clone());
        }
    }

    fn sweep(&self, at: i64) -> Result<usize> {
        self.open()?;
        let cutoff = self.retention_cutoff(at);
        let limit = self.config.limits.sweep_batch_rows;
        let messages = self.storage.transaction_sync(|_| {
            let purged = self.exec(
                "DELETE FROM __sys_queue_messages WHERE seq IN (
                   SELECT seq FROM __sys_queue_messages INDEXED BY __sys_queue_messages_purge_due
                   WHERE purge_on_settle=1 AND lease_id IS NOT NULL AND leased_until<=?
                   ORDER BY leased_until,seq LIMIT ?
                 ) RETURNING seq",
                &[at.into(), i64::try_from(limit)?.into()],
            )?;
            let remaining = limit - purged.len();
            if remaining == 0 {
                return Ok(purged.len());
            }
            let rows = self.exec(
                "SELECT seq,lease_id,leased_until FROM __sys_queue_messages
                 WHERE enqueued_at<=? AND (purge_on_settle=0 OR lease_id IS NULL OR leased_until<=?)
                 ORDER BY enqueued_at,seq LIMIT ?",
                &[cutoff.into(), at.into(), i64::try_from(remaining)?.into()],
            )?;
            for row in &rows {
                let seq = number(row, "seq")?;
                if optional_text(row, "lease_id")?.is_some()
                    && optional_number(row, "leased_until")?.is_some_and(|until| until > at)
                {
                    self.exec(
                        "UPDATE __sys_queue_messages SET purge_on_settle=1 WHERE seq=?",
                        &[seq.into()],
                    )?;
                } else {
                    self.exec(
                        "DELETE FROM __sys_queue_messages WHERE seq=?",
                        &[seq.into()],
                    )?;
                }
            }
            Ok(purged.len() + rows.len())
        })?;
        let remaining = limit - messages;
        if remaining == 0 {
            return Ok(messages);
        }
        let receipts=self.storage.transaction_sync(|_| {let rows=self.exec("SELECT transfer_id FROM __sys_queue_transfer_receipts WHERE expires_at<=? ORDER BY expires_at,transfer_id LIMIT ?",&[at.into(),(remaining as i64).into()])?;for row in &rows {self.exec("DELETE FROM __sys_queue_transfer_receipts WHERE transfer_id=?",&[text(row,"transfer_id")?.into()])?;}Ok(rows.len())})?;
        Ok(messages + receipts)
    }

    fn candidates(&self, at: i64, limit: usize) -> Result<Vec<SqlRow>> {
        self.exec(CANDIDATES, &[at.into(), i64::try_from(limit)?.into()])
    }

    fn has_capacity(&self, at: i64, consumer: &Consumer) -> Result<bool> {
        let rows = self.exec(ACTIVE_BATCHES, &[at.into()])?;
        let row = rows.first().ok_or_else(|| error("missing lease count"))?;
        Ok(policy::can_install_lease(
            usize::try_from(number(row, "count")?)?,
            consumer
                .max_concurrency
                .unwrap_or(self.config.limits.max_concurrency),
        ))
    }

    fn lease_batch(
        &self,
        at: i64,
        consumer: &Consumer,
        lease_duration_ms: i64,
    ) -> Result<Option<Value>> {
        if !self.has_capacity(at, consumer)? {
            return Ok(None);
        }
        let rows = self.candidates(at, consumer.max_batch_size + 256)?;
        let deliverable = rows
            .iter()
            .filter(|row| number(row, "purge_on_settle").ok() == Some(0))
            .collect::<Vec<_>>();
        if deliverable.is_empty() {
            self.storage.transaction_sync(|_| {
                for row in &rows {
                    self.exec(
                        "DELETE FROM __sys_queue_messages WHERE seq=?",
                        &[number(row, "seq")?.into()],
                    )?;
                }
                Ok(())
            })?;
            return Ok(None);
        }
        let ready = deliverable
            .iter()
            .map(|row| {
                if optional_text(row, "lease_id")?.is_none() {
                    number(row, "visible_at")
                } else {
                    number(row, "leased_until")
                }
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .min()
            .unwrap();
        if deliverable.len() < consumer.max_batch_size
            && ready.saturating_add(consumer.max_batch_timeout_ms) > at
        {
            return Ok(None);
        }
        self.install_batch(at, consumer, lease_duration_ms, &rows)
    }

    fn install_batch(
        &self,
        at: i64,
        consumer: &Consumer,
        lease_duration_ms: i64,
        rows: &[SqlRow],
    ) -> Result<Option<Value>> {
        let facts = rows
            .iter()
            .map(|row| {
                Ok(policy::BatchRow {
                    seq: number(row, "seq")?,
                    visible_at: number(row, "visible_at")?,
                    lease_generation: u64::try_from(number(row, "lease_generation")?)?,
                    leased_until: optional_number(row, "leased_until")?,
                    purge_on_settle: number(row, "purge_on_settle")? != 0,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let plan = policy::batch_plan(at, &facts, consumer.max_batch_size)?;
        let by_seq = rows
            .iter()
            .map(|row| Ok((number(row, "seq")?, row)))
            .collect::<Result<HashMap<_, _>>>()?;
        let mut expiry = HashMap::new();
        let mut transfers = HashMap::new();
        for lease in plan.leases.iter().filter(|lease| lease.reclaimed) {
            let row = by_seq[&lease.seq];
            let decision = policy::expire_lease(
                at,
                u16::try_from(number(row, "attempts")?)?,
                consumer.max_retries,
                consumer.retry_delay_seconds,
                number(row, "purge_on_settle")? != 0,
            );
            if decision.action == policy::ExpiredLeaseAction::Exhausted
                && consumer.dead_letter_queue.is_some()
            {
                transfers.insert(lease.seq, uuid(4, None)?);
            }
            expiry.insert(lease.seq, decision);
        }
        let installs=plan.leases.iter().filter(|lease|expiry.get(&lease.seq).is_none_or(|expiry|matches!(expiry.action,policy::ExpiredLeaseAction::RetryAt(deadline) if deadline<=at))).collect::<Vec<_>>();
        let lease_id = uuid(4, None)?;
        let leased_until = at
            .saturating_add(lease_duration_ms)
            .min(9_007_199_254_740_991);
        self.storage.transaction_sync(|_| {
            for seq in &plan.delete_purged {self.exec("DELETE FROM __sys_queue_messages WHERE seq=? AND purge_on_settle=1 AND (lease_id IS NULL OR leased_until<=?)",&[(*seq).into(),at.into()])?;}
            for (seq,expiry) in &expiry {match expiry.action {
                policy::ExpiredLeaseAction::DeletePurged=>{self.exec("DELETE FROM __sys_queue_messages WHERE seq=? AND leased_until<=?",&[(*seq).into(),at.into()])?;},
                policy::ExpiredLeaseAction::Exhausted=>{if let Some(target)=&consumer.dead_letter_queue {self.exec("UPDATE __sys_queue_messages SET attempts=?,lease_id=NULL,leased_until=?,dlq_target=?,dlq_transfer_id=?,transfer_kind='dead-letter' WHERE seq=? AND leased_until<=?",&[i64::from(expiry.attempt).into(),super::transfers::ready_at(&self.storage,at),target.clone().into(),transfers[seq].clone().into(),(*seq).into(),at.into()])?;}else{self.exec("DELETE FROM __sys_queue_messages WHERE seq=? AND leased_until<=?",&[(*seq).into(),at.into()])?;}},
                policy::ExpiredLeaseAction::RetryAt(deadline) if deadline>at=>{self.exec("UPDATE __sys_queue_messages SET attempts=?,visible_at=?,lease_id=NULL,leased_until=NULL WHERE seq=? AND leased_until<=?",&[i64::from(expiry.attempt).into(),deadline.into(),(*seq).into(),at.into()])?;},_=>{},
            }}
            for lease in &installs {ensure!(lease.generation<=9_007_199_254_740_991,"QUEUE_ERROR: message {} exhausted its safe lease generation",lease.seq);let generation=lease.generation as i64;self.exec("UPDATE __sys_queue_messages SET lease_id=?,lease_generation=?,leased_until=?,attempts=attempts+? WHERE seq=? AND lease_generation=? AND (lease_id IS NULL OR leased_until<=?)",&[lease_id.clone().into(),generation.into(),leased_until.into(),i64::from(lease.reclaimed).into(),lease.seq.into(),(generation-1).into(),at.into()])?;}Ok(())
        })?;
        if installs.is_empty() {
            return Ok(None);
        }
        let leased=self.exec("SELECT seq,id,body,content_type,enqueued_at,attempts,lease_generation FROM __sys_queue_messages WHERE lease_id=? ORDER BY visible_at,seq",&[lease_id.clone().into()])?;
        ensure!(
            leased.len() == installs.len(),
            "QUEUE_ERROR: the Queue lease transaction changed fewer rows than its plan"
        );
        let leases=leased.iter().map(|row|Ok(json!({"message_id":text(row,"id")?,"seq":number(row,"seq")?,"generation":number(row,"lease_generation")?}))).collect::<Result<Vec<_>>>()?;
        let messages=leased.iter().map(|row|Ok(json!({"id":text(row,"id")?,"timestampMs":number(row,"enqueued_at")?,"bodyBase64":base64::engine::general_purpose::STANDARD.encode(blob(row,"body")?),"contentType":text(row,"content_type")?,"attempts":number(row,"attempts")?+1}))).collect::<Result<Vec<_>>>()?;
        Ok(Some(
            json!({"leaseId":lease_id,"leases":leases,"messages":messages,"metrics":self.metrics(at,true)?}),
        ))
    }

    async fn accept(
        &self,
        context: &Context,
        graph: &StructuredValue,
        body: &CloneValue,
    ) -> Result<Value> {
        use super::transfer::Refusal;
        let transfers =
            wire::array(graph, wire::field(graph, body, "transfers")).map_err(Refusal::invalid)?;
        ensure!(
            !transfers.is_empty()
                && transfers.len() <= usize::from(self.config.limits.max_batch_messages),
            "QUEUE_ERROR: a Queue transfer batch has an invalid size"
        );
        let transfers = transfers
            .iter()
            .map(|value| {
                super::transfer::Transfer::decode(
                    graph,
                    value,
                    self.config.limits.max_message_bytes,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        self.open()?;
        let at = clock::capture(&self.storage, now())?;
        // Validate the entire batch before its first write, in the same
        // transaction on both backends. A known refusal is returned only after
        // that read-only transaction closes successfully. SQL/rollback/proof
        // failures keep their original host-failure path.
        let refusal = self.storage.transaction_sync(|_| {
            let mut fingerprints = HashMap::new();
            let mut pending = Vec::new();
            for transfer in transfers {
                if let Some(previous) = fingerprints.insert(transfer.id.clone(), transfer.fingerprint) {
                    if previous != transfer.fingerprint {
                        return Ok(Some(Refusal::Conflict));
                    }
                    continue;
                }
                if let Some(receipt) = self.exec(
                    "SELECT message_id,dead_letter_source,payload_fingerprint FROM __sys_queue_transfer_receipts WHERE transfer_id=?",
                    &[transfer.id.clone().into()],
                )?.first() {
                    if text(receipt, "message_id")? != transfer.message
                        || optional_text(receipt, "dead_letter_source")? != transfer.source
                        || blob(receipt, "payload_fingerprint")?.as_slice() != transfer.fingerprint.as_slice() {
                        return Ok(Some(Refusal::Conflict));
                    }
                    continue;
                }
                pending.push(transfer);
            }
            for transfer in pending {
                self.exec(
                    "INSERT INTO __sys_queue_transfer_receipts(transfer_id,message_id,dead_letter_source,payload_fingerprint,expires_at) VALUES (?,?,?,?,?)",
                    &[transfer.id.clone().into(), transfer.message.clone().into(), sql_text(transfer.source.clone()),
                      SqlValue::Blob(transfer.fingerprint.to_vec()),
                      self.config.limits.retention_ms.map_or(i64::MAX, |ms| at.saturating_add(ms)).into()],
                )?;
                let size = i64::try_from(transfer.body.len())?;
                self.exec(
                    "INSERT INTO __sys_queue_messages(id,body,content_type,size,enqueued_at,visible_at,attempts,dlq_transfer_id,dead_letter_source) VALUES (?,?,?,?,?,?,0,?,?)",
                    &[transfer.message.into(), SqlValue::Blob(transfer.body), transfer.content_type.into(),
                      size.into(), at.into(), at.into(), transfer.id.into(), sql_text(transfer.source)],
                )?;
            }
            Ok(None)
        })?;
        if let Some(refusal) = refusal {
            return Err(refusal.into());
        }
        self.rearm(context, at, false).await?;
        self.metrics(at, false)
    }

    async fn drive_dlq(&self, context: &Context, limit: usize) -> Result<usize> {
        self.open()?;
        let at = clock::observe(&self.storage, now())?;
        let limit = limit.min(usize::from(self.config.limits.max_batch_messages));
        let pending =
            super::transfers::pending(&self.storage, self.retention_cutoff(at), at, limit)?;
        let mut groups = IndexMap::<String, Vec<&SqlRow>>::new();
        for row in &pending {
            groups
                .entry(text(row, "dlq_target")?)
                .or_default()
                .push(row);
        }
        let mut delivered = 0;
        for (target, rows) in groups {
            let scope = crate::engine_api::queue_cell_scope(&target);
            let shared = self.storage.is_raft();
            let mut remaining = rows.as_slice();
            while !remaining.is_empty() {
                let redrive = shared && text(remaining[0], "transfer_kind")? == "redrive";
                let (count, args) = if shared {
                    // Authorization differs by kind. Keep the selected order
                    // even when one destination has both kinds of work.
                    let kind = remaining[0].get("transfer_kind");
                    let end = remaining
                        .iter()
                        .position(|row| row.get("transfer_kind") != kind)
                        .unwrap_or(remaining.len());
                    let limit = super::super::cell_bindings::queue_transfer_argument_limit(
                        &scope, &target, redrive,
                    )?;
                    match transfer::fit_batch(&remaining[..end], &self.queue, limit)? {
                        Some((count, args)) => (count, Some(args)),
                        // Keep an unsendable row eligible at the next retry
                        // window so it does not block other pending transfers.
                        None => (1, None),
                    }
                } else {
                    (
                        remaining.len(),
                        Some(transfer::encode_batch(remaining, &self.queue)?),
                    )
                };
                let (selected, rest) = remaining.split_at(count);
                remaining = rest;
                let claimed = if shared {
                    let dispatch = crate::storage::capture_raft_dispatch()?.ok_or(
                        crate::application::consensus::CommandFailure::UnsupportedCapability,
                    )?;
                    let remaining = i64::try_from(dispatch.remaining_timeout()?.as_millis())?;
                    let at = clock::capture(&self.storage, now())?;
                    let until = at.saturating_add(remaining).min(9_007_199_254_740_991);
                    let claimed = super::transfers::claim(
                        &self.storage,
                        selected,
                        self.retention_cutoff(at),
                        at,
                        until,
                    )?;
                    if claimed.is_empty() {
                        continue;
                    }
                    // The source checkpoint retains both the claim and wake.
                    self.rearm(context, at, false).await?;
                    claimed
                } else {
                    selected.to_vec()
                };
                let Some(mut args) = args else {
                    tracing::warn!(queue = %self.queue, %target, "Queue transfer does not fit its target wire limit");
                    continue;
                };
                if claimed.len() != selected.len() {
                    // A competing writer can take ownership while an earlier
                    // batch is dispatched. Send just the rows still claimed.
                    args = transfer::encode_batch(&claimed, &self.queue)?;
                }
                let result = if redrive {
                    super::super::cell_bindings::queue_redrive(context, target.clone(), args)
                        .await?
                } else {
                    context
                        .rpc_cell(
                            scope.clone(),
                            Some(target.clone()),
                            transfer::ACCEPT.into(),
                            args,
                        )
                        .await?
                };
                decode_rpc_result(&result)?;
                super::transfers::delivered(&self.storage, &claimed)?;
                delivered += claimed.len();
            }
        }
        Ok(delivered)
    }

    async fn alarm(&self, context: &Context) -> Result<()> {
        let at = now();
        if let Err(error) = self.drive_dlq(context, 100).await {
            tracing::error!(%error,"Queue DLQ transfer failed");
        }
        // Raft already admitted this callback. Its monotonic deadline fences
        // further handler polling; retain an additional settlement budget. Do
        // not inherit Fleet's unrelated five-minute stateless handler lease.
        let (at, lease_duration_ms) = if self.storage.is_raft() {
            let dispatch = crate::storage::capture_raft_dispatch()?
                .ok_or(crate::application::consensus::CommandFailure::UnsupportedCapability)?;
            let remaining = i64::try_from(dispatch.remaining_timeout()?.as_millis())?;
            let settle = i64::try_from(crate::asyncrt::services().operation_deadline_ms()?)?;
            (
                clock::capture(&self.storage, now())?,
                policy::lease_duration_ms(0, remaining, settle),
            )
        } else {
            (at, self.config.lease_duration_ms)
        };
        let swept = self.sweep(at)?;
        let mut batches = Vec::new();
        if !self.paused()? {
            if let Some(consumer) = self.consumer() {
                while let Some(batch) = self.lease_batch(at, &consumer, lease_duration_ms)? {
                    batches.push(batch);
                    if self.callback.is_some() {
                        // One Raft callback owns one delivered batch. Leasing
                        // later batches before entering their handlers would
                        // spend their retry attempts if an earlier one stalls.
                        // Remaining readiness stays in the committed work index.
                        break;
                    }
                }
            }
        }
        if let Err(error) = self.drive_dlq(context, 100).await {
            tracing::error!(%error,"Queue DLQ transfer failed");
        }
        self.rearm(context, at, false).await?;
        if swept >= self.config.limits.sweep_batch_rows && batches.is_empty() {
            return if self.storage.is_raft() {
                self.storage.arm_raft_work("queue", at.saturating_add(1))
            } else {
                self.storage.set_alarm(at.saturating_add(1))
            };
        }
        if let Some(consumer) = self.consumer() {
            for batch in batches {
                if let Some(callback) = &self.callback {
                    ensure!(
                        consumer.script == context.worker_config.script_name,
                        "Queue consumer script differs from the admitted deployment"
                    );
                    // Persist every lease and its next wake before entering user
                    // code. On cancellation the lease expiry owns redelivery.
                    self.storage.sync().await?;
                    let request = crate::queue_policy::dispatch_request(
                        context.generation,
                        context.identity().expect("Queue identity").scope.clone(),
                        consumer.script.clone(),
                        self.queue.clone(),
                        &batch.to_string(),
                    )?;
                    let mut callback_context = context.clone();
                    callback_context.identity = None;
                    let result =
                        callback(callback_context, Invocation::Queue(request.batch)).await?;
                    let Output::Queue(result) = result else {
                        return Err(error("Queue consumer returned an invalid output"));
                    };
                    let body = json!({"leaseId":request.lease_id,"leases":request.leases,
                        "outcome":if matches!(result.outcome,QueueOutcome::Ok){"ok"}else{"exception"},"error":result.error,
                        "ackAll":result.ack_all,"retryBatch":{"retry":result.retry_batch.retry,"delaySeconds":result.retry_batch.delay_seconds},
                        "explicitAcks":result.explicit_acks,"retryMessages":result.retry_messages.into_iter().map(|r|json!({"msgId":r.msg_id,"delaySeconds":r.delay_seconds})).collect::<Vec<_>>()});
                    self.settle(context, &body).await?;
                    continue;
                }
                // Shared-group consumers enter only through the adapter above,
                // after its claim and batch lease have their required proof.
                ensure!(
                    !self.storage.is_raft(),
                    crate::application::consensus::CommandFailure::UnsupportedCapability
                );
                crate::native_worker::queue_dispatch(
                    context,
                    consumer.script.clone(),
                    self.queue.clone(),
                    batch,
                )
                .await?;
            }
        }
        Ok(())
    }

    fn matching(&self, body: &Value, at: i64) -> Result<Option<Vec<SqlRow>>> {
        let Some(id) = body["leaseId"].as_str() else {
            return Ok(None);
        };
        let Some(leases) = body["leases"].as_array() else {
            return Ok(None);
        };
        let rows = self.exec(SETTLEMENT_MEMBERS, &[at.into(), id.into()])?;
        // Keep the complete membership for the generation check. An expired
        // member invalidates the batch even before the reclaimer changes it.
        for row in &rows {
            if number(row, "lease_live")? == 0 {
                return Ok(None);
            }
        }
        let submitted = leases
            .iter()
            .map(|lease| {
                let seq = lease["seq"].as_i64()?;
                let generation = lease["generation"].as_u64()?;
                if seq.unsigned_abs() > 9_007_199_254_740_991 || generation > 9_007_199_254_740_991
                {
                    return None;
                }
                Some(policy::LeaseMember {
                    seq,
                    message_id: lease["message_id"].as_str()?,
                    generation,
                })
            })
            .collect::<Option<Vec<_>>>();
        let Some(submitted) = submitted else {
            return Ok(None);
        };
        let names = rows
            .iter()
            .map(|row| text(row, "id"))
            .collect::<Result<Vec<_>>>()?;
        let current = rows
            .iter()
            .zip(&names)
            .map(|(row, id)| {
                Ok(policy::LeaseMember {
                    seq: number(row, "seq")?,
                    message_id: id,
                    generation: u64::try_from(number(row, "lease_generation")?)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(policy::settlement_matches(&current, &submitted).then_some(rows))
    }

    /// A successful settlement frees one slot. Fill at most that slot
    /// while still in this turn. The alarm owns partial batches, retries,
    /// reclamation and all Raft deliveries.
    fn refill(&self, at: i64, consumer: &Consumer) -> Result<Option<Value>> {
        if self.storage.is_raft() || self.callback.is_some() || self.paused()? {
            return Ok(None);
        }
        // Only take over when a future recovery wake is already installed.
        // get_alarm hides the generation currently being consumed.
        let Some(wake) = self.storage.get_alarm()?.filter(|wake| *wake > at) else {
            return Ok(None);
        };
        if !self.has_capacity(at, consumer)? {
            return Ok(None);
        }
        let rows = self.candidates(at, consumer.max_batch_size)?;
        if rows.len() != consumer.max_batch_size {
            return Ok(None);
        }
        for row in &rows {
            if optional_text(row, "lease_id")?.is_some()
                || optional_number(row, "leased_until")?.is_some()
                || number(row, "purge_on_settle")? != 0
                || number(row, "attempts")? != 0
                || number(row, "enqueued_at")? <= self.retention_cutoff(at)
            {
                return Ok(None);
            }
        }
        let batch = self.install_batch(at, consumer, self.config.lease_duration_ms, &rows)?;
        // Keep earlier recovery coverage, including its publication gate.
        // A newly due batch or a nearer sweep still moves the alarm forward.
        match self.next_wake(at)? {
            Some(deadline) if deadline < wake => self.storage.set_alarm(deadline)?,
            _ => crate::native_worker::refresh_wake_gate(self.storage.scope()?)?,
        }
        Ok(batch)
    }

    async fn settle(&self, context: &Context, body: &Value) -> Result<bool> {
        self.open()?;
        let at = clock::capture(&self.storage, now())?;
        let Some(rows) = self.matching(body, at)? else {
            return Ok(false);
        };
        let Some(consumer) = self.consumer() else {
            return Ok(false);
        };
        let acks = body["explicitAcks"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect::<std::collections::HashSet<_>>();
        let retries = body["retryMessages"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|retry| {
                retry["msgId"]
                    .as_str()
                    .map(|id| (id, retry.get("delaySeconds")))
            })
            .collect::<HashMap<_, _>>();
        let retry_batch = body["retryBatch"]["retry"] == true;
        let exception = body["outcome"] == "exception";
        let ack_all = body["ackAll"] == true;
        self.storage.transaction_sync(|_| {for row in &rows {
            let id=text(row,"id")?;let seq=number(row,"seq")?;let generation=number(row,"lease_generation")?;let lease=body["leaseId"].as_str().unwrap();
            let retry=!ack_all && !acks.contains(id.as_str()) && (retries.contains_key(id.as_str()) || retry_batch || exception);let purged=number(row,"purge_on_settle")?!=0;
            let attempt=u16::try_from(number(row,"attempts")?+1)?;let exhausted=policy::exhausted(attempt,consumer.max_retries);
            if purged || !retry || (exhausted && consumer.dead_letter_queue.is_none()) {self.exec("DELETE FROM __sys_queue_messages WHERE seq=? AND lease_id=? AND lease_generation=?",&[seq.into(),lease.into(),generation.into()])?;continue;}
            let explicit=if let Some(delay)=retries.get(id.as_str()){*delay}else if retry_batch {body["retryBatch"].get("delaySeconds")}else{None};
            let explicit=explicit.filter(|value|!value.is_null()).map(|value|value.as_u64().and_then(|value|u32::try_from(value).ok()).ok_or_else(||error("Queue retry explicitSeconds is out of range"))).transpose()?;
            if exhausted {self.exec("UPDATE __sys_queue_messages SET attempts=attempts+1,lease_id=NULL,leased_until=?,dlq_target=?,dlq_transfer_id=?,transfer_kind='dead-letter' WHERE seq=? AND lease_id=? AND lease_generation=?",&[super::transfers::ready_at(&self.storage,at),consumer.dead_letter_queue.clone().unwrap().into(),uuid(4,None)?.into(),seq.into(),lease.into(),generation.into()])?;}
            else {self.exec("UPDATE __sys_queue_messages SET attempts=attempts+1,visible_at=?,lease_id=NULL,leased_until=NULL WHERE seq=? AND lease_id=? AND lease_generation=?",&[policy::retry_at(at,explicit,consumer.retry_delay_seconds).into(),seq.into(),lease.into(),generation.into()])?;}
        }Ok(())})?;
        if let Err(error) = self.drive_dlq(context, 100).await {
            tracing::error!(%error,"Queue DLQ transfer deferred");
        }
        let rearm_at = clock::capture(&self.storage, now())?;
        if !exception && !retry_batch && retries.is_empty() {
            if let Some(batch) = self.refill(rearm_at, &consumer)? {
                // As for alarm dispatch, the channel send must wait for
                // the lease position and the current ownership proof.
                crate::native_worker::queue_dispatch(
                    context,
                    consumer.script,
                    self.queue.clone(),
                    batch,
                )
                .await?;
                return Ok(true);
            }
        }
        self.rearm(context, rearm_at, false).await?;
        Ok(true)
    }

    async fn purge(&self, context: &Context) -> Result<Value> {
        self.open()?;
        let at = clock::capture(&self.storage, now())?;
        let (deleted,leased)=self.storage.transaction_sync(|_| {let mut after=0;let mut deleted=0;let mut leased=0;loop {
            let rows=self.exec("SELECT seq,lease_id,leased_until FROM __sys_queue_messages WHERE seq>? ORDER BY seq LIMIT 256",&[after.into()])?;if rows.is_empty(){break;}after=number(rows.last().unwrap(),"seq")?;
            let facts=rows.iter().map(|row|Ok(policy::PurgeRow{seq:number(row,"seq")?,lease_id_present:optional_text(row,"lease_id")?.is_some(),leased_until:optional_number(row,"leased_until")?})).collect::<Result<Vec<_>>>()?;let plan=policy::purge_plan(at,&facts);
            for seq in plan.delete {self.exec("DELETE FROM __sys_queue_messages WHERE seq=? AND (lease_id IS NULL OR leased_until IS NULL OR leased_until<=?)",&[seq.into(),at.into()])?;deleted+=1;}
            for seq in plan.mark_for_settle {self.exec("UPDATE __sys_queue_messages SET purge_on_settle=1 WHERE seq=? AND lease_id IS NOT NULL AND leased_until>?",&[seq.into(),at.into()])?;leased+=1;}
        }Ok((deleted,leased))})?;
        self.rearm(context, at, false).await?;
        Ok(json!({"deleted":deleted,"leased":leased,"metrics":self.metrics(at,false)?}))
    }

    async fn redrive(&self, context: &Context, limit: i64) -> Result<Value> {
        self.drive_dlq(context, 100).await?;
        let at = clock::capture(&self.storage, now())?;
        let rows=self.exec("SELECT seq,dead_letter_source FROM __sys_queue_messages WHERE dead_letter_source IS NOT NULL AND dlq_target IS NULL AND purge_on_settle=0 AND enqueued_at>? AND (lease_id IS NULL OR leased_until<=?) ORDER BY visible_at,seq LIMIT ?",&[self.retention_cutoff(at).into(),at.into(),limit.into()])?;
        self.storage.transaction_sync(|_| {for row in &rows {let source=text(row,"dead_letter_source")?;self.exec("UPDATE __sys_queue_messages SET dlq_target=?,dlq_transfer_id=?,transfer_kind='redrive',lease_id=NULL,leased_until=? WHERE seq=? AND dead_letter_source=? AND dlq_target IS NULL AND purge_on_settle=0 AND (lease_id IS NULL OR leased_until<=?)",&[source.clone().into(),uuid(4,None)?.into(),super::transfers::ready_at(&self.storage,at),number(row,"seq")?.into(),source.into(),at.into()])?;}Ok(())})?;
        if !self.storage.is_raft() {
            // Fleet has already persisted the mark and needs this retry wake.
            self.rearm(context, at, false).await?;
        }
        // Native dispatch arms each claim before its source checkpoint, and
        // the final rearm below covers paths with no external I/O. An earlier
        // immediate unclaimed wake would compete with the live transfer.
        self.drive_dlq(context, 100).await?;
        let rearm_at = clock::capture(&self.storage, now())?;
        self.rearm(context, rearm_at, false).await?;
        Ok(json!({"redriven":rows.len(),"metrics":self.metrics(rearm_at,false)?}))
    }

    async fn rpc(
        self: &Arc<Self>,
        context: &Context,
        method: &str,
        args: &RpcData,
    ) -> Result<RpcData> {
        let graph = decode_rpc(args)?;
        let arguments = wire::array(&graph, &graph.root)?;
        let body = arguments.first().unwrap_or(&CloneValue::Undefined);
        let result = match method {
            "__queueMetrics" => {
                self.open()?;
                self.metrics(clock::observe(&self.storage, now())?, false)?
            }
            "__queueSend" => {
                let entries = wire::array(&graph, wire::field(&graph, body, "entries"))?
                    .iter()
                    .map(|entry| {
                        let field = |name| wire::field(&graph, entry, name);
                        Ok(Encoded {
                            body: wire::bytes(&graph, field("body"))?,
                            content_type: wire::string(field("contentType"))?,
                            delay: u32::try_from(wire::number(field("delaySeconds"))?)?,
                        })
                    })
                    .collect::<Result<_>>()?;
                let result = self
                    .enqueue(context, entries)?
                    .await
                    .map_err(|_| error("Queue producer group was retired"))?
                    .map_err(anyhow::Error::msg)?;
                if self.storage.is_raft() {
                    let at = clock::capture(&self.storage, now())?;
                    self.rearm(context, at, false).await?;
                }
                result
            }
            transfer::ACCEPT => self.accept(context, &graph, body).await?,
            super::OPERATOR => {
                let input = graph.to_json()?;
                self.control(
                    context,
                    input.get(0).ok_or_else(|| error("Queue operator input"))?,
                )
                .await?
            }
            _ => return Err(error(format!("Queue cell has no RPC method {method}"))),
        };
        match args {
            RpcData::Leased { .. } => {
                anyhow::bail!("leased RPC arguments are not supported by this value-only service")
            }
            RpcData::Json(_) => Ok(RpcData::Json(result.to_string())),
            RpcData::Structured(_) => encode_rpc(&StructuredValue::from_json(result)?),
        }
    }

    async fn control(&self, context: &Context, body: &Value) -> Result<Value> {
        Ok(match body["op"].as_str() {
            Some("info" | "peek") => {
                self.open()?;
                self.metadata()
                    .read(body, clock::observe(&self.storage, now())?)?
            }
            Some("purge") => self.purge(context).await?,
            Some(op @ ("pause" | "resume")) => {
                let paused = op == "pause";
                self.set_meta("paused", paused.then(|| "1".into()))?;
                let at = clock::capture(&self.storage, now())?;
                self.rearm(context, at, false).await?;
                let mut metrics = self.metrics(at, false)?;
                metrics["paused"] = json!(paused);
                metrics
            }
            Some("redrive") => {
                let limit =
                    super::metadata::limit(body, 100, self.config.limits.max_admin_batch_size)?;
                self.redrive(context, limit).await?
            }
            _ => {
                return Err(error(format!(
                    "unknown operation {}",
                    body.get("op")
                        .map(Value::to_string)
                        .unwrap_or_else(|| "undefined".into())
                )))
            }
        })
    }

    async fn fetch(&self, context: &Context, request: crate::application::Request) -> HttpResponse {
        if request.method != "POST" {
            return http(404, b"Queue route not found".to_vec(), false);
        }
        let body = async {
            let mut stream = context.take_body(request.body)?;
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.try_next().await.map_err(anyhow::Error::msg)? {
                bytes.extend(chunk);
            }
            Ok::<_, anyhow::Error>(serde_json::from_slice::<Value>(&bytes)?)
        }
        .await;
        let Ok(body) = body else {
            return http(400, b"invalid Queue request".to_vec(), false);
        };
        let result: Result<HttpResponse> = async {
            if url::Url::parse(&request.url)?.path() == "/__qSettle" {
                return Ok(if self.settle(context, &body).await? {
                    http(204, Vec::new(), false)
                } else {
                    http(409, b"stale Queue settlement".to_vec(), false)
                });
            }
            let commits = self.storage.watch_commits();
            Ok(match self.control(context, &body).await {
                Ok(result) => http(200, serde_json::to_vec(&json!({"result":result}))?, true),
                // A redrive also sends messages to other queues. This cell's
                // database shows that only after their answer.
                Err(error) => failure(&error, body["op"] != "redrive" && commits.unchanged()),
            })
        }
        .await;
        result.unwrap_or_else(|error| failure(&error, false))
    }
}

/// `refused` is the proof that the request changed nothing.
fn failure(error: &anyhow::Error, refused: bool) -> HttpResponse {
    let body = crate::refusal::body(error.to_string(), refused);
    let body = serde_json::to_vec(&body).expect("Queue error JSON");
    http(400, body, true)
}

fn http(status: u16, body: Vec<u8>, json: bool) -> HttpResponse {
    HttpResponse {
        status,
        body,
        stream: None,
        headers: if json {
            vec![("content-type".into(), "application/json".into())]
        } else {
            Vec::new()
        },
        websocket: None,
        write_position: None,
        observed_position: None,
    }
}

impl Cell for Broker {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            match invocation {
                Invocation::Fetch(request) => Ok(Output::Http(self.fetch(&context, request).await)),
                Invocation::Alarm { .. } => {
                    self.alarm(&context).await?;
                    Ok(Output::Done)
                }
                Invocation::CellRpc { method, args } => match self
                    .rpc(&context, &method, &args)
                    .await
                {
                    Ok(reply) => Ok(Output::Rpc(reply)),
                    Err(error)
                        if error.is::<super::transfer::Refusal>()
                            || (!self.storage.is_raft()
                                && matches!(args, RpcData::Structured(_))) =>
                    {
                        Ok(Output::Rpc(RpcData::Structured(
                            cellule_native::rpc::encode_error(&error.to_string(), "Error", None)?
                                .into(),
                        )))
                    }
                    Err(error) => Err(error),
                },
                _ => Err(error("Queue cell received an unsupported event")),
            }
        })
    }
}
