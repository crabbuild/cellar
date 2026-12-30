// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Named /dev/shm files via unkernel's drivers/misc/kwshm.c. The caller
//! owns no page addresses. CPU 0 copies while Linux pins the pages and
//! completes a call only after the kernel checks and releases the export.
use super::ram::Ram;
use crate::{unkernel::MAX_BYTES, Validation};
use anyhow::{ensure, Context as _, Result};
use std::collections::HashSet;
use tokio::sync::oneshot;
use wasmtime::SharedMemory;

const PAGE: usize = 4096;
const MAX_FILE: usize = 16 << 20;
pub(super) const REQUEST_BYTES: usize = 280;
const OPEN: u32 = 1;
const CREATE: u32 = 2;
const CHECK: u32 = 4;
const CLOSE: u32 = 5;
const WRITABLE: u32 = 1;
const GUEST: u32 = 2;

pub(in crate::unkernel) struct Access {
    name: String,
    operation: Operation,
}

enum Operation {
    Create(usize),
    Read(usize, usize),
    Write(usize, Vec<u8>),
}

impl Access {
    fn new(name: &str, operation: Operation) -> Result<Self> {
        ensure!(
            !matches!(name, "" | "." | "..") && name.len() <= 255 && !name.contains(['/', '\0']),
            Validation
        );
        Ok(Self {
            name: name.to_owned(),
            operation,
        })
    }

    pub(in crate::unkernel) fn create(name: &str, size: usize) -> Result<Self> {
        ensure!(size <= MAX_FILE, Validation);
        Self::new(name, Operation::Create(size))
    }

    fn range(offset: usize, len: usize) -> Result<()> {
        ensure!(len <= MAX_BYTES && offset <= MAX_FILE - len, Validation);
        Ok(())
    }

    pub(in crate::unkernel) fn read(name: &str, offset: usize, len: usize) -> Result<Self> {
        Self::range(offset, len)?;
        Self::new(name, Operation::Read(offset, len))
    }

    pub(in crate::unkernel) fn write(name: &str, offset: usize, data: &[u8]) -> Result<Self> {
        Self::range(offset, data.len())?;
        Self::new(name, Operation::Write(offset, data.to_vec()))
    }
}

impl super::Guest {
    pub(in crate::unkernel) fn require_shared_files(&self) -> Result<()> {
        ensure!(self.shared_files.is_some(), "shared files disabled");
        Ok(())
    }

    pub(in crate::unkernel) async fn shared_file(&self, file: Access) -> Result<Vec<u8>> {
        // Serialize open through close, including across concurrent session
        // operations. The session bounds waiters and cancels the VM on loss.
        let _guard = self
            .shared_files
            .as_ref()
            .context("shared files disabled")?
            .lock()
            .await;
        self.client.shared_file(file).await
    }
}

pub(super) struct Request {
    pub file: Access,
    pub reply: oneshot::Sender<Result<Vec<u8>>>,
}

struct Export {
    id: u32,
    writable: bool,
    size: usize,
    pages: Vec<usize>,
}

impl Export {
    fn parse(
        ram: Ram<'_>,
        id: u32,
        flags: u32,
        size: usize,
        list: usize,
        count: usize,
    ) -> Result<Self> {
        ensure!(
            id != 0 && flags & !WRITABLE == 0,
            "unexpected shared file export"
        );
        ensure!(
            size <= MAX_FILE && count == size.div_ceil(PAGE),
            "invalid shared file size"
        );
        // The kernel frees the table as soon as attach returns. Validate
        // every page, including any outside the requested byte range.
        let mut pages = Vec::with_capacity(count);
        let mut seen = HashSet::with_capacity(count);
        if count != 0 {
            let table = ram.read(list, count * 4)?;
            for entry in table.as_chunks::<4>().0 {
                let page = u32::from_le_bytes(*entry) as usize;
                ensure!(
                    page != 0 && page.is_multiple_of(PAGE) && seen.insert(page),
                    "invalid shared file page"
                );
                ram.region(page, PAGE)?;
                pages.push(page);
            }
        }
        Ok(Self {
            id,
            writable: flags & WRITABLE != 0,
            size,
            pages,
        })
    }

    fn transfer(
        &self,
        ram: Ram<'_>,
        dirty: Option<&SharedMemory>,
        op: &Operation,
    ) -> Result<Vec<u8>> {
        let (offset, len) = match op {
            Operation::Create(size) => {
                ensure!(
                    self.writable && *size == self.size,
                    "shared file creation mismatch"
                );
                return Ok(Vec::new());
            }
            Operation::Read(offset, len) => (*offset, *len),
            Operation::Write(offset, bytes) => {
                ensure!(self.writable, "read-only shared file");
                (*offset, bytes.len())
            }
        };
        ensure!(
            offset <= self.size && len <= self.size - offset,
            "shared file range exceeds size"
        );
        let mut out = if matches!(op, Operation::Read(..)) {
            vec![0; len]
        } else {
            Vec::new()
        };
        let mut done = 0;
        while done < len {
            let pos = offset + done;
            let within = pos % PAGE;
            let address = self.pages[pos / PAGE] + within;
            let end = done + (PAGE - within).min(len - done);
            if let Operation::Write(_, data) = op {
                ram.write(dirty, address, &data[done..end])?;
            } else {
                ram.read_into(address, &mut out[done..end])?;
            }
            done = end;
        }
        Ok(out)
    }
}

// All transitions run synchronously in imports on the primary CPU. No
// in-flight state may cross a checkpoint, even after a successful copy.
enum Phase {
    Submit,
    Opening,
    Attached(Export),
    Check(u32),
    Checking(u32),
    Close(u32),
    Closing(u32),
    Detached,
}

struct Pending {
    request: Request,
    phase: Phase,
    result: Option<Result<Vec<u8>>>,
}

#[derive(Default)]
pub(super) struct Device {
    pending: Option<Pending>,
    tag: u32,
    irq: bool,
}

impl Device {
    pub(super) fn busy(&self) -> bool {
        self.pending.is_some()
    }

    pub(super) fn start(&mut self, request: Request) -> Result<()> {
        ensure!(!self.busy(), "shared file request already active");
        self.pending = Some(Pending {
            request,
            phase: Phase::Submit,
            result: None,
        });
        self.irq = true;
        Ok(())
    }

    pub(super) fn take_irq(&mut self) -> bool {
        std::mem::take(&mut self.irq)
    }

    pub(super) fn request(
        &mut self,
        ram: Ram<'_>,
        dirty: Option<&SharedMemory>,
        at: usize,
        max: usize,
    ) -> Result<i32> {
        let Some(pending) = self.pending.as_mut() else {
            return Ok(0);
        };
        let mut bytes = [0; REQUEST_BYTES];
        let (op, id, next) = match pending.phase {
            Phase::Submit => {
                let file = &pending.request.file;
                let name = file.name.as_bytes();
                bytes[24..24 + name.len()].copy_from_slice(name);
                let op = if let Operation::Create(size) = file.operation {
                    bytes[12..16].copy_from_slice(&0o600u32.to_le_bytes());
                    bytes[16..24].copy_from_slice(&(size as u64).to_le_bytes());
                    CREATE
                } else {
                    OPEN
                };
                (op, 0, Phase::Opening)
            }
            Phase::Check(id) => (CHECK, id, Phase::Checking(id)),
            Phase::Close(id) => (CLOSE, id, Phase::Closing(id)),
            _ => return Ok(0),
        };
        ensure!(max >= REQUEST_BYTES, "short shared file request buffer");
        self.tag = self.tag.wrapping_add(1);
        bytes[..4].copy_from_slice(&op.to_le_bytes());
        bytes[4..8].copy_from_slice(&self.tag.to_le_bytes());
        bytes[8..12].copy_from_slice(&id.to_le_bytes());
        ram.write(dirty, at, &bytes)?;
        self.irq = false;
        pending.phase = next;
        Ok(REQUEST_BYTES as i32)
    }

    pub(super) fn attach(
        &mut self,
        ram: Ram<'_>,
        id: u32,
        flags: u32,
        size: usize,
        list: usize,
        count: usize,
    ) -> Result<()> {
        // Guest ioctl exports have no named host request. Never accept
        // their IDs or retain their addresses on behalf of the caller.
        if flags & GUEST != 0 {
            return Ok(());
        }
        let pending = self.pending.as_mut().context("unsolicited shared file")?;
        ensure!(
            matches!(pending.phase, Phase::Opening),
            "unexpected shared file attach"
        );
        pending.phase = Phase::Attached(Export::parse(ram, id, flags, size, list, count)?);
        Ok(())
    }

    pub(super) fn detach(&mut self, id: u32) -> Result<()> {
        let Some(pending) = self.pending.as_mut() else {
            return Ok(());
        };
        match &pending.phase {
            Phase::Closing(expected) if id == *expected => pending.phase = Phase::Detached,
            Phase::Attached(export) if export.id == id => {
                anyhow::bail!("premature shared file detach")
            }
            Phase::Check(expected) | Phase::Checking(expected) | Phase::Close(expected)
                if *expected == id =>
            {
                anyhow::bail!("premature shared file detach")
            }
            _ => {} // Guest-owned exports are ignored, including their detach.
        }
        Ok(())
    }

    pub(super) fn reply(
        &mut self,
        ram: Ram<'_>,
        dirty: Option<&SharedMemory>,
        tag: u32,
        status: i32,
    ) -> Result<()> {
        ensure!(self.tag == tag, "incorrect shared file reply tag");
        let pending = self
            .pending
            .as_mut()
            .context("unexpected shared file reply")?;
        match &pending.phase {
            Phase::Opening if status < 0 => {
                pending.result = Some(Err(anyhow::anyhow!(
                    "Linux shared file open failed ({status})"
                )));
            }
            Phase::Attached(export) if status > 0 && export.id == status as u32 => {
                let result = export.transfer(ram, dirty, &pending.request.file.operation);
                pending.phase = if result.is_ok() {
                    Phase::Check(export.id)
                } else {
                    Phase::Close(export.id)
                };
                pending.result = Some(result);
                self.irq = true;
                return Ok(());
            }
            Phase::Checking(id) => {
                if status != 0 {
                    pending.result = Some(Err(anyhow::anyhow!(
                        "shared file mapping changed ({status})"
                    )));
                }
                pending.phase = Phase::Close(*id);
                self.irq = true;
                return Ok(());
            }
            Phase::Detached if status == 0 => {}
            _ => anyhow::bail!("invalid shared file reply ({status})"),
        }
        let mut pending = self.pending.take().context("missing shared file request")?;
        let result = pending
            .result
            .take()
            .context("missing shared file result")?;
        let _ = pending.request.reply.send(result);
        Ok(())
    }
}

#[cfg(test)]
#[path = "shm_tests.rs"]
mod tests;
