// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use wasmtime::{Config, Engine, MemoryType};

fn memory() -> Result<SharedMemory> {
    let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
    Ok(SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?)
}

fn begin(device: &mut Device, file: Access) -> Result<oneshot::Receiver<Result<Vec<u8>>>> {
    let (reply, receiver) = oneshot::channel();
    device.start(Request { file, reply })?;
    Ok(receiver)
}

fn request(device: &mut Device, ram: Ram<'_>, op: u32, id: u32) -> Result<u32> {
    assert!(device.busy() && device.take_irq() && !device.take_irq());
    assert_eq!(
        device.request(ram, None, 128, REQUEST_BYTES)?,
        REQUEST_BYTES as i32
    );
    assert_eq!(device.request(ram, None, 128, REQUEST_BYTES)?, 0);
    let field = |at: usize| -> Result<u32> {
        let mut bytes = [0; 4];
        ram.read_into(128 + at, &mut bytes)?;
        Ok(u32::from_le_bytes(bytes))
    };
    assert_eq!((field(0)?, field(8)?), (op, id));
    field(4)
}

#[test]
fn shared_writes_check_and_release_before_acknowledging() -> Result<()> {
    let memory = memory()?;
    let flags = self::memory()?;
    let ram = Ram::from(&memory);
    let mut device = Device::default();
    let mut reply = begin(&mut device, Access::write("guest", PAGE - 2, b"test")?)?;
    assert!(begin(&mut device, Access::read("other", 0, 0)?).is_err());
    let open = request(&mut device, ram, OPEN, 0)?;
    assert_eq!(ram.read(128 + 24, 6)?, b"guest\0");
    // Physical pages run backwards and have a gap between them.
    ram.put(32, &[0, 48, 0, 0, 0, 16, 0, 0])?;
    device.attach(ram, 42, GUEST | WRITABLE, usize::MAX, usize::MAX, 9)?;
    device.detach(42)?;
    device.attach(ram, 7, WRITABLE, PAGE + 2, 32, 2)?;
    ram.put(32, &[0; 8])?;
    assert!(device.reply(ram, Some(&flags), open + 1, 7).is_err());
    assert!(device.reply(ram, Some(&flags), open, 8).is_err());
    assert_eq!(ram.read(PAGE, 2)?, [0, 0]);
    device.reply(ram, Some(&flags), open, 7)?;
    assert_eq!(ram.read(PAGE * 4 - 3, 3)?, b"\0te");
    assert_eq!(ram.read(PAGE, 3)?, b"st\0");
    assert_eq!(Ram::from(&flags).read(0, 5)?, [0, 1, 0, 1, 0]);
    let check = request(&mut device, ram, CHECK, 7)?;
    assert!(device.detach(7).is_err());
    device.reply(ram, None, check, 0)?;
    let close = request(&mut device, ram, CLOSE, 7)?;
    assert!(device.reply(ram, None, close, 0).is_err());
    assert!(reply.try_recv().is_err());
    device.detach(7)?;
    assert!(device.busy() && reply.try_recv().is_err());
    device.reply(ram, None, close, 0)?;
    assert!(reply.try_recv()??.is_empty());
    assert!(!device.busy() && !device.take_irq());
    Ok(())
}

#[test]
fn stale_mappings_and_read_only_writes_fail_after_close() -> Result<()> {
    let memory = memory()?;
    let ram = Ram::from(&memory);
    let mut device = Device::default();
    ram.put(32, &(PAGE as u32).to_le_bytes())?;
    ram.put(PAGE, b"old")?;
    for stale in [false, true] {
        let op = if stale {
            Access::read("test", 0, 3)?
        } else {
            Access::write("test", 0, b"new")?
        };
        let mut reply = begin(&mut device, op)?;
        let open = request(&mut device, ram, OPEN, 0)?;
        device.attach(ram, 123, 0, 3, 32, 1)?;
        device.reply(ram, None, open, 123)?;
        if stale {
            let check = request(&mut device, ram, CHECK, 123)?;
            device.reply(ram, None, check, 1)?;
        }
        let close = request(&mut device, ram, CLOSE, 123)?;
        device.detach(123)?;
        device.reply(ram, None, close, 0)?;
        assert!(reply.try_recv()?.is_err());
        assert_eq!(ram.read(PAGE, 3)?, b"old");
        assert!(!device.busy());
    }
    Ok(())
}

#[test]
fn shared_pages_and_copies_are_bounded_before_access() -> Result<()> {
    let memory = memory()?;
    let ram = Ram::from(&memory);
    for bad in [0, 1, PAGE, 65536, 0xfffff000] {
        ram.put(32, &(PAGE as u32).to_le_bytes())?;
        ram.put(36, &(bad as u32).to_le_bytes())?;
        assert!(Export::parse(ram, 1, WRITABLE, PAGE + 1, 32, 2).is_err());
    }
    assert!(Export::parse(ram, 1, WRITABLE, PAGE + 1, 32, 1).is_err());
    assert!(Export::parse(ram, 1, WRITABLE, MAX_FILE + 1, 32, 4097).is_err());
    assert!(Export::parse(ram, 1, WRITABLE, 1, 65535, 1).is_err());
    assert!(Export::parse(ram, 1, WRITABLE, 1, 32, usize::MAX).is_err());
    let file = Export::parse(ram, 1, WRITABLE, 3, 32, 1)?;
    assert!(file
        .transfer(ram, None, &Operation::Write(2, vec![1, 2]))
        .is_err());
    assert_eq!(ram.read(PAGE, 4)?, [0; 4]);
    assert!(Access::write("a", usize::MAX, b"x").is_err());
    assert!(Access::read("a", 1, usize::MAX).is_err());
    assert!(Access::read("a", MAX_FILE, 0).is_ok());
    Ok(())
}

#[test]
fn shared_creation_encodes_a_single_name_and_propagates_linux_failure() -> Result<()> {
    let memory = memory()?;
    let ram = Ram::from(&memory);
    let mut device = Device::default();
    let name = "n".repeat(255);
    let mut reply = begin(&mut device, Access::create(&name, MAX_FILE)?)?;
    assert!(device.request(ram, None, 128, REQUEST_BYTES - 1).is_err());
    assert!(device.request(ram, None, 65535, REQUEST_BYTES).is_err());
    let tag = request(&mut device, ram, CREATE, 0)?;
    assert_eq!(ram.read(140, 4)?, 0o600u32.to_le_bytes());
    assert_eq!(ram.read(144, 8)?, (MAX_FILE as u64).to_le_bytes());
    assert_eq!(ram.read(152, 255)?, name.as_bytes());
    assert_eq!(ram.read(407, 1)?, [0]);
    device.reply(ram, None, tag, -17)?;
    assert!(reply.try_recv()?.is_err());
    assert!(!device.busy());
    Ok(())
}
