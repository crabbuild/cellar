// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One private KVM page of fixed programs. No Linux or caller memory is mapped.
use super::Loop;
use anyhow::{bail, ensure, Context as _, Result};
use kvm_bindings::{
    kvm_userspace_memory_region, kvm_vcpu_init, KVM_API_VERSION, KVM_REG_ARM64, KVM_REG_ARM_CORE,
    KVM_REG_SIZE_U64,
};
use kvm_ioctls::{Cap, Kvm, VcpuExit, VcpuFd, VmFd};

const PAGE: usize = 65536;
const CODE: u64 = 0x4000_0000;
const OUTPUT: u64 = CODE + PAGE as u64;
const STRIDE: usize = 32;

// Drop in this order, including when the guest is cancelled.
pub(super) struct Driver {
    cpu: VcpuFd,
    _vm: VmFd,
    _ram: Vec<u8>,
}

fn register(index: u64) -> u64 {
    KVM_REG_ARM64 | KVM_REG_SIZE_U64 | u64::from(KVM_REG_ARM_CORE) | (index * 2)
}

impl Driver {
    pub(super) fn open() -> Result<Self> {
        let kvm = Kvm::new().context("open /dev/kvm for ARM64 guest loops")?;
        ensure!(
            kvm.get_api_version() == KVM_API_VERSION as i32
                && kvm.check_extension(Cap::ImmediateExit),
            "incompatible KVM API or missing immediate-exit support"
        );
        // Overallocate for any Linux base page size up to 64 KiB. Populate
        // once before first execution, avoiding self-modifying guest code.
        let mut ram = vec![0u8; PAGE * 2];
        let at = ram.as_ptr().align_offset(PAGE);
        for (op, &opcode) in super::OPS.iter().enumerate() {
            for counter in [false, true] {
                let rhs = if counter { 2 } else { 3 };
                let program = [
                    opcode | (rhs << 16) | (1 << 5) | 1, // op x1, x1, x2 or x3
                    0xd100_0442,                         // sub x2, x2, #1
                    0xd100_0484,                         // sub x4, x4, #1
                    0xb5ff_ffa4,                         // cbnz x4, -12
                    0xf900_0001,                         // str x1, [x0] (MMIO result)
                ];
                let pos = at + (2 * op + usize::from(counter)) * STRIDE;
                for (offset, word) in program.iter().enumerate() {
                    ram[pos + 4 * offset..pos + 4 * offset + 4]
                        .copy_from_slice(&word.to_le_bytes());
                }
            }
        }
        let vm = kvm.create_vm()?;
        let region = kvm_userspace_memory_region {
            slot: 0,
            flags: 0,
            guest_phys_addr: CODE,
            memory_size: PAGE as u64,
            userspace_addr: ram.as_mut_ptr().wrapping_add(at) as u64,
        };
        // SAFETY: The aligned region is within the private allocation and
        // never accessed by Rust again. Both here and in Driver, CPU and VM
        // are destroyed before ram. No guest-provided code enters this slot.
        unsafe { vm.set_user_memory_region(region)? };
        let cpu = vm.create_vcpu(0)?;
        let mut target = kvm_vcpu_init::default();
        vm.get_preferred_target(&mut target)?;
        cpu.vcpu_init(&target)?;
        Ok(Self {
            cpu,
            _vm: vm,
            _ram: ram,
        })
    }

    pub(super) fn run(
        &mut self,
        body: Loop,
        initial: u64,
        count: u64,
        operand: u64,
        steps: u64,
    ) -> Result<u64> {
        ensure!(
            (1..=super::SLICE).contains(&steps) && body.op < super::OPS.len(),
            "invalid KVM block"
        );
        let slot = 2 * body.op + usize::from(body.rhs == body.counter);
        let pc = CODE + (slot * STRIDE) as u64;
        for (index, word) in [
            (0, OUTPUT),
            (1, initial),
            (2, count),
            (3, operand),
            (4, steps),
            (32, pc),
            (33, 0x3c5),
        ] {
            self.cpu.set_one_reg(register(index), &word.to_le_bytes())?;
        }
        let value = match self.cpu.run()? {
            VcpuExit::MmioWrite(OUTPUT, data) if data.len() == 8 => {
                u64::from_le_bytes(data.try_into()?)
            }
            exit => bail!("unexpected ARM KVM exit: {exit:?}"),
        };
        // Complete the pending MMIO instruction before changing registers.
        self.cpu.set_kvm_immediate_exit(1);
        let drained = matches!(self.cpu.run(),Err(e) if e.errno() == libc::EINTR);
        self.cpu.set_kvm_immediate_exit(0);
        ensure!(drained, "KVM did not complete the result write");
        Ok(value)
    }
}

#[cfg(test)]
#[test]
#[ignore = "requires a Linux ARM64 host with /dev/kvm"]
fn repeated_native_exits() -> Result<()> {
    let mut driver = Driver::open()?;
    let mut body = Loop {
        op: 0,
        acc: 1,
        counter: 2,
        rhs: 2,
    };
    assert_eq!(driver.run(body, 0, 100, 0, 100)?, 5050);
    body.rhs = 3;
    assert_eq!(driver.run(body, 7, 100, 5, 100)?, 507);
    body.op = 1;
    assert_eq!(driver.run(body, 7, 2, 10, 2)?, 7u64.wrapping_sub(20));
    Ok(())
}
