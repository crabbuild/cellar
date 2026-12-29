// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Extra restrictions inside the Linux namespace launcher. Install after
//! exec and before reading any guest bytes or creating runtime threads.
use anyhow::{ensure, Result};
use std::{io, mem::offset_of};

#[cfg(target_arch = "x86_64")]
const ARCH: u32 = 0xc000_003e;
#[cfg(target_arch = "aarch64")]
const ARCH: u32 = 0xc000_00b7;

fn filter() -> Vec<libc::sock_filter> {
    use libc::*;
    let op = |code: u32, jt, jf, k| sock_filter {
        code: code as u16,
        jt,
        jf,
        k,
    };
    let load = |offset| op(BPF_LD | BPF_W | BPF_ABS, 0, 0, offset as u32);
    let eq = |value, yes, no| op(BPF_JMP | BPF_JEQ | BPF_K, yes, no, value);
    let ret = |action| op(BPF_RET | BPF_K, 0, 0, action);
    let denied = SECCOMP_RET_ERRNO | EPERM as u32;
    let mut code = vec![
        load(offset_of!(seccomp_data, arch)),
        eq(ARCH, 1, 0),
        ret(SECCOMP_RET_KILL_PROCESS),
        load(offset_of!(seccomp_data, nr)),
        // Reject non-native ABI syscall numbers.
        op(BPF_JMP | BPF_JSET | BPF_K, 0, 1, 0x4000_0000),
        ret(denied),
        // libc can use clone for threads when clone3 is unavailable.
        eq(SYS_clone3 as u32, 0, 1),
        ret(SECCOMP_RET_ERRNO | ENOSYS as u32),
        eq(SYS_clone as u32, 0, 4),
        load(offset_of!(seccomp_data, args)),
        op(BPF_JMP | BPF_JSET | BPF_K, 1, 0, CLONE_THREAD as u32),
        ret(denied),
        ret(SECCOMP_RET_ALLOW),
    ];
    for number in [
        SYS_execve,
        SYS_execveat,
        SYS_setns,
        SYS_unshare,
        SYS_mount,
        SYS_umount2,
        SYS_pivot_root,
        SYS_ptrace,
        SYS_process_vm_readv,
        SYS_process_vm_writev,
        SYS_bpf,
        SYS_perf_event_open,
        SYS_keyctl,
        SYS_io_uring_setup,
        SYS_getsid,
        #[cfg(target_arch = "x86_64")]
        SYS_fork,
        #[cfg(target_arch = "x86_64")]
        SYS_vfork,
    ] {
        code.push(eq(number as u32, 0, 1));
        code.push(ret(denied));
    }
    code.push(ret(SECCOMP_RET_ALLOW));
    code
}

#[allow(clippy::disallowed_methods)] // Single-threaded companion startup.
pub(super) fn confine() -> Result<()> {
    let status = std::fs::read_to_string("/proc/self/status")?;
    ensure!(
        status.lines().any(|s| s.split_once(':').is_some_and(
            |(key, value)| key == "CapEff" && u64::from_str_radix(value.trim(), 16) == Ok(0)
        )),
        "unexpected capabilities"
    );
    ensure!(std::fs::read_link("/proc/self/exe")? == std::path::Path::new("/worker"));
    let mut ops = filter();
    let program = libc::sock_fprog {
        len: ops.len().try_into()?,
        filter: ops.as_mut_ptr(),
    };
    let files = libc::rlimit {
        rlim_cur: 512,
        rlim_max: 512,
    };
    // SAFETY: all pointers refer to initialized, live objects. The kernel
    // copies the filter program on installation. These operations affect
    // only this fresh process and the threads it subsequently creates.
    if unsafe {
        libc::setrlimit(libc::RLIMIT_NOFILE, &files) != 0
            || libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) != 0
            || libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0
            || libc::prctl(
                libc::PR_SET_SECCOMP,
                libc::SECCOMP_MODE_FILTER,
                &program,
                0,
                0,
            ) != 0
    } {
        return Err(io::Error::last_os_error().into());
    }
    // SAFETY: getsid(0) queries this process and accepts no pointers.
    ensure!(
        unsafe { libc::getsid(0) } == -1
            && io::Error::last_os_error().raw_os_error() == Some(libc::EPERM),
        "worker syscall policy was not installed"
    );
    Ok(())
}
