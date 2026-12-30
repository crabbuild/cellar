// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Live and final cumulative CPU time of a single supervised process.
use std::{io, mem::MaybeUninit, os::unix::process::ExitStatusExt, process::ExitStatus};

/// Only the exclusive owner of the child may call this. A returned status
/// retires the PID even if the caller subsequently rejects its output.
pub(super) fn sample(pid: libc::pid_t, blocking: bool) -> io::Result<(u64, Option<ExitStatus>)> {
    let mut status = 0;
    let mut usage = MaybeUninit::<libc::rusage>::uninit();
    let options = if blocking { 0 } else { libc::WNOHANG };
    let mut clock_error = None;
    loop {
        // SAFETY: this guard exclusively waits for its child. Both
        // out-pointers are valid and read only on a successful reap.
        let result = unsafe { libc::wait4(pid, &mut status, options, usage.as_mut_ptr()) };
        if result == 0 {
            // A child can exit between wait4 and the clock read. Retry
            // once through wait4 so a normal exit gets its final sample.
            if let Some(error) = clock_error {
                return Err(error);
            }
            match running(pid) {
                Ok(nanos) => {
                    return Ok((nanos, None));
                }
                Err(error) => {
                    clock_error = Some(error);
                    continue;
                }
            }
        }
        if result < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }

            return Err(error);
        }
        let status = ExitStatus::from_raw(status);
        if status.stopped_signal().is_some() {
            continue;
        }

        // SAFETY: wait4 returned the child PID and populated usage.
        let usage = unsafe { usage.assume_init() };
        let nanos = |t: libc::timeval| t.tv_sec as u64 * 1_000_000_000 + t.tv_usec as u64 * 1000;

        return Ok((nanos(usage.ru_utime) + nanos(usage.ru_stime), Some(status)));
    }
}

#[cfg(target_os = "linux")]
fn running(pid: libc::pid_t) -> io::Result<u64> {
    let mut clock = 0;
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: the clock and time outputs are writable for their calls.
    let rc = unsafe { libc::clock_getcpuclockid(pid, &mut clock) };
    if rc != 0 {
        return Err(io::Error::from_raw_os_error(rc));
    }
    // SAFETY: clock is initialized, and the syscall retains no pointer.
    if unsafe { libc::clock_gettime(clock, &mut time) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64)
}

#[cfg(target_os = "macos")]
#[expect(
    deprecated,
    reason = "libc exposes the Mach timebase used by proc_pid_rusage"
)]
fn running(pid: libc::pid_t) -> io::Result<u64> {
    let mut info = MaybeUninit::<libc::rusage_info_v0>::uninit();
    let mut scale = libc::mach_timebase_info { numer: 0, denom: 0 };
    // SAFETY: the flavor matches the version and size of the output buffer.
    if unsafe { libc::proc_pid_rusage(pid, libc::RUSAGE_INFO_V0, info.as_mut_ptr().cast()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: proc_pid_rusage succeeded and initialized the V0 fields.
    let info = unsafe { info.assume_init() };
    // SAFETY: scale is writable for the entire call.
    if unsafe { libc::mach_timebase_info(&mut scale) } != 0 || scale.denom == 0 {
        return Err(io::Error::other("missing worker CPU timebase"));
    }
    let ticks = u128::from(info.ri_user_time) + u128::from(info.ri_system_time);
    Ok((ticks * u128::from(scale.numer) / u128::from(scale.denom)) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::Read,
        process::{Command, Stdio},
    };

    #[test]
    fn sample_during_a_pipe_wait_then_reap_the_exact_child() -> io::Result<()> {
        // Keep stdin open until a live sample has been taken. No sleep or
        // timing assumptions about process creation or CPU scheduling.
        let mut child = Command::new("/bin/sh")
            .env_clear()
            .args(["-c", "printf x; read line; exit 7"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let pid = child.id() as libc::pid_t;
        let mut ready = [0];
        child.stdout.take().unwrap().read_exact(&mut ready)?;
        let live = sample(pid, false);
        drop(child.stdin.take());
        let (total, status) = sample(pid, true)?;
        assert_eq!(ready, *b"x");
        let (used, exit) = live?;
        assert!(used > 0 && exit.is_none());
        assert!(total > 0);
        assert_eq!(status.unwrap().code(), Some(7));
        Ok(())
    }
}
