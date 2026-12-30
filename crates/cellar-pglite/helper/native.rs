// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! All native entry points live here. The helper process runs exactly one
//! backend on its main thread. Backend pointers never enter the host.

use anyhow::{ensure, Context, Result};
use bytes::BytesMut;
use cellar_pglite::MAX_FRAME;
use postgres_protocol::message::frontend;
use std::{
    cell::RefCell,
    ffi::{c_char, c_int, c_void, CString},
    marker::PhantomData,
    path::Path,
    ptr,
    rc::Rc,
};

unsafe extern "C" {
    fn cellar_take_growth() -> u64;

    fn cellar_flush_buffers(limit: c_int, budget_us: c_int, remaining: *mut c_int) -> c_int;
}

type Main = unsafe extern "C" fn(c_int, *mut *mut c_char) -> c_int;

#[link(name = "pglite", kind = "static", modifiers = "+whole-archive")]
#[link(name = "z")]
unsafe extern "C" {
    fn pgl_set_rw_cbs(
        read: unsafe extern "C" fn(*mut c_void, usize) -> isize,
        write: unsafe extern "C" fn(*const c_void, usize) -> isize,
    );

    fn pgl_set_system_fn(callback: unsafe extern "C" fn(*const c_char) -> isize);

    fn pgl_freopen(path: *const c_char, mode: *const c_char, stream: c_int) -> *mut c_void;

    fn pgl_setPGliteActive(active: c_int) -> c_int;

    fn pgl_native_setup();

    fn pgl_startPGlite();

    fn pgl_backend_main(argc: c_int, argv: *mut *mut c_char) -> c_int;

    fn pgl_native_call(entry: Main, argc: c_int, argv: *mut *mut c_char) -> c_int;

    fn pgl_getMyProcPort() -> *mut c_void;

    fn ProcessStartupPacket(port: *mut c_void, ssl: bool, gss: bool) -> c_int;

    fn pgl_sendConnData();

    fn pgl_pq_flush();

    fn pq_buffer_remaining_data() -> isize;

    fn pgl_native_pump() -> c_int;

    fn PostgresMainLongJmp();

    fn PostgresSendReadyForQueryIfNecessary();

    fn pgl_run_atexit_funcs();

    fn pgl_native_reset();
}

#[derive(Default)]
struct Exchange {
    input: BytesMut,
    output: BytesMut,
    overflow: bool,
}

thread_local! { static IO:RefCell<Exchange>=RefCell::default(); }

unsafe extern "C" fn read(buffer: *mut c_void, capacity: usize) -> isize {
    IO.with_borrow_mut(|io| {
        let n = capacity.min(io.input.len());
        if n != 0 {
            // SAFETY: the callback receives a distinct writable native buffer
            // with capacity bytes. Neither pointer survives this call.
            unsafe { ptr::copy_nonoverlapping(io.input.as_ptr(), buffer.cast(), n) };
            let _ = io.input.split_to(n);
        }
        n as isize
    })
}

unsafe extern "C" fn write(buffer: *const c_void, len: usize) -> isize {
    IO.with_borrow_mut(|io| {
        // Drain to ReadyForQuery even on overflow so the caller can roll back.
        if len > MAX_FRAME - io.output.len() {
            io.overflow = true;
        } else if len != 0 && !io.overflow {
            // SAFETY: PGlite owns and holds the output slice for this callback.
            let slice = unsafe { std::slice::from_raw_parts(buffer.cast(), len) };
            io.output.extend_from_slice(slice);
        }
        len as isize
    })
}

unsafe extern "C" fn deny_shell(_: *const c_char) -> isize {
    256
}

pub(super) struct Backend {
    _strings: Vec<CString>,
    _argv: Vec<*mut c_char>,
    _single_thread: PhantomData<Rc<()>>,
}

impl Backend {
    pub fn boot(binary: &Path, data: &Path) -> Result<Self> {
        let mut args = vec![
            binary.to_str().context("invalid runtime path")?,
            "--single",
            "-j",
        ];
        for setting in [
            "exit_on_error=false",
            "max_parallel_workers=0",
            "max_worker_processes=0",
            "max_parallel_workers_per_gather=0",
            "max_parallel_maintenance_workers=0",
            "wal_level=replica",
            "max_replication_slots=2",
            "max_slot_wal_keep_size=-1",
            "fsync=on",
            "synchronous_commit=on",
            "full_page_writes=on",
            // Compress full-page images before they enter the slot, archive
            // and standby stream. Recovery uses PostgreSQL's built-in decoder.
            "wal_compression=pglz",
            "shared_buffers=16MB",
            "timezone=UTC",
            "datestyle=ISO, YMD",
            "intervalstyle=postgres",
            "statement_timeout=5000",
            "lock_timeout=2000",
            "work_mem=4MB",
            "temp_file_limit=65536",
            "log_min_error_statement=panic",
            "log_statement=none",
            "client_min_messages=error",
        ] {
            args.extend(["-c", setting]);
        }
        args.extend([
            "-D",
            data.to_str().context("invalid cluster path")?,
            "postgres",
        ]);
        let strings = args
            .into_iter()
            .map(CString::new)
            .collect::<Result<Vec<_>, _>>()?;
        let mut argv: Vec<_> = strings.iter().map(|s| s.as_ptr().cast_mut()).collect();
        let argc = c_int::try_from(argv.len())?;
        argv.push(ptr::null_mut());
        let mut start = BytesMut::new();
        frontend::startup_message(
            [
                ("user", "postgres"),
                ("database", "postgres"),
                ("client_encoding", "UTF8"),
            ],
            &mut start,
        )?;
        // SAFETY: startup is called once in a private single-threaded process.
        // C strings, argv and callback functions outlive every engine call.
        unsafe {
            pgl_native_setup();
            ensure!(
                !pgl_freopen(c"/dev/null".as_ptr(), c"r".as_ptr(), 0).is_null(),
                "detach engine stdin"
            );
            // PGlite requires the original stdout stream for its standalone
            // startup banner. The host gives it a separate private pipe.
            pgl_set_rw_cbs(read, write);
            pgl_set_system_fn(deny_shell);
            pgl_setPGliteActive(1);
            let rc = pgl_native_call(pgl_backend_main, argc, argv.as_mut_ptr());
            ensure!(rc == 99, "PGlite failed to enter the command loop ({rc})");
            pgl_startPGlite();
            IO.with_borrow_mut(|io| io.input = start);
            ensure!(
                ProcessStartupPacket(pgl_getMyProcPort(), true, true) == 0,
                "PGlite rejected startup"
            );
            pgl_sendConnData();
            pgl_pq_flush();
        }
        Ok(Self {
            _strings: strings,
            _argv: argv,
            _single_thread: PhantomData,
        })
    }

    pub fn exchange(&mut self, packet: BytesMut) -> Result<BytesMut> {
        IO.with_borrow_mut(|io| {
            *io = Exchange {
                input: packet,
                ..Exchange::default()
            }
        });
        // SAFETY: exclusive access on the owner thread after startup. The
        // engine catches PostgreSQL errors inside its C pump.
        unsafe {
            while IO.with_borrow(|io| !io.input.is_empty()) || pq_buffer_remaining_data() > 0 {
                if pgl_native_pump() == 100 {
                    PostgresMainLongJmp();
                }
            }
            PostgresSendReadyForQueryIfNecessary();
            pgl_pq_flush();
        }
        let io = IO.with(|io| io.take());
        ensure!(!io.overflow, "PostgreSQL result exceeds byte limit");
        Ok(io.output)
    }

    pub fn take_growth(&mut self) -> u64 {
        // SAFETY: only the private backend thread enters this counter. It
        // exchanges a scalar between commands and keeps no Rust references.
        unsafe { cellar_take_growth() }
    }

    pub fn flush_buffers(&mut self, pages: u16, budget_us: u16) -> Result<(u16, u16)> {
        ensure!(
            (1..=32).contains(&pages) && (1..=2000).contains(&budget_us),
            "invalid PostgreSQL flushing slice"
        );
        let mut remaining = 0;
        // SAFETY: Backend is thread-bound and exclusively borrowed between
        // commands. The C shim validates the pinned PG 17.5 buffer layout,
        // catches backend errors locally and retains no Rust pointer.
        let flushed =
            unsafe { cellar_flush_buffers(pages.into(), budget_us.into(), &mut remaining) };
        ensure!(flushed >= 0, "unsafe PostgreSQL buffer state");
        Ok((flushed.try_into()?, remaining.try_into()?))
    }

    pub fn close(mut self) -> Result<()> {
        let mut terminate = BytesMut::new();
        frontend::terminate(&mut terminate);
        self.exchange(terminate)?;
        // SAFETY: command loop drained, no concurrent engine work. Ownership
        // is consumed here so no subsequent calls can refer to this backend.
        unsafe {
            pgl_setPGliteActive(0);
            pgl_run_atexit_funcs();
            pgl_native_reset();
        }
        Ok(())
    }
}
