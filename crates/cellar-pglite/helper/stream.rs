// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Private physical replication sender for a single pinned standby.
//! No TCP listener, client SQL, promotion or retention decisions. The
//! owner's socket lifetime bounds both this sender and the postmaster.

use anyhow::{bail, ensure, Context, Result};
use cellar_pglite::wal::{Lsn, SEGMENT_SIZE};
use std::{
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom, Write},
    os::{
        fd::AsFd,
        unix::net::{UnixListener, UnixStream},
    },
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn message(s: &mut UnixStream, tag: u8, body: &[u8]) -> Result<()> {
    s.write_all(&[tag])?;
    s.write_all(&u32::try_from(body.len() + 4)?.to_be_bytes())?;
    s.write_all(body)?;
    Ok(())
}

fn frame(s: &mut UnixStream) -> Result<Vec<u8>> {
    let mut len = [0; 4];
    s.read_exact(&mut len)?;
    let len = u32::from_be_bytes(len) as usize;
    ensure!(
        (4..=16384).contains(&len),
        "unsupported replication frame size"
    );
    let mut body = vec![0; len - 4];
    s.read_exact(&mut body)?;
    Ok(body)
}

fn frontier() -> Result<Lsn> {
    let bytes = fs::read("end")?;
    Ok(Lsn(u64::from_be_bytes(bytes.as_slice().try_into()?)))
}

fn time() -> Result<[u8; 8]> {
    let micros = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros();
    Ok((i64::try_from(micros)? - 946684800000000).to_be_bytes())
}

fn identify(s: &mut UnixStream, id: u64, timeline: u32) -> Result<()> {
    let mut fields = vec![0, 4];
    for (name, oid, size) in [
        ("systemid", 25u32, -1i16),
        ("timeline", 20, 8),
        ("xlogpos", 25, -1),
        ("dbname", 25, -1),
    ] {
        fields.extend(name.as_bytes());
        fields.extend([0; 7]);
        fields.extend(oid.to_be_bytes());
        fields.extend(size.to_be_bytes());
        fields.extend((-1i32).to_be_bytes());
        fields.extend([0, 0]);
    }
    message(s, b'T', &fields)?;
    let mut row = vec![0, 4];
    for value in [
        id.to_string(),
        timeline.to_string(),
        frontier()?.to_string(),
    ] {
        row.extend(u32::try_from(value.len())?.to_be_bytes());
        row.extend(value.as_bytes());
    }
    row.extend((-1i32).to_be_bytes());
    message(s, b'D', &row)?;
    message(s, b'C', b"IDENTIFY_SYSTEM\0")?;
    message(s, b'Z', b"I")
}

fn negotiate(s: &mut UnixStream, id: u64, timeline: u32) -> Result<Lsn> {
    // BSD sockets inherit O_NONBLOCK from the listening descriptor.
    // The framed exchange below uses blocking reads with bounded timeouts.
    s.set_nonblocking(false)?;
    s.set_write_timeout(Some(Duration::from_secs(5)))?;
    s.set_read_timeout(Some(Duration::from_secs(5)))?;
    ensure!(
        frame(s)?.starts_with(&[0, 3, 0, 0]),
        "expected protocol 3.0"
    );
    message(s, b'R', &[0; 4])?;
    message(s, b'S', b"server_version\x0017.5\0")?;
    message(s, b'S', b"client_encoding\0UTF8\0")?;
    message(s, b'Z', b"I")?;
    loop {
        let mut tag = [0];
        s.read_exact(&mut tag)?;
        ensure!(tag == *b"Q", "expected replication query");
        let request = frame(s)?;
        let query = std::str::from_utf8(&request)?.trim_end_matches(['\0', ';']);
        let words: Vec<_> = query.split_whitespace().collect();
        match words.as_slice() {
            ["IDENTIFY_SYSTEM"] => identify(s, id, timeline)?,
            ["START_REPLICATION", lsn, "TIMELINE", requested]
                if requested.parse::<u32>()? == timeline =>
            {
                let at: Lsn = lsn.parse()?;
                ensure!(at <= frontier()?, "requested WAL beyond capture");
                message(s, b'W', &[0; 3])?;
                s.set_read_timeout(Some(Duration::from_millis(10)))?;
                return Ok(at);
            }
            _ => bail!("unsupported standby request"),
        }
    }
}

struct Postmaster(Child);

impl Drop for Postmaster {
    fn drop(&mut self) {
        if self.0.try_wait().is_ok_and(|state| state.is_none()) {
            let pid = self.0.id().to_string();
            let _ = Command::new("/bin/kill").args(["-INT", &pid]).status();
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                if matches!(self.0.try_wait(), Ok(Some(_))) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn open(control: &mut UnixStream, pg: &mut Postmaster) -> Result<bool> {
    ensure!(pg.0.try_wait()?.is_none(), "standby postmaster exited");
    match control.read(&mut [0]) {
        Ok(_) => Ok(false),
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(true),
        Err(e) => Err(e.into()),
    }
}

fn pump(
    mut s: UnixStream,
    control: &mut UnixStream,
    pg: &mut Postmaster,
    id: u64,
    timeline: u32,
) -> Result<()> {
    let mut at = negotiate(&mut s, id, timeline)?;
    let mut last = Instant::now();
    let mut reply = [0; 4096];
    while open(control, pg)? {
        let end = frontier()?;
        ensure!(at <= end, "WAL stream regressed");
        if at < end {
            let offset = at.0 % SEGMENT_SIZE;

            // Match PostgreSQL 17 XLogSendPhysical. The published end is
            // a record boundary. Intermediate messages must stop on a WAL
            // page boundary so the receiver never exposes a partial record.
            // Round the absolute end, since a prior commit can end mid-page.
            const WAL_PAGE: u64 = 8192;
            let limit = (SEGMENT_SIZE - offset).min(16 * WAL_PAGE);
            let count = if end.0 - at.0 <= limit {
                end.0 - at.0
            } else {
                limit - (offset + limit) % WAL_PAGE
            };
            let mut file = File::open(Path::new("capture").join(at.filename(timeline)))?;
            file.seek(SeekFrom::Start(offset))?;
            let mut data = vec![b'w'];
            data.extend(at.0.to_be_bytes());
            data.extend(end.0.to_be_bytes());
            data.extend(time()?);
            data.resize(25 + count as usize, 0);
            file.read_exact(&mut data[25..])?;
            message(&mut s, b'd', &data)?;
            at.0 += count;
            last = Instant::now();
            continue;
        }
        if last.elapsed() >= Duration::from_secs(3) {
            let mut keepalive = vec![b'k'];
            keepalive.extend(end.0.to_be_bytes());
            keepalive.extend(time()?);
            keepalive.push(0);
            message(&mut s, b'd', &keepalive)?;
            last = Instant::now();
        }
        // Feedback cannot advance the source's retention slot.
        match s.read(&mut reply) {
            Ok(0) => break,
            Ok(_) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

pub(super) fn run(binary: &Path, id: u64, timeline: u32) -> Result<()> {
    let mut control = UnixStream::from(io::stdin().as_fd().try_clone_to_owned()?);
    control.set_nonblocking(true)?;
    let root = std::env::current_dir()?;
    let directory = root.to_str().context("non-UTF8 standby socket")?;
    ensure!(
        directory.len() <= 80
            && directory
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"/._-".contains(&c)),
        "standby needs a short, private socket path"
    );
    let listener = UnixListener::bind("feed/.s.PGSQL.5432")?;
    listener.set_nonblocking(true)?;
    let log = File::create("standby.log")?;
    let mut pg = Postmaster(Command::new(binary)
        .arg("-D").arg(root.join("data")).arg("-k").arg(root.join("sql"))
        .args(["-c","listen_addresses=","-c","hot_standby=on","-c","max_wal_senders=10",
            "-c","shared_buffers=16MB","-c","summarize_wal=on","-c","wal_recycle=off",
            "-c","wal_retrieve_retry_interval=100ms","-c",&format!("recovery_target_timeline={timeline}"),
            "-c",&format!("primary_conninfo=host={directory}/feed user=postgres port=5432 sslmode=disable")])
        .stdin(Stdio::null()).stdout(Stdio::null()).stderr(log).spawn()?);
    while open(&mut control, &mut pg)? {
        match listener.accept() {
            Ok((socket, _)) => {
                if let Err(e) = pump(socket, &mut control, &mut pg, id, timeline) {
                    eprintln!("PostgreSQL standby disconnected: {e}");
                }
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(10))
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}
