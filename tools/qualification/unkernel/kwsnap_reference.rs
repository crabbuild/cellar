// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Compile in the standalone WasmKernel checkout for live snapshot exchange.
use serde_json::json;
use std::{error::Error, fs, io, path::PathBuf, sync::Arc};
use wasmkernel::{
    Command, Control, End, Exit, Machine, Options, Snapshot, SnapshotOptions, User, Vsock,
};

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args_os().skip(1);
    let kernel = PathBuf::from(args.next().ok_or("missing kernel")?);
    let before = PathBuf::from(args.next().ok_or("missing Cellule checkpoint")?);
    let after = PathBuf::from(args.next().ok_or("missing output path")?);
    let prepared = match args.next() {
        None => false,
        Some(flag) if flag == "--prepared-zstd" => true,
        Some(_) => return Err("unexpected exchange mode".into()),
    };
    let saved = Snapshot::read_file(&before).map_err(|e| format!("decode: {e:?}"))?;
    let cpus = saved.cpus();
    let options = Options {
        kernel: Some(kernel),
        restore: Some(Arc::new(saved)),
        cpus,
        jit: false,
        vsock: Some(Vsock::closed()),
        net: None,
        ..Default::default()
    };
    let vm = Machine::start(
        options,
        Control::new(),
        Box::new(io::sink()),
        Box::new(io::stderr()),
    )
    .map_err(|e| format!("restore: {e:?}"))?;

    // Read the existing process environment before creating a different
    // process. Only the live processes hold their independent UUIDs.
    let script = r#"pid=$(cat /tmp/pid)
        kill -0 "$pid"
        test "$(cat /proc/$pid/comm)" = sleep
        echo "$pid"
        tr '\000' '\n' < "/proc/$pid/environ" | sed -n 's/^VM_MARKER=//p'
        marker=$(cat /proc/sys/kernel/random/uuid)
        VM_MARKER="$marker" sleep 3600 </dev/null >/dev/null 2>&1 &
        echo $! >/tmp/pid
        cat /tmp/pid
        echo "$marker""#;
    let script = if prepared {
        r#"test "$(cat /tmp/marker)" = pristine
           echo wasmkernel >/tmp/marker"#
    } else {
        script
    };
    let result = vm.exec(
        &Command::new("/bin/sh")
            .args(["-ec", script])
            .user(User::Name("root".into())),
    );
    let result = result
        .map_err(|e| format!("execution: {e:?}"))
        .and_then(|out| {
            if !matches!(out.status, End::Exited(0)) || !out.stderr.is_empty() {
                return Err(format!("guest command failed: {:?}", out.status));
            }
            let snapshot = vm
                .snapshot(SnapshotOptions::default())
                .map_err(|e| format!("recapture: {e:?}"))?;
            Ok((out.stdout, snapshot))
        });
    let exit = vm.stop(Exit {
        code: 0,
        reason: "live checkpoint exchange complete".into(),
    });
    let (bytes, snapshot) = result?;
    if exit.code != 0 {
        return Err("failed to stop reference VM".into());
    }
    if prepared {
        snapshot.write_file_zstd(&after, 1)?;
        return Ok(());
    }
    let text = std::str::from_utf8(&bytes)?;
    let fields: Vec<_> = text.lines().collect();
    let [old, first, new, second] = fields.as_slice() else {
        return Err("unexpected guest output".into());
    };
    fs::write(after, snapshot.encode())?;
    println!(
        "{}",
        json!({
            "original":{"pid":old.parse::<u32>()?, "marker":first},
            "successor":{"pid":new.parse::<u32>()?, "marker":second}
        })
    );
    Ok(())
}
