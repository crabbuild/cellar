// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn output_is_authenticated_in_order_and_reclaimable_only_after_ack() -> Result<()> {
    let mut spool = Spool::new()?;
    spool.push(1, b"first")?;
    spool.push(2, b"second")?;
    assert_ne!(spool.frames[0].ciphertext, b"first");
    assert!(spool.read(1).is_err());
    assert_eq!(spool.read(0)?, Some((1, b"first".to_vec())));
    spool.discard_through(1);
    spool.discard_through(1);
    assert!(spool.read(0).is_err());
    assert_eq!(spool.read(1)?, Some((2, b"second".to_vec())));
    spool.frames[0].channel = 1;
    assert!(spool.read(1).is_err());
    Ok(())
}

#[test]
fn exhaustion_never_overwrites_an_unacknowledged_frame() -> Result<()> {
    let mut spool = Spool::new()?;
    let bytes = vec![42; 64 * 1024];
    for _ in 0..MAX_BYTES / (bytes.len() + 16) {
        spool.push(1, &bytes)?;
    }
    let last = spool.position;
    assert!(spool.push(2, &bytes).is_err());
    assert_eq!(spool.position, last);
    assert_eq!(spool.read(0)?, Some((1, bytes.clone())));
    spool.discard_through(1);
    spool.push(2, &bytes)?;
    assert_eq!(spool.position, last + 1);
    Ok(())
}
