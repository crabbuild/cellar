// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn output_is_authenticated_in_order_and_reclaimable_only_after_ack() -> Result<()> {
    let mut spool = Spool::new(None)?;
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
    let mut spool = Spool::new(None)?;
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

#[test]
fn exited_output_retains_capacity_until_the_final_reader_releases_it() -> Result<()> {
    let limits = super::super::CapacityLimits::new(1, 4 << 30)?;
    let slots = output_slots(Some(limits));
    let mut spool = Spool::new(slots.as_ref())?;
    spool.push(1, b"unread")?;
    spool.outcome = Outcome::Exited(0);
    let owner = Arc::new(Mutex::new(spool));
    let reader = owner.clone();
    drop(owner);
    assert!(
        matches!(Spool::new(slots.as_ref()), Err(e) if e.is::<super::super::CapacityExceeded>())
    );
    assert_eq!(reader.lock().read(0)?, Some((1, b"unread".to_vec())));
    reader.lock().discard_through(1);
    assert!(Spool::new(slots.as_ref()).is_err());
    drop(reader);
    let _reused = Spool::new(slots.as_ref())?;
    Ok(())
}
