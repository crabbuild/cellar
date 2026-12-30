// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn exact_limits_and_refusals_leave_other_cells_intact() -> Result<()> {
    let budget = Arc::new(Budget::new(12, 8));
    let a = budget.reserve("a", 6)?;
    let b = budget.reserve("b", 4)?;
    assert!(matches!(budget.reserve("a", 3), Err(e)
        if e.downcast_ref() == Some(&TemplateMemoryLimit::Cell)));
    assert!(matches!(budget.reserve("c", 3), Err(e)
        if e.downcast_ref() == Some(&TemplateMemoryLimit::Provider)));
    let extra = budget.reserve("a", 2)?;
    assert_eq!(budget.usage.lock().unwrap().total, 12);
    drop(a);
    let c = budget.reserve("c", 6)?;
    drop((b, c, extra));
    let usage = budget.usage.lock().unwrap();
    assert!(usage.cells.is_empty());
    assert_eq!(usage.total, 0);
    Ok(())
}

#[test]
fn simultaneous_admissions_cannot_overcommit() {
    let budget = Arc::new(Budget::new(4, 3));
    let barrier = std::sync::Barrier::new(8);
    let held = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|i| {
                let cell = if i < 4 { "a" } else { "b" };
                let barrier = &barrier;
                let budget = budget.clone();
                scope.spawn(move || {
                    barrier.wait();
                    budget.reserve(cell, 1)
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(held.iter().filter(|r| r.is_ok()).count(), 4);
    {
        let usage = budget.usage.lock().unwrap();
        assert_eq!(usage.total, 4);
        assert!(usage.cells.values().all(|&n| n <= 3));
    }
    drop(held);
    assert_eq!(budget.usage.lock().unwrap().total, 0);
}

#[test]
fn unlimited_accounting_cannot_wrap_or_retain_empty_scopes() -> Result<()> {
    let budget = Arc::new(Budget::new(usize::MAX, usize::MAX));
    let full = budget.reserve("a", usize::MAX)?;
    assert!(budget.reserve("a", 1).is_err());
    assert!(budget.reserve("b", 1).is_err());
    assert!(budget.reserve("b", 0)?.is_none());
    drop(full);
    assert!(budget.usage.lock().unwrap().cells.is_empty());
    Ok(())
}
