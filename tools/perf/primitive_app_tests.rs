// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn all_public_bindings_validate_against_the_actual_raft_definitions() -> Result<()> {
    for (family, entities) in FAMILIES.into_iter().flat_map(|family| {
        [DEFAULT_ENTITIES, max_entities(family)].map(|entities| (family, entities))
    }) {
        let options = options_for(family, entities)?;
        for raft in [false, true] {
            let application = application_for(family, entities, "test-token".into(), raft)?;
            application.validate_configuration(&options)?;
            if raft {
                assert_eq!(
                    application.resolve_raft_class(class(family))?.name(),
                    class(family)
                );
            }
        }
        assert_eq!(
            options.sql_bindings.len(),
            if family == "sql" { entities } else { 0 }
        );
        assert_eq!(
            options.kv_bindings.len(),
            if family == "kv" { entities } else { 0 }
        );
        assert_eq!(
            options.queue_bindings.len(),
            if family == "queue" { 2 * entities } else { 0 }
        );
        assert_eq!(
            options.queue_consumers.len(),
            if family == "queue" { entities } else { 0 }
        );
    }
    assert_eq!(
        application_for("cell", 2, "test-token".into(), true)?
            .resolve_raft_class(CELL_CLASS)?
            .name(),
        CELL_CLASS
    );
    assert!(options_for("unknown", DEFAULT_ENTITIES).is_err());
    assert!(options_for("sql", 0).is_err());
    assert!(options_for("sql", MAX_ENTITIES + 1).is_err());
    assert!(options_for("queue", MAX_ENTITIES / 2 + 1).is_err());
    Ok(())
}

#[test]
fn queue_and_dead_letter_identities_pass_the_production_scope_gate() -> Result<()> {
    let options = options_for("queue", max_entities("queue"))?;
    for binding in &options.queue_bindings {
        assert!(cellar_logic::cell::valid_cell_scope(&binding.queue));
    }
    for consumer in &options.queue_consumers {
        assert!(cellar_logic::cell::valid_cell_scope(&consumer.queue));
        let dead = consumer
            .dead_letter_queue
            .as_ref()
            .context("dead-letter queue")?;
        assert!(cellar_logic::cell::valid_cell_scope(dead));
        assert_ne!(dead, &consumer.queue);
    }
    Ok(())
}

#[test]
fn only_unentered_binding_calls_are_definite_refusals() -> Result<()> {
    use cellar::sdk::consensus::{ClientId, CommandId};
    let call = |ambiguous, cause| -> Result<anyhow::Error> {
        Ok(anyhow::Error::new(CellBindingCallError {
            command: CommandId::new(ClientId::new([7; 16])?, 1)?,
            target: None,
            ambiguous,
            cause,
        }))
    };
    let overloaded = || anyhow::anyhow!("Overloaded");
    assert_eq!(outcome(&call(false, overloaded())?), "refused");
    assert_eq!(outcome(&call(true, overloaded())?), "unknown");
    // Context added by the binding helpers keeps the typed call reachable.
    assert_eq!(
        outcome(&call(false, overloaded())?.context("SQL write")),
        "refused"
    );
    assert_eq!(outcome(&anyhow::anyhow!("binding unavailable")), "unknown");
    // An ambiguous call stays unknown even if it wraps a definite refusal.
    let nested = call(true, call(false, overloaded())?)?;
    assert_eq!(outcome(&nested), "unknown");
    assert_eq!(
        outcome(&call(false, call(false, overloaded())?)?),
        "refused"
    );
    Ok(())
}

#[test]
fn ordinary_cell_identities_match_the_exported_namespace_scope() -> Result<()> {
    let first = identity("cell", 0, false);
    assert_eq!(first, cell_namespace().id_from_name("c0").scope());
    assert_ne!(first, identity("cell", 1, false));
    assert!(cellar_logic::cell::valid_cell_scope(&first));
    Ok(())
}
