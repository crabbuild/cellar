// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn all_public_bindings_validate_against_the_actual_raft_definitions() -> Result<()> {
    for (family, entities) in FAMILIES.into_iter().flat_map(|family| {
        [DEFAULT_ENTITIES, max_entities(family)].map(|entities| (family, entities))
    }) {
        let options = options_for(family, entities)?;
        for raft in [false, true] {
            if !raft && matches!(family, "fs" | "blob" | "fetch" | "workflow") {
                // These classes are measured only on cell groups.
                assert!(application_for(family, entities, "test-token".into(), raft).is_err());
                continue;
            }
            let application = application_for(family, entities, "test-token".into(), raft)?;
            application.validate_configuration(&options)?;
            if raft {
                assert_eq!(
                    application.resolve_raft_class(class(family))?.name(),
                    class(family)
                );
            }
        }
        assert_eq!(options.do_classes, [class(family)]);
        assert_eq!(
            options
                .workflow_bindings
                .iter()
                .map(|binding| (
                    binding.environment.as_str(),
                    binding.workflow.as_str(),
                    binding.class.as_str()
                ))
                .collect::<Vec<_>>(),
            if family == "workflow" {
                vec![(WORKFLOW_BINDING, WORKFLOW_NAME, WORKFLOW_DEFINITION)]
            } else {
                vec![]
            }
        );
        assert_eq!(
            options.blob_bindings,
            if family == "blob" {
                vec![(BLOB_BINDING.to_owned(), BLOB_BUCKET.to_owned())]
            } else {
                vec![]
            }
        );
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
        assert!(cellule_logic::cell::valid_cell_scope(&binding.queue));
    }
    for consumer in &options.queue_consumers {
        assert!(cellule_logic::cell::valid_cell_scope(&consumer.queue));
        let dead = consumer
            .dead_letter_queue
            .as_ref()
            .context("dead-letter queue")?;
        assert!(cellule_logic::cell::valid_cell_scope(dead));
        assert_ne!(dead, &consumer.queue);
    }
    Ok(())
}

#[test]
fn only_unentered_binding_calls_are_definite_refusals() -> Result<()> {
    use cellule::sdk::consensus::{ClientId, CommandId};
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
    let mut seen = std::collections::BTreeSet::new();
    for family in ["cell", "fs", "blob", "fetch"] {
        assert!(ordinary(family));
        let first = identity(family, 0, false);
        assert_eq!(
            first,
            cell_namespace(class(family)).id_from_name("c0").scope()
        );
        assert_ne!(first, identity(family, 1, false));
        assert!(cellule_logic::cell::valid_cell_scope(&first));
        // Each class owns its own cells, so no two families share one.
        assert!(seen.insert(first));
    }
    assert!(!ordinary("sql") && !ordinary("kv") && !ordinary("queue"));
    Ok(())
}

#[test]
fn ordinary_classes_declare_only_their_own_store() -> Result<()> {
    let mut schemas = std::collections::BTreeSet::new();
    for family in ["cell", "fs", "blob", "fetch"] {
        let application = application_for(family, 2, "test-token".into(), true)?;
        let declared = application.resolve_raft_class(class(family))?;
        assert!(schemas.insert(declared.schema_digest()));
    }
    assert!(primitive_class("sql").is_err());
    Ok(())
}

#[test]
fn workflow_seeds_are_cells_of_the_scripts_workflow_class() -> Result<()> {
    assert_eq!(class("workflow"), cellule::deploy::workflow_class(SCRIPT));
    let first = identity("workflow", 0, false);
    assert_eq!(
        first,
        cellule::engine_api::workflow_cell_scope(SCRIPT, WORKFLOW_NAME, "seed-0")
    );
    assert!(first.starts_with(&format!("{}:", class("workflow"))));
    assert_ne!(first, identity("workflow", 1, false));
    assert!(cellule_logic::cell::valid_cell_scope(&first));
    Ok(())
}

#[test]
fn file_keys_stay_directly_under_the_root() -> Result<()> {
    assert_eq!(file_path("run.0.16.write.3")?, "/run.0.16.write.3");
    assert_eq!(file_path("readseed")?, "/readseed");
    for key in ["", ".", "..", "a/b", "/etc", "nul\0byte"] {
        assert!(file_path(key).is_err(), "admitted {key:?}");
    }
    Ok(())
}
