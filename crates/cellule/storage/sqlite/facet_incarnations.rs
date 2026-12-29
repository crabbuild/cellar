// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Which incarnation of a deleted facet name is the live one.
//!
//! No deletion can reach every row of a facet at once: a follower's journal,
//! a bundle kept for recovery and an upload under way still name its stream.
//! A successor that reused the stream would continue the same numbers in the
//! same epoch, and a recovery could not tell its rows from the deleted ones.
//! So a successor takes a stream of its own, one level below the name, and
//! this table in the parent's database says which. A parent that never
//! deleted a facet has no table, and an unlisted name keeps the stream
//! directly below its parent.

use super::*;

pub(super) const TABLE: &str = "__sys_cell_facet_incarnations";

/// The incarnation that the latest deletion of `name` recorded, if any.
pub(crate) fn current(scope: &str, name: &str) -> anyhow::Result<Option<String>> {
    use cellule_native::sql::Value;
    if !exists(scope)? {
        return Ok(None);
    }
    let rows = system_sql_read(
        scope,
        "SELECT incarnation FROM __sys_cell_facet_incarnations WHERE name=?1",
        &[Value::Text(name.into())],
    )?;
    match rows.first().and_then(|row| row.get("incarnation")) {
        None => Ok(None),
        Some(Value::Text(incarnation)) => Ok(Some(incarnation.clone())),
        Some(_) => anyhow::bail!("the incarnation of facet {name:?} is not text"),
    }
}

/// Refuse to delete a facet while its parent has a transaction open. The
/// facet's rows go at once, and a rollback would not bring them back.
pub(crate) fn ensure_no_transaction(scope: &str) -> anyhow::Result<()> {
    let committed = dbs(|databases| {
        let databases = databases.borrow();
        databases
            .get(scope)
            .map(|cell| cell.connection.is_autocommit())
    });
    anyhow::ensure!(
        committed.ok_or_else(|| anyhow::anyhow!("no db for {scope}"))?,
        "facets.delete: {scope} has an open transaction, and a rollback cannot bring a deleted \
         facet back. Call delete() after the transaction commits"
    );
    Ok(())
}

/// Give `name` a new incarnation. The caller proves this write durable before
/// it deletes a row of the old one.
///
/// The incarnation is random rather than counted: a crash can lose this write
/// and keep rows that the incarnation it named already wrote elsewhere.
pub(crate) fn replace(scope: &str, name: &str) -> anyhow::Result<()> {
    use cellule_native::sql::Value;
    ensure_no_transaction(scope)?;
    // An unfinished write cursor would hold this write's commit back.
    sync_sample(scope)?;
    if !exists(scope)? {
        system_sql_schema(
            scope,
            "CREATE TABLE IF NOT EXISTS __sys_cell_facet_incarnations(
               name TEXT PRIMARY KEY CHECK(length(CAST(name AS BLOB))<=256),
               incarnation TEXT NOT NULL CHECK(length(incarnation)=32)
             ) WITHOUT ROWID;",
        )?;
    }
    let mut incarnation = [0_u8; 16];
    rand::RngCore::fill_bytes(
        &mut crate::asyncrt::rng("facet-incarnation"),
        &mut incarnation,
    );
    system_sql(
        scope,
        "INSERT INTO __sys_cell_facet_incarnations(name,incarnation) VALUES(?1,?2)
         ON CONFLICT(name) DO UPDATE SET incarnation=excluded.incarnation",
        &[
            Value::Text(name.into()),
            Value::Text(hex::encode(incarnation)),
        ],
    )?;
    Ok(())
}

/// Drop the record of `name`, once nothing can open its subtree again.
pub(crate) fn forget(scope: &str, name: &str) -> anyhow::Result<()> {
    if exists(scope)? {
        system_sql(
            scope,
            "DELETE FROM __sys_cell_facet_incarnations WHERE name=?1",
            &[cellule_native::sql::Value::Text(name.into())],
        )?;
    }
    Ok(())
}

fn exists(scope: &str) -> anyhow::Result<bool> {
    let found = system_sql_read(
        scope,
        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1",
        &[cellule_native::sql::Value::Text(TABLE.into())],
    )?;
    Ok(!found.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cell(scope: &str, directory: &tempfile::TempDir) -> anyhow::Result<()> {
        open(
            scope,
            directory.path().join("cell.sqlite").to_str().unwrap(),
        )
    }

    #[test]
    fn a_deleted_name_gets_a_new_incarnation_that_outlives_the_connection() -> anyhow::Result<()> {
        let cells = Cells::default();
        let _installed = cells.install();
        let directory = tempfile::tempdir()?;
        let scope = "Facets:incarnations";
        cell(scope, &directory)?;
        assert_eq!(current(scope, "page")?, None);
        forget(scope, "page")?;
        assert!(!exists(scope)?, "a parent without a deletion pays nothing");
        let before = write_position(scope)?;
        replace(scope, "page")?;
        assert!(write_position(scope)? > before, "no gate would wait for it");
        let first = current(scope, "page")?.expect("an incarnation");
        assert_eq!(first.len(), 32);
        replace(scope, "page")?;
        let second = current(scope, "page")?.expect("an incarnation");
        assert_ne!(first, second);
        assert_eq!(current(scope, "other")?, None);
        // Clearing the parent's business state deletes no facet.
        delete_all_with_alarm(scope, true)?;
        assert_eq!(current(scope, "page")?.as_ref(), Some(&second));
        close(scope);
        cell(scope, &directory)?;
        assert_eq!(current(scope, "page")?, Some(second));
        forget(scope, "page")?;
        assert_eq!(current(scope, "page")?, None);
        close(scope);
        Ok(())
    }

    #[test]
    fn a_transaction_that_can_roll_back_records_no_deletion() -> anyhow::Result<()> {
        let cells = Cells::default();
        let _installed = cells.install();
        let directory = tempfile::tempdir()?;
        let scope = "Facets:open-transaction";
        cell(scope, &directory)?;
        replace(scope, "page")?;
        let kept = current(scope, "page")?;
        transaction_control(scope, "start", false, "").map_err(anyhow::Error::msg)?;
        let refused = replace(scope, "page").unwrap_err().to_string();
        assert!(refused.contains("open transaction"), "{refused}");
        transaction_control(scope, "rollback", false, "").map_err(anyhow::Error::msg)?;
        assert_eq!(current(scope, "page")?, kept);
        close(scope);
        Ok(())
    }

    /// An incarnation adds an element to the path of a facet, not a level.
    #[test]
    fn a_recreated_facet_counts_once_towards_the_depth_limit() -> anyhow::Result<()> {
        let cells = Cells::default();
        let _installed = cells.install();
        let directory = tempfile::tempdir()?;
        let root = "Facets:depth";
        cell(root, &directory)?;
        let mut parent = root.to_string();
        for depth in 1..=4 {
            let mut place = storage_identity(&parent)?.expect("the parent is open");
            assert_eq!(place.facet_depth, depth - 1);
            place.facet_path.push("page".into());
            let scope = format!("Page:{depth}");
            let path = directory.path().join(format!("{depth}.sqlite"));
            let opened = open_embedded(&scope, &place, "incarnation", &path, false);
            if depth == 4 {
                let refused = opened.unwrap_err().to_string();
                assert!(refused.contains("depth limit"), "{refused}");
                break;
            }
            opened?;
            let identity = storage_identity(&scope)?.expect("the facet is open");
            assert_eq!(identity.facet_path.len(), 2 * depth);
            parent = scope;
        }
        assert_eq!(
            embedded_facets_below(root, &["page".into(), "incarnation".into()]),
            ["Page:3", "Page:2"]
        );
        for scope in ["Page:3", "Page:2", "Page:1", root] {
            close(scope);
        }
        Ok(())
    }
}
