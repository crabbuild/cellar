// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A shared cell identity can never change its physical storage format,
//! including during a rollback to a build without the optional engine.

use crate::{asyncrt, cell_runtime::CellRuntime};
use anyhow::{ensure, Result};
use object_store::{path::Path, Error, PutMode};
use std::path::PathBuf;

pub(crate) fn local_archive(runtime: &CellRuntime, cell: &str) -> PathBuf {
    runtime.data_dir.join(cell).join("postgres.archive")
}

pub(crate) fn key(prefix: &str, cell: &str) -> Path {
    Path::from(format!("{prefix}cells/{cell}/sql-engine"))
}

pub(crate) async fn validate(
    runtime: &CellRuntime,
    cell: &str,
    spec: &cellar_logic::RestoreSpec,
    pg: bool,
) -> Result<()> {
    if !cell
        .split_once(':')
        .is_some_and(|(class, _)| class == crate::deploy::SQL_CLASS)
    {
        ensure!(!pg, "PGlite must use a named SQL database");
        return Ok(());
    }
    let Some(replication) = runtime.replication.as_ref() else {
        let incompatible = if pg {
            runtime.db_path(cell, spec.epoch)
        } else {
            local_archive(runtime, cell)
        };
        let fs = asyncrt::fs();
        return asyncrt::blocking(move || match fs.metadata(&incompatible) {
            Ok(_) => anyhow::bail!("cannot change an existing SQL database engine"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        })
        .await?;
    };
    let (store, prefix) = replication.ltx().retirement_storage();
    if pg {
        // The PostgreSQL journal head *is* its engine declaration. Its
        // creation races the SQLite create on exactly the same object.
        return Ok(());
    }
    let key = key(&prefix, cell);
    let expected: &'static [u8] = b"sqlite-1";
    let marker = match store.get(&key).await {
        Ok(got) => got,
        Err(Error::NotFound { .. }) => {
            let postgres = Path::from(format!("{prefix}cells/{cell}/postgres"));
            let listing = store.list_with_delimiter(Some(&postgres)).await?;
            ensure!(
                listing.common_prefixes.is_empty() && listing.objects.is_empty(),
                "PostgreSQL history lost its engine declaration"
            );
            match store
                .put_opts(
                    &key,
                    bytes::Bytes::from_static(expected).into(),
                    PutMode::Create.into(),
                )
                .await
            {
                Ok(_) => return Ok(()),
                Err(Error::AlreadyExists { .. } | Error::Precondition { .. }) => {
                    store.get(&key).await?
                }
                Err(e) => return Err(e.into()),
            }
        }
        Err(e) => return Err(e.into()),
    };
    ensure!(
        marker.meta.size == expected.len() as u64 && marker.bytes().await?.as_ref() == expected,
        "cannot change an existing SQL database engine"
    );
    Ok(())
}
