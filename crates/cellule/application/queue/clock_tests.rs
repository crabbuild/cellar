// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::storage::{CommandDatabase, CommandInputs};

#[test]
fn queue_settlement_expiry_remains_observed_after_reopen_and_rewind() -> Result<()> {
    const INPUTS: CommandInputs = CommandInputs {
        now_unix_millis: 1000,
        random: [7; 32],
    };
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("queue-clock.sqlite");
    let mut database = CommandDatabase::open(&path, None, 16 << 20)?;
    let lease_live = |storage: &Storage, at: i64| -> Result<bool> {
        let rows = storage.system_sql(
            super::super::sql::SETTLEMENT_MEMBERS,
            &[at.into(), "batch".to_owned().into()],
        )?;
        assert_eq!(rows.len(), 1);
        assert_eq!(super::super::sql::number(&rows[0], "lease_generation")?, 3);
        Ok(super::super::sql::number(&rows[0], "lease_live")? == 1)
    };
    database.transaction(INPUTS, |tx| {
        let storage = tx.storage()?;
        super::super::provision_storage(&storage)?;
        storage.system_sql(
            "INSERT INTO __sys_queue_messages
             (id,body,content_type,size,enqueued_at,visible_at,lease_id,lease_generation,leased_until)
             VALUES ('message',X'01','bytes',1,1000,1000,'batch',3,2000)",
            &[],
        )?;
        let before_expiry = capture(&storage, 1999)?;
        assert!(lease_live(&storage, before_expiry)?);
        let expired = capture(&storage, 2000)?;
        assert!(!lease_live(&storage, expired)?);
        Ok(())
    })?;
    drop(database);

    let mut database = CommandDatabase::open(&path, None, 16 << 20)?;
    database.transaction(INPUTS, |tx| {
        let storage = tx.storage()?;
        let rewound = 1999;
        assert!(lease_live(&storage, rewound)?);
        assert!(
            !lease_live(&storage, observe(&storage, rewound)?)?,
            "a clock rewind revived an expired settlement"
        );
        assert!(!lease_live(&storage, capture(&storage, rewound)?)?);
        assert_eq!(observe(&storage, 2100)?, 2100);
        assert_eq!(observe(&storage, rewound)?, 2000);
        assert_eq!(capture(&storage, 2001)?, 2001);
        Ok(())
    })
}
