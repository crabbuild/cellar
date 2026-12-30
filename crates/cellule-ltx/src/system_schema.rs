// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! All Cellule-owned SQLite tables, indexes and triggers use this namespace.

pub const PREFIX: &str = "__sys_";

pub fn is_system_name(name: &str) -> bool {
    name.get(..PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(PREFIX))
}
