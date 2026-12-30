-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

CREATE TABLE __sys_cell_event_log (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    format INTEGER NOT NULL CHECK (format = 1),
    incarnation BLOB NOT NULL CHECK (length(incarnation) = 16)
) STRICT;

CREATE TABLE __sys_cell_event_log_records (
    sequence INTEGER PRIMARY KEY CHECK (sequence > 0),
    payload BLOB NOT NULL CHECK (length(payload) <= 4096)
) STRICT;
