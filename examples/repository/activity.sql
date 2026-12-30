-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

CREATE TABLE activity_events (
    sequence INTEGER PRIMARY KEY,
    command_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    result_json TEXT NOT NULL
);
