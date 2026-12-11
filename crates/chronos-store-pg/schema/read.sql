-- Chronos Dedicated Read DB (#2) schema (pre-1.0: evolve in-place and drop/recreate via reset_schema()):

CREATE TABLE IF NOT EXISTS chronos_checkpoints (
    projection_name      TEXT PRIMARY KEY,
    last_global_sequence BIGINT NOT NULL DEFAULT 0 CHECK (last_global_sequence >= 0),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Optional generic Protobuf key-value view table for quick Read DB #2 projections
-- (applications may also define their own domain-specific relational tables).
-- Tracks `last_global_sequence` per row so `PgProtoReadStore::apply_at` / `upsert_at`
-- skip duplicate event replays idempotently even across crash-recovery boundaries.
CREATE TABLE IF NOT EXISTS chronos_read_views (
    view_name            TEXT NOT NULL,
    view_key             TEXT NOT NULL,
    payload              BYTEA NOT NULL,
    last_global_sequence BIGINT NOT NULL DEFAULT 0 CHECK (last_global_sequence >= 0),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (view_name, view_key)
);
