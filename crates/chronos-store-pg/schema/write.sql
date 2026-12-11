-- Chronos Write DB schema (pre-1.0: evolve in-place and drop/recreate via reset_schema()):
-- 1. chronos_streams   : Authoritative per-aggregate head version & row-level concurrency lock
-- 2. chronos_events    : Append-only Protobuf domain events + compacted checkpoint records
-- 3. chronos_snapshots : Latest point-in-time Protobuf aggregate snapshots
-- 4. chronos_outbox      : Transactional Outbox storing CNCF CloudEvents v1.0 Protobuf messages
-- 5. chronos_inbox       : Transactional Inbox deduplicating consumed CloudEvents
-- 6. chronos_idempotency : Write-side command/event idempotency records (Protobuf AppendResult)

CREATE TABLE IF NOT EXISTS chronos_streams (
    aggregate_type  TEXT NOT NULL,
    aggregate_id    TEXT NOT NULL,
    current_version BIGINT NOT NULL DEFAULT 0 CHECK (current_version >= 0),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (aggregate_type, aggregate_id)
);

CREATE TABLE IF NOT EXISTS chronos_events (
    global_sequence   BIGSERIAL PRIMARY KEY,
    event_id          UUID NOT NULL UNIQUE,
    aggregate_type    TEXT NOT NULL,
    aggregate_id      TEXT NOT NULL,
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version > 0),
    event_type        TEXT NOT NULL,
    schema_version    INTEGER NOT NULL CHECK (schema_version >= 0),
    payload           BYTEA NOT NULL,
    is_compacted      BOOLEAN NOT NULL DEFAULT FALSE,
    occurred_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metadata          BYTEA,

    CONSTRAINT uq_chronos_events_stream_version
        UNIQUE (aggregate_type, aggregate_id, aggregate_version)
);

-- Fast aggregate replay from a snapshot version forward
CREATE INDEX IF NOT EXISTS idx_chronos_events_stream
    ON chronos_events (aggregate_type, aggregate_id, aggregate_version);

CREATE TABLE IF NOT EXISTS chronos_snapshots (
    aggregate_type TEXT NOT NULL,
    aggregate_id   TEXT NOT NULL,
    version        BIGINT NOT NULL CHECK (version >= 0),
    state_type     TEXT NOT NULL,
    payload        BYTEA NOT NULL,
    is_terminal    BOOLEAN NOT NULL DEFAULT FALSE,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (aggregate_type, aggregate_id)
);

CREATE TABLE IF NOT EXISTS chronos_outbox (
    id            BIGSERIAL PRIMARY KEY,
    message_id    UUID NOT NULL UNIQUE,
    topic         TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    event_type    TEXT NOT NULL,
    event_source  TEXT NOT NULL,
    cloudevent    BYTEA NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at  TIMESTAMPTZ
);

-- Partial index keeps pending_outbox() fast even after millions of published rows
CREATE INDEX IF NOT EXISTS idx_chronos_outbox_unpublished
    ON chronos_outbox (id)
    WHERE published_at IS NULL;

-- 5. chronos_inbox     : Idempotent consumer deduplication table (Transactional Inbox)
CREATE TABLE IF NOT EXISTS chronos_inbox (
    consumer_group TEXT NOT NULL,
    message_id     TEXT NOT NULL,
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (consumer_group, message_id)
);

-- 6. chronos_idempotency : Write-side command/event deduplication table
-- Checked and written atomically inside the same ACID transaction as chronos_events + chronos_outbox.
CREATE TABLE IF NOT EXISTS chronos_idempotency (
    aggregate_type  TEXT NOT NULL,
    aggregate_id    TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    new_version     BIGINT NOT NULL CHECK (new_version >= 0),
    payload         BYTEA NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (aggregate_type, aggregate_id, idempotency_key)
);
