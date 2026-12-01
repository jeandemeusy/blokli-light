-- Block headers for blocks that contain indexed logs, so consumers can join a log to its time.
-- Filled asynchronously by the daemon: log ingestion never waits for it, so a log may briefly
-- have no matching row. Join with LEFT JOIN when that matters.

CREATE TABLE IF NOT EXISTS block (
    number    bigint      PRIMARY KEY,
    hash      bytea       NOT NULL CHECK (octet_length(hash) = 32),
    timestamp timestamptz NOT NULL
);
