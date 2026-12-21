-- Fee market data for every block from the configured `[fees] from_block` to the confirmed head.
-- Filled by the optional fee collector; the table stays empty while the collector is disabled.
-- Fees are in wei. The percentiles are gas-weighted priority fees from eth_feeHistory.

CREATE TABLE IF NOT EXISTS block_fee (
    number           bigint      PRIMARY KEY,
    hash             bytea       NOT NULL CHECK (octet_length(hash) = 32),
    timestamp        timestamptz NOT NULL,
    base_fee_per_gas numeric     NOT NULL,
    gas_used         bigint      NOT NULL,
    gas_limit        bigint      NOT NULL,
    tx_count         integer     NOT NULL,
    blob_gas_used    bigint,
    excess_blob_gas  bigint,
    priority_fee_p10 numeric,
    priority_fee_p25 numeric,
    priority_fee_p50 numeric,
    priority_fee_p75 numeric,
    priority_fee_p90 numeric
);
