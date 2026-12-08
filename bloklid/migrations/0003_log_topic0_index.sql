-- no-transaction
-- Event-type lookups (for example every KeyBinding or AnnouncementAddress log) filter on topic0
-- alone, which `idx_log_address_topic0` cannot serve because it leads with the address. This index
-- answers them directly and returns the rows in chain order, so consumers that pick the latest
-- row per key or number rows with a window function need no sort.
--
-- Built concurrently so the indexer keeps writing logs while it is created; that is why this
-- migration runs outside a transaction.

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_log_topic0_chain_order
    ON log ((substring(topics FROM 1 FOR 32)), block_number, tx_index, log_index);
