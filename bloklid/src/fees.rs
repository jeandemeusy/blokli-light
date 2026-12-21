//! Opt-in collector for the per-block `block_fee` table.

use std::{convert::Infallible, time::Duration};

use tokio::time::sleep;

use crate::{
    database::Database,
    indexer::IndexerError,
    rpc::{RpcClient, RpcError},
    telemetry,
};

/// Blocks fetched per iteration: one JSON-RPC header batch and one `eth_feeHistory` call.
const FEE_BATCH_SIZE: u64 = 100;

/// Runtime policy for the fee collector.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeeConfig {
    /// First block to collect.
    pub from_block: u64,
    /// Number of unfinalised blocks kept out of the table, as for the log indexer.
    pub confirmations: u64,
    /// Delay between head polling iterations once caught up.
    pub poll_interval: Duration,
}

/// Cursor-based filler for the `block_fee` table.
///
/// Invariant: every block between the stored minimum and maximum has a row. New blocks above the
/// maximum are filled oldest first, then history below the minimum is filled newest first down to
/// `from_block`, so each batch costs the same however far the backfill has progressed. The stored
/// range is the persisted progress, so a restart continues where the collector stopped.
#[derive(Debug)]
pub struct FeeCollector {
    config: FeeConfig,
    range: Option<(u64, u64)>,
    batch_size: u64,
}

impl FeeCollector {
    /// Resumes from the stored block range.
    pub async fn seed(database: &Database, config: FeeConfig) -> Result<Self, IndexerError> {
        Ok(Self {
            config,
            range: database.block_fee_bounds().await?,
            batch_size: FEE_BATCH_SIZE,
        })
    }

    /// Stores one batch of missing blocks, or replaces rows that a reorganisation changed.
    /// Returns how many rows were written.
    ///
    /// A capped or short `eth_feeHistory` answer halves the batch size, down to one block.
    pub async fn fill_once(&mut self, database: &Database, rpc: &RpcClient) -> Result<usize, IndexerError> {
        loop {
            match self.fill_batch(database, rpc).await {
                Err(IndexerError::Rpc(RpcError::InvalidFeeHistory { .. })) if self.batch_size > 1 => {
                    self.batch_size = (self.batch_size / 2).max(1);
                    tracing::warn!(
                        batch_size = self.batch_size,
                        "eth_feeHistory answer was capped; shrinking batch"
                    );
                }
                result => return result,
            }
        }
    }

    async fn fill_batch(&mut self, database: &Database, rpc: &RpcClient) -> Result<usize, IndexerError> {
        let size = self.batch_size;
        let head = rpc.head_block().await?;
        let confirmed = head.saturating_sub(self.config.confirmations);
        let from_block = self.config.from_block;
        if confirmed < from_block {
            return Ok(0);
        }
        // Rows entirely below a raised `from_block` cannot be extended without a gap.
        if self.range.is_some_and(|(_, high)| high < from_block) {
            self.range = None;
        }

        let batch = match self.range {
            None => Some((confirmed.saturating_sub(size - 1).max(from_block), confirmed)),
            Some((_, high)) if high < confirmed => Some((high + 1, confirmed.min(high + size))),
            Some((low, _)) if low > from_block => Some((low.saturating_sub(size).max(from_block), low - 1)),
            Some(_) => None,
        };
        let written = match batch {
            Some((low, high)) => {
                let fees = rpc.block_fees(low, high).await?;
                database.store_block_fees(&fees).await?;
                let (stored_low, stored_high) = self.range.unwrap_or((low, high));
                self.range = Some((stored_low.min(low), stored_high.max(high)));
                fees.len()
            }
            None => self.replace_reorged(database, rpc, confirmed).await?,
        };
        if let Some((low, high)) = self.range {
            telemetry::record_fee_state(confirmed, low, high);
        }
        telemetry::record_fee_rows(written);
        Ok(written)
    }

    /// Re-reads the newest stored blocks and replaces the rows whose hash is no longer canonical.
    async fn replace_reorged(
        &self,
        database: &Database,
        rpc: &RpcClient,
        confirmed: u64,
    ) -> Result<usize, IndexerError> {
        let Some((low, high)) = self.range else {
            return Ok(0);
        };
        let window_low = confirmed
            .saturating_sub(self.config.confirmations.saturating_mul(2))
            .max(low);
        let window_high = confirmed.min(high);
        if window_low > window_high {
            return Ok(0);
        }
        let numbers = (window_low..=window_high).collect::<Vec<_>>();
        let canonical = rpc.block_headers(&numbers).await?;
        let stored = database.block_fee_hashes(window_low, window_high).await?;
        let changed = canonical
            .iter()
            .filter(|header| {
                stored
                    .iter()
                    .any(|(number, hash)| *number == header.number && *hash != header.hash)
            })
            .map(|header| header.number)
            .collect::<Vec<_>>();
        let (Some(&first), Some(&last)) = (changed.iter().min(), changed.iter().max()) else {
            return Ok(0);
        };
        tracing::warn!(first, last, "replacing block_fee rows from replaced block hashes");
        let fees = rpc.block_fees(first, last).await?;
        database.store_block_fees(&fees).await?;
        Ok(fees.len())
    }
}

/// Keeps the `block_fee` table filled until the process is stopped.
///
/// Failures are logged and retried with a growing delay, never returned, so the fee collector can
/// not stop log indexing.
pub async fn run(database: &Database, rpc: &RpcClient, config: FeeConfig) -> Infallible {
    let mut failures = 0_u32;
    loop {
        let result = match FeeCollector::seed(database, config).await {
            Ok(mut collector) => loop {
                match collector.fill_once(database, rpc).await {
                    Ok(0) => {
                        failures = 0;
                        sleep(config.poll_interval).await;
                    }
                    Ok(_) => failures = 0,
                    Err(error) => break error,
                }
            },
            Err(error) => error,
        };
        failures = failures.saturating_add(1);
        let delay = Duration::from_secs(2_u64.saturating_pow(failures.min(8)));
        tracing::warn!(%result, failures, ?delay, "fee collection failed; retrying");
        sleep(delay).await;
    }
}
