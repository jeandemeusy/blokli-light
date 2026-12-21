//! Minimal JSON-RPC client for the reads required by the raw-log indexer.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use reqwest::Client;
use serde::{
    Deserialize,
    de::{DeserializeOwned, IgnoredAny},
};
use serde_json::{Value, json};
use thiserror::Error;
use tokio::{sync::Mutex, time::sleep};
use url::Url;

use crate::{
    database::{BlockFee, BlockHeader, RawLog},
    source::format_address,
    telemetry,
};

/// Filter sent to `eth_getLogs`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogFilter {
    /// Contract addresses included by the filter.
    pub addresses: Vec<[u8; 20]>,
    /// Event signature hashes to match in topic0. `None` matches every event.
    pub events: Option<Vec<String>>,
    /// Inclusive first block.
    pub from_block: u64,
    /// Inclusive last block.
    pub to_block: u64,
}

/// Percentiles requested from `eth_feeHistory`. They map onto the fixed `priority_fee_p*` columns.
pub const FEE_PERCENTILES: [u8; 5] = [10, 25, 50, 75, 90];

/// HTTP JSON-RPC client with a learned `eth_getLogs` block-range limit.
#[derive(Clone, Debug)]
pub struct RpcClient {
    client: Client,
    url: Url,
    next_request_id: Arc<AtomicU64>,
    learned_log_range: Arc<AtomicU64>,
    request_interval: Option<Duration>,
    next_request_at: Arc<Mutex<Instant>>,
}

impl RpcClient {
    /// Creates an RPC client for an HTTP(S) endpoint.
    pub fn new(rpc_url: &str) -> Result<Self, RpcError> {
        Self::new_with_rate_limit(rpc_url, 0)
    }

    /// Creates an RPC client with an optional maximum requests-per-second rate.
    pub fn new_with_rate_limit(rpc_url: &str, max_requests_per_second: u32) -> Result<Self, RpcError> {
        let url = Url::parse(rpc_url).map_err(RpcError::InvalidUrl)?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(RpcError::UnsupportedUrlScheme(url.scheme().to_owned()));
        }

        Ok(Self {
            client: Client::new(),
            url,
            next_request_id: Arc::new(AtomicU64::new(1)),
            learned_log_range: Arc::new(AtomicU64::new(0)),
            request_interval: (max_requests_per_second > 0)
                .then(|| Duration::from_secs_f64(1.0 / f64::from(max_requests_per_second))),
            next_request_at: Arc::new(Mutex::new(Instant::now())),
        })
    }

    /// Applies the smallest provider range limit learned by this process.
    pub fn log_block_range(&self, configured_maximum: u64) -> u64 {
        let learned = self.learned_log_range.load(Ordering::Relaxed);
        if learned == 0 {
            configured_maximum
        } else {
            configured_maximum.min(learned)
        }
    }

    /// Records a provider rejection so later source batches avoid repeating it.
    pub fn note_log_range_limit(&self, rejected_range: u64) -> u64 {
        let reduced = rejected_range.div_ceil(2).max(1);
        let _ = self
            .learned_log_range
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                (current == 0 || reduced < current).then_some(reduced)
            });
        self.log_block_range(reduced)
    }

    /// Returns the current chain height without applying finality.
    pub async fn head_block(&self) -> Result<u64, RpcError> {
        let head: String = self.call("eth_blockNumber", json!([])).await?;
        parse_quantity(&head)
    }

    /// Returns the chain ID reported by the endpoint.
    pub async fn chain_id(&self) -> Result<u64, RpcError> {
        let chain_id: String = self.call("eth_chainId", json!([])).await?;
        parse_quantity(&chain_id)
    }

    /// Returns the canonical header for a block number.
    pub async fn block_header(&self, block_number: u64) -> Result<BlockHeader, RpcError> {
        let block: Option<RpcBlock> = self
            .call("eth_getBlockByNumber", json!([format_quantity(block_number), false]))
            .await?;
        block
            .ok_or(RpcError::BlockNotFound(block_number))?
            .into_header(block_number)
    }

    /// Returns the canonical headers for several block numbers using one JSON-RPC batch request.
    ///
    /// A batch counts once against the request-rate limit, which is what makes timestamp backfills
    /// affordable on providers that throttle per request.
    pub async fn block_headers(&self, block_numbers: &[u64]) -> Result<Vec<BlockHeader>, RpcError> {
        self.blocks(block_numbers)
            .await?
            .into_iter()
            .zip(block_numbers)
            .map(|(block, number)| block.into_header(*number))
            .collect()
    }

    /// Returns the fee market data for the inclusive range `low..=high`.
    ///
    /// Header fields come from one JSON-RPC batch and the priority-fee percentiles from one
    /// `eth_feeHistory` call, so the range must not exceed the provider's fee-history limit.
    pub async fn block_fees(&self, low: u64, high: u64) -> Result<Vec<BlockFee>, RpcError> {
        if low > high {
            return Err(RpcError::InvalidBlockRange {
                from_block: low,
                to_block: high,
            });
        }
        let numbers = (low..=high).collect::<Vec<_>>();
        let blocks = self.blocks(&numbers).await?;
        let rewards = self.fee_history(high, high - low + 1).await?;
        blocks
            .into_iter()
            .zip(rewards)
            .zip(numbers)
            .map(|((block, rewards), number)| block.into_fee(number, rewards))
            .collect()
    }

    /// Returns priority fees at [`FEE_PERCENTILES`] for the `count` blocks ending at `newest`.
    async fn fee_history(&self, newest: u64, count: u64) -> Result<Vec<Option<[u128; 5]>>, RpcError> {
        let history: RpcFeeHistory = self
            .call(
                "eth_feeHistory",
                json!([format_quantity(count), format_quantity(newest), FEE_PERCENTILES]),
            )
            .await?;
        let oldest = newest + 1 - count;
        if parse_quantity(&history.oldest_block)? != oldest || history.reward.len() as u64 != count {
            return Err(RpcError::InvalidFeeHistory { oldest, newest });
        }
        history
            .reward
            .iter()
            .map(|row| {
                // Some clients return no percentiles for a block without transactions.
                if row.is_empty() {
                    return Ok(None);
                }
                let values = row
                    .iter()
                    .map(|value| parse_quantity_u128(value))
                    .collect::<Result<Vec<_>, _>>()?;
                values
                    .try_into()
                    .map(Some)
                    .map_err(|_| RpcError::InvalidFeeHistory { oldest, newest })
            })
            .collect()
    }

    /// Fetches several blocks, without their transactions, using one JSON-RPC batch request.
    async fn blocks(&self, block_numbers: &[u64]) -> Result<Vec<RpcBlock>, RpcError> {
        if block_numbers.is_empty() {
            return Ok(Vec::new());
        }
        let result = async {
            self.wait_for_rate_limit().await;
            let first_id = self
                .next_request_id
                .fetch_add(block_numbers.len() as u64, Ordering::Relaxed);
            let requests = block_numbers
                .iter()
                .enumerate()
                .map(|(offset, number)| {
                    json!({
                        "jsonrpc": "2.0",
                        "id": first_id + offset as u64,
                        "method": "eth_getBlockByNumber",
                        "params": [format_quantity(*number), false],
                    })
                })
                .collect::<Vec<_>>();
            let responses = self
                .client
                .post(self.url.clone())
                .json(&requests)
                .send()
                .await?
                .error_for_status()?
                .json::<Vec<RpcBatchResponse>>()
                .await?;

            // Providers may answer a batch in any order, so match by request id.
            let mut blocks = Vec::with_capacity(block_numbers.len());
            for (offset, number) in block_numbers.iter().enumerate() {
                let id = first_id + offset as u64;
                let response = responses
                    .iter()
                    .find(|response| response.id == id)
                    .ok_or(RpcError::MissingResult)?;
                if let Some(error) = &response.error {
                    return Err(RpcError::Response {
                        code: error.code,
                        message: error.message.clone(),
                    });
                }
                blocks.push(response.result.clone().ok_or(RpcError::BlockNotFound(*number))?);
            }
            Ok(blocks)
        }
        .await;
        telemetry::record_rpc_request("eth_getBlockByNumber", result.is_ok());
        result
    }

    /// Returns whether an address has contract code at the current chain head.
    pub async fn has_code(&self, address: &[u8; 20]) -> Result<bool, RpcError> {
        let code: String = self
            .call("eth_getCode", json!([format_address(address), "latest"]))
            .await?;
        Ok(code != "0x" && code != "0x0")
    }

    /// Retrieves raw logs for one inclusive range.
    pub async fn get_logs(&self, filter: &LogFilter) -> Result<Vec<RawLog>, RpcError> {
        if filter.addresses.is_empty() {
            return Err(RpcError::EmptyAddressFilter);
        }
        if filter.from_block > filter.to_block {
            return Err(RpcError::InvalidBlockRange {
                from_block: filter.from_block,
                to_block: filter.to_block,
            });
        }

        let addresses = filter.addresses.iter().map(format_address).collect::<Vec<_>>();
        let topics = filter
            .events
            .as_ref()
            .map(|events| vec![Value::Array(events.iter().cloned().map(Value::String).collect())]);
        let filter = json!({
            "address": addresses,
            "topics": topics,
            "fromBlock": format_quantity(filter.from_block),
            "toBlock": format_quantity(filter.to_block),
        });
        let logs: Vec<RpcLog> = self.call("eth_getLogs", json!([filter])).await?;

        logs.into_iter().map(TryInto::try_into).collect()
    }

    async fn call<T: DeserializeOwned>(&self, method: &str, params: Value) -> Result<T, RpcError> {
        let result = async {
            self.wait_for_rate_limit().await;
            let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
            let response = self
                .client
                .post(self.url.clone())
                .json(&json!({
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "method": method,
                    "params": params,
                }))
                .send()
                .await?
                .error_for_status()?
                .json::<RpcResponse<T>>()
                .await?;

            if let Some(error) = response.error {
                return Err(RpcError::Response {
                    code: error.code,
                    message: error.message,
                });
            }

            response.result.ok_or(RpcError::MissingResult)
        }
        .await;
        telemetry::record_rpc_request(method, result.is_ok());
        result
    }

    async fn wait_for_rate_limit(&self) {
        let Some(interval) = self.request_interval else {
            return;
        };
        let mut next_request_at = self.next_request_at.lock().await;
        let now = Instant::now();
        if *next_request_at > now {
            sleep(*next_request_at - now).await;
        }
        *next_request_at = Instant::now() + interval;
    }
}

impl RpcError {
    /// Whether the provider rejected an `eth_getLogs` range or response size.
    pub fn is_log_range_limit(&self) -> bool {
        match self {
            Self::Response { code, message } => {
                matches!(*code, -32005 | -32016)
                    || message.to_ascii_lowercase().contains("range")
                    || message.to_ascii_lowercase().contains("too many results")
            }
            _ => false,
        }
    }
}

#[derive(Debug, Deserialize)]
struct RpcResponse<T> {
    result: Option<T>,
    error: Option<RpcResponseError>,
}

#[derive(Debug, Deserialize)]
struct RpcBatchResponse {
    id: u64,
    result: Option<RpcBlock>,
    error: Option<RpcResponseError>,
}

#[derive(Debug, Deserialize)]
struct RpcResponseError {
    code: i64,
    message: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcLog {
    address: String,
    topics: Vec<String>,
    data: String,
    transaction_index: String,
    block_number: String,
    block_hash: String,
    transaction_hash: String,
    log_index: String,
    #[serde(default)]
    removed: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcFeeHistory {
    oldest_block: String,
    #[serde(default)]
    reward: Vec<Vec<String>>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcBlock {
    hash: String,
    timestamp: String,
    base_fee_per_gas: Option<String>,
    gas_used: Option<String>,
    gas_limit: Option<String>,
    blob_gas_used: Option<String>,
    excess_blob_gas: Option<String>,
    // Only the length is needed, so the hashes are not allocated.
    #[serde(default)]
    transactions: Vec<IgnoredAny>,
}

impl RpcBlock {
    fn into_header(self, number: u64) -> Result<BlockHeader, RpcError> {
        Ok(BlockHeader {
            number,
            hash: parse_fixed_hex(&self.hash)?,
            timestamp: parse_quantity(&self.timestamp)?,
        })
    }
}

impl RpcBlock {
    fn into_fee(self, number: u64, priority_fees: Option<[u128; 5]>) -> Result<BlockFee, RpcError> {
        let required = |value: &Option<String>| value.clone().ok_or(RpcError::MissingBlockField(number));
        Ok(BlockFee {
            number,
            hash: parse_fixed_hex(&self.hash)?,
            timestamp: parse_quantity(&self.timestamp)?,
            base_fee_per_gas: parse_quantity_u128(&required(&self.base_fee_per_gas)?)?,
            gas_used: parse_quantity(&required(&self.gas_used)?)?,
            gas_limit: parse_quantity(&required(&self.gas_limit)?)?,
            tx_count: u32::try_from(self.transactions.len()).unwrap_or(u32::MAX),
            blob_gas_used: self.blob_gas_used.as_deref().map(parse_quantity).transpose()?,
            excess_blob_gas: self.excess_blob_gas.as_deref().map(parse_quantity).transpose()?,
            priority_fees,
        })
    }
}

impl TryFrom<RpcLog> for RawLog {
    type Error = RpcError;

    fn try_from(value: RpcLog) -> Result<Self, Self::Error> {
        let topics = value
            .topics
            .iter()
            .map(|topic| parse_fixed_hex::<32>(topic))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten()
            .collect();

        Ok(Self {
            tx_index: parse_quantity(&value.transaction_index)?,
            log_index: parse_quantity(&value.log_index)?,
            block_number: parse_quantity(&value.block_number)?,
            block_hash: parse_fixed_hex(&value.block_hash)?,
            transaction_hash: parse_fixed_hex(&value.transaction_hash)?,
            address: parse_fixed_hex(&value.address)?,
            topics,
            data: parse_hex(&value.data)?,
            removed: value.removed,
        })
    }
}

fn parse_quantity(quantity: &str) -> Result<u64, RpcError> {
    let Some(quantity) = quantity.strip_prefix("0x") else {
        return Err(RpcError::InvalidQuantity(quantity.to_owned()));
    };
    u64::from_str_radix(quantity, 16).map_err(|_| RpcError::InvalidQuantity(format!("0x{quantity}")))
}

fn parse_quantity_u128(quantity: &str) -> Result<u128, RpcError> {
    let Some(digits) = quantity.strip_prefix("0x") else {
        return Err(RpcError::InvalidQuantity(quantity.to_owned()));
    };
    u128::from_str_radix(digits, 16).map_err(|_| RpcError::InvalidQuantity(quantity.to_owned()))
}

fn format_quantity(value: u64) -> String {
    format!("0x{value:x}")
}

fn parse_fixed_hex<const LENGTH: usize>(value: &str) -> Result<[u8; LENGTH], RpcError> {
    let bytes = parse_hex(value)?;
    bytes.try_into().map_err(|bytes: Vec<u8>| RpcError::InvalidHexLength {
        value: value.to_owned(),
        expected: LENGTH,
        actual: bytes.len(),
    })
}

fn parse_hex(value: &str) -> Result<Vec<u8>, RpcError> {
    let Some(value) = value.strip_prefix("0x") else {
        return Err(RpcError::InvalidHex(value.to_owned()));
    };
    hex::decode(value).map_err(|_| RpcError::InvalidHex(format!("0x{value}")))
}

/// Errors produced by Ethereum JSON-RPC reads.
#[derive(Debug, Error)]
pub enum RpcError {
    /// RPC URL parsing failed.
    #[error("invalid RPC URL")]
    InvalidUrl(#[source] url::ParseError),
    /// Only HTTP(S) RPC endpoints are supported.
    #[error("unsupported RPC URL scheme: {0}")]
    UnsupportedUrlScheme(String),
    /// The transport failed.
    #[error(transparent)]
    Request(#[from] reqwest::Error),
    /// The node returned a JSON-RPC error.
    #[error("RPC error {code}: {message}")]
    Response {
        /// JSON-RPC error code.
        code: i64,
        /// JSON-RPC error message.
        message: String,
    },
    /// The node returned neither a result nor an error.
    #[error("RPC response did not contain a result")]
    MissingResult,
    /// A hexadecimal quantity was malformed or too large for u64.
    #[error("invalid RPC quantity: {0}")]
    InvalidQuantity(String),
    /// A hexadecimal byte value was malformed.
    #[error("invalid hexadecimal RPC value: {0}")]
    InvalidHex(String),
    /// A fixed-width RPC value had the wrong length.
    #[error("RPC value {value} must contain {expected} bytes, got {actual}")]
    InvalidHexLength {
        /// Value returned by the node.
        value: String,
        /// Required byte length.
        expected: usize,
        /// Actual decoded byte length.
        actual: usize,
    },
    /// Log queries require at least one address.
    #[error("log filter must contain at least one address")]
    EmptyAddressFilter,
    /// A requested range had its bounds reversed.
    #[error("invalid block range {from_block}..={to_block}")]
    InvalidBlockRange {
        /// Inclusive first block.
        from_block: u64,
        /// Inclusive last block.
        to_block: u64,
    },
    /// A block expected below the finalised head was absent.
    #[error("block {0} was not returned by the RPC")]
    BlockNotFound(u64),
    /// A block lacks a header field required for fee data, for example `baseFeePerGas` before London.
    #[error("block {0} lacks fee fields; fees.from_block must be after the London fork")]
    MissingBlockField(u64),
    /// `eth_feeHistory` answered with a different range or shape than requested.
    #[error("eth_feeHistory returned unexpected data for blocks {oldest} to {newest}")]
    InvalidFeeHistory {
        /// First requested block.
        oldest: u64,
        /// Last requested block.
        newest: u64,
    },
}

#[cfg(test)]
mod tests {
    use super::{RpcClient, RpcError, format_quantity, parse_fixed_hex, parse_quantity};

    #[test]
    fn parses_rpc_quantities() {
        assert_eq!(parse_quantity("0x2a").expect("valid quantity"), 42);
        assert_eq!(format_quantity(42), "0x2a");
    }

    #[test]
    fn rejects_non_hex_quantities() {
        assert!(matches!(parse_quantity("42"), Err(RpcError::InvalidQuantity(_))));
    }

    #[test]
    fn checks_fixed_width_rpc_values() {
        assert_eq!(
            parse_fixed_hex::<2>("0x0011").expect("valid fixed-width value"),
            [0, 17]
        );
        assert!(matches!(
            parse_fixed_hex::<2>("0x00"),
            Err(RpcError::InvalidHexLength { .. })
        ));
    }

    #[test]
    fn retains_the_smallest_provider_log_range() {
        let client = RpcClient::new("http://localhost:8545").expect("valid RPC URL");
        assert_eq!(client.log_block_range(10_000), 10_000);
        assert_eq!(client.note_log_range_limit(10_000), 5_000);
        assert_eq!(client.note_log_range_limit(8_000), 4_000);
        assert_eq!(client.log_block_range(10_000), 4_000);
        assert_eq!(client.log_block_range(2_000), 2_000);
    }
}
