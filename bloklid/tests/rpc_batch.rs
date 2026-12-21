use blokli_light::rpc::{RpcClient, RpcError};
use mockito::Matcher;

fn header_body(id: u64, hash_byte: u8, timestamp: &str) -> String {
    format!(
        r#"{{"jsonrpc":"2.0","id":{id},"result":{{"hash":"0x{}","timestamp":"{timestamp}"}}}}"#,
        hex::encode([hash_byte; 32])
    )
}

#[tokio::test]
async fn block_headers_match_out_of_order_batch_responses_by_id() -> anyhow::Result<()> {
    let mut server = mockito::Server::new_async().await;
    let batch = server
        .mock("POST", "/")
        .match_body(Matcher::Regex(r#"(?s)^\[.*"0x10".*"0x20".*\]$"#.to_owned()))
        .with_status(200)
        .with_body(format!(
            "[{},{}]",
            header_body(2, 0x22, "0x14"),
            header_body(1, 0x11, "0xa")
        ))
        .expect(1)
        .create_async()
        .await;

    let rpc = RpcClient::new(&server.url())?;
    let headers = rpc.block_headers(&[0x10, 0x20]).await?;

    batch.assert_async().await;
    assert_eq!(headers.len(), 2);
    assert_eq!(
        (headers[0].number, headers[0].hash, headers[0].timestamp),
        (0x10, [0x11; 32], 10)
    );
    assert_eq!(
        (headers[1].number, headers[1].hash, headers[1].timestamp),
        (0x20, [0x22; 32], 20)
    );
    Ok(())
}

#[tokio::test]
async fn block_headers_report_a_missing_block() -> anyhow::Result<()> {
    let mut server = mockito::Server::new_async().await;
    server
        .mock("POST", "/")
        .with_status(200)
        .with_body(r#"[{"jsonrpc":"2.0","id":1,"result":null}]"#)
        .create_async()
        .await;

    let rpc = RpcClient::new(&server.url())?;
    assert!(matches!(rpc.block_headers(&[7]).await, Err(RpcError::BlockNotFound(7))));
    Ok(())
}

fn fee_block(id: u64, hash_byte: u8, tx_count: usize) -> String {
    let transactions = (0..tx_count)
        .map(|index| format!(r#""0x{}""#, hex::encode([u8::try_from(index).unwrap_or(0); 32])))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        r#"{{"jsonrpc":"2.0","id":{id},"result":{{"hash":"0x{}","timestamp":"0xa","baseFeePerGas":"0x7","gasUsed":"0x64","gasLimit":"0xc8","blobGasUsed":"0x5","excessBlobGas":"0x6","transactions":[{transactions}]}}}}"#,
        hex::encode([hash_byte; 32])
    )
}

#[tokio::test]
async fn block_fees_combine_headers_with_fee_history_percentiles() -> anyhow::Result<()> {
    let mut server = mockito::Server::new_async().await;
    let blocks = server
        .mock("POST", "/")
        .match_body(Matcher::Regex(r#"(?s)^\[.*"0x10".*"0x11".*\]$"#.to_owned()))
        .with_status(200)
        .with_body(format!("[{},{}]", fee_block(1, 0x11, 2), fee_block(2, 0x22, 0)))
        .expect(1)
        .create_async()
        .await;
    let history = server
        .mock("POST", "/")
        .match_body(Matcher::PartialJson(serde_json::json!({
            "method": "eth_feeHistory",
            "params": ["0x2", "0x11", [10, 25, 50, 75, 90]],
        })))
        .with_status(200)
        .with_body(
            r#"{"jsonrpc":"2.0","id":3,"result":{"oldestBlock":"0x10","baseFeePerGas":["0x7","0x7","0x7"],"gasUsedRatio":[0.5,0],"reward":[["0x1","0x2","0x3","0x4","0xffffffffffffffffff"],["0x0","0x0","0x0","0x0","0x0"]]}}"#,
        )
        .expect(1)
        .create_async()
        .await;

    let rpc = RpcClient::new(&server.url())?;
    let fees = rpc.block_fees(0x10, 0x11).await?;

    blocks.assert_async().await;
    history.assert_async().await;
    assert_eq!(fees.len(), 2);
    assert_eq!(
        (fees[0].number, fees[0].hash, fees[0].timestamp),
        (0x10, [0x11; 32], 10)
    );
    assert_eq!(
        (
            fees[0].base_fee_per_gas,
            fees[0].gas_used,
            fees[0].gas_limit,
            fees[0].tx_count
        ),
        (7, 100, 200, 2)
    );
    assert_eq!((fees[0].blob_gas_used, fees[0].excess_blob_gas), (Some(5), Some(6)));
    assert_eq!(fees[0].priority_fees, Some([1, 2, 3, 4, (1_u128 << 72) - 1]));
    assert_eq!(
        (fees[1].number, fees[1].tx_count, fees[1].priority_fees),
        (0x11, 0, Some([0; 5]))
    );
    Ok(())
}

#[tokio::test]
async fn block_fees_reject_blocks_without_a_base_fee() -> anyhow::Result<()> {
    let mut server = mockito::Server::new_async().await;
    server
        .mock("POST", "/")
        .match_body(Matcher::Regex(r"^\[".to_owned()))
        .with_status(200)
        .with_body(format!("[{}]", header_body(1, 0x11, "0xa")))
        .create_async()
        .await;
    server
        .mock("POST", "/")
        .match_body(Matcher::PartialJson(serde_json::json!({"method": "eth_feeHistory"})))
        .with_status(200)
        .with_body(
            r#"{"jsonrpc":"2.0","id":2,"result":{"oldestBlock":"0x7","reward":[["0x0","0x0","0x0","0x0","0x0"]]}}"#,
        )
        .create_async()
        .await;
    let rpc = RpcClient::new(&server.url())?;
    assert!(matches!(
        rpc.block_fees(7, 7).await,
        Err(RpcError::MissingBlockField(7))
    ));
    Ok(())
}

#[tokio::test]
async fn block_fees_leave_blob_fields_empty_when_absent() -> anyhow::Result<()> {
    let mut server = mockito::Server::new_async().await;
    let _blocks = server
        .mock("POST", "/")
        .match_body(Matcher::Regex(r#""eth_getBlockByNumber""#.to_owned()))
        .with_status(200)
        .with_body(format!(
            "[{}]",
            fee_block(1, 0x11, 1)
                .replace(r#""blobGasUsed":"0x5","#, "")
                .replace(r#""excessBlobGas":"0x6","#, "")
        ))
        .create_async()
        .await;
    let _history = server
        .mock("POST", "/")
        .match_body(Matcher::PartialJson(serde_json::json!({"method": "eth_feeHistory"})))
        .with_status(200)
        .with_body(
            r#"{"jsonrpc":"2.0","id":2,"result":{"oldestBlock":"0x10","baseFeePerGas":["0x7","0x7"],"gasUsedRatio":[0.5],"reward":[["0x1","0x2","0x3","0x4","0x5"]]}}"#,
        )
        .create_async()
        .await;

    let rpc = RpcClient::new(&server.url())?;
    let fees = rpc.block_fees(0x10, 0x10).await?;

    assert_eq!((fees[0].blob_gas_used, fees[0].excess_blob_gas), (None, None));
    assert_eq!(fees[0].priority_fees, Some([1, 2, 3, 4, 5]));
    Ok(())
}

#[tokio::test]
async fn block_fees_store_null_percentiles_for_an_empty_reward_row() -> anyhow::Result<()> {
    let mut server = mockito::Server::new_async().await;
    server
        .mock("POST", "/")
        .match_body(Matcher::Regex(r"^\[".to_owned()))
        .with_status(200)
        .with_body(format!("[{}]", fee_block(1, 0x11, 0)))
        .create_async()
        .await;
    server
        .mock("POST", "/")
        .match_body(Matcher::PartialJson(serde_json::json!({"method": "eth_feeHistory"})))
        .with_status(200)
        .with_body(r#"{"jsonrpc":"2.0","id":2,"result":{"oldestBlock":"0x7","reward":[[]]}}"#)
        .create_async()
        .await;
    let rpc = RpcClient::new(&server.url())?;
    let fees = rpc.block_fees(7, 7).await?;
    assert_eq!(fees[0].priority_fees, None);
    Ok(())
}
