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
