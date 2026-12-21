use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use blokli_light::{
    database::{BlockFee, BlockHeader, Database, NewSource, RawLog, SourceKind},
    fees::{self, FeeCollector, FeeConfig},
    indexer::{BlockHeaderFiller, IndexerConfig, run_once},
    rpc::RpcClient,
};
use mockito::Matcher;
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use url::Url;

fn test_database_url() -> Option<String> {
    std::env::var("BLOKLI_LIGHT_TEST_DATABASE_URL").ok()
}

fn sample_log(block_hash: [u8; 32]) -> RawLog {
    RawLog {
        tx_index: 2,
        log_index: 3,
        block_number: 100,
        block_hash,
        transaction_hash: [4; 32],
        address: [5; 20],
        topics: vec![6; 32],
        data: vec![7, 8, 9],
        removed: false,
    }
}

#[tokio::test]
#[ignore = "requires BLOKLI_LIGHT_TEST_DATABASE_URL; run `just test-postgres`"]
async fn postgres_storage_origin_and_reader_contract() -> anyhow::Result<()> {
    let database_url = test_database_url().ok_or_else(|| anyhow::anyhow!("test database URL is missing"))?;
    let database = Database::connect(&database_url).await?;
    database.migrate().await?;
    let admin = PgPoolOptions::new().connect(&database_url).await?;
    for table in ["log_topic_info", "log", "source", "block"] {
        let statement = format!("TRUNCATE TABLE {table} RESTART IDENTITY CASCADE");
        sqlx::query(sqlx::AssertSqlSafe(statement)).execute(&admin).await?;
    }

    let log = sample_log([1; 32]);
    database.store_logs(&[log.clone(), log]).await?;
    assert_eq!(database.log_count().await?, 1);

    database.store_logs(&[sample_log([2; 32])]).await?;
    assert_eq!(database.log_count().await?, 1);
    let stored_hash: Vec<u8> =
        sqlx::query_scalar("SELECT block_hash FROM log WHERE block_number = 100 AND tx_index = 2 AND log_index = 3")
            .fetch_one(&admin)
            .await?;
    assert_eq!(stored_hash, vec![2; 32]);

    let mut builtin = NewSource {
        name: "test-builtin".to_owned(),
        address: [9; 20],
        kind: SourceKind::Builtin,
        from_block: 10,
        events: Some(vec![format!("0x{}", hex::encode([10; 32]))]),
    };
    database.upsert_source(&builtin).await?;
    database.ensure_logs_origin().await?;
    builtin.events = Some(vec![format!("0x{}", hex::encode([11; 32]))]);
    database.upsert_source(&builtin).await?;
    database.ensure_logs_origin().await?;
    let topic_count: i64 = sqlx::query_scalar("SELECT count(*) FROM log_topic_info WHERE address = $1")
        .bind(builtin.address.as_slice())
        .fetch_one(&admin)
        .await?;
    assert_eq!(topic_count, 2);

    database
        .upsert_config_source(&NewSource {
            name: "new-configured-contract".to_owned(),
            address: [10; 20],
            kind: SourceKind::Builtin,
            from_block: 10,
            events: None,
        })
        .await?;
    database.ensure_logs_origin().await?;

    let custom = NewSource {
        name: "custom-vault".to_owned(),
        address: [12; 20],
        kind: SourceKind::Custom,
        from_block: 20,
        events: Some(vec![format!("0x{}", hex::encode([13; 32]))]),
    };
    database.upsert_source(&custom).await?;
    database.store_source_batch("custom-vault", 25, &[]).await?;
    let widened = database
        .widen_source("custom-vault", &[format!("0x{}", hex::encode([14; 32]))])
        .await?;
    assert_eq!(widened.indexed_to, 19);
    assert_eq!(widened.events.as_ref().map(Vec::len), Some(2));
    database.disable_source("custom-vault").await?;
    let custom = database
        .list_sources()
        .await?
        .into_iter()
        .find(|source| source.name == "custom-vault")
        .ok_or_else(|| anyhow::anyhow!("custom source disappeared"))?;
    assert!(!custom.enabled);
    assert_eq!(database.log_count().await?, 1);

    let configured = NewSource {
        name: "configured-vault".to_owned(),
        address: [15; 20],
        kind: SourceKind::Custom,
        from_block: 30,
        events: None,
    };
    database.upsert_config_source(&configured).await?;
    assert_eq!(
        database
            .disable_removed_config_sources(&["new-configured-contract".to_owned()])
            .await?,
        1
    );
    let sources = database.list_sources().await?;
    let configured = sources
        .iter()
        .find(|source| source.name == "configured-vault")
        .ok_or_else(|| anyhow::anyhow!("configured source disappeared"))?;
    assert!(!configured.enabled);
    let kept = sources
        .iter()
        .find(|source| source.name == "new-configured-contract")
        .ok_or_else(|| anyhow::anyhow!("kept configured source disappeared"))?;
    assert!(kept.enabled);

    let reader_user = "blokli_reader_test";
    let reader_password = "reader-test-password";
    database.provision_reader(reader_user, reader_password).await?;
    let mut reader_url = Url::parse(&database_url)?;
    reader_url
        .set_username(reader_user)
        .map_err(|()| anyhow::anyhow!("invalid reader username"))?;
    reader_url
        .set_password(Some(reader_password))
        .map_err(|()| anyhow::anyhow!("invalid reader password"))?;
    let reader = PgPoolOptions::new().connect(reader_url.as_str()).await?;

    for table in ["log", "source", "chain_info"] {
        let query = format!("SELECT count(*) FROM {table}");
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(query))
            .fetch_one(&reader)
            .await?;
    }
    assert!(
        sqlx::query("INSERT INTO chain_info (id) VALUES (2)")
            .execute(&reader)
            .await
            .is_err()
    );
    assert!(sqlx::query("DELETE FROM log").execute(&reader).await.is_err());
    assert!(
        sqlx::query("CREATE TABLE reader_must_not_create (id bigint)")
            .execute(&reader)
            .await
            .is_err()
    );
    sqlx::query("SET default_transaction_read_only = off")
        .execute(&reader)
        .await?;
    assert!(
        sqlx::query("INSERT INTO chain_info (id) VALUES (2)")
            .execute(&reader)
            .await
            .is_err()
    );

    Ok(())
}

#[tokio::test]
#[ignore = "requires BLOKLI_LIGHT_TEST_DATABASE_URL; run `just test-postgres`"]
async fn indexer_resumes_with_finality_and_reconciles_reorgs() -> anyhow::Result<()> {
    let database_url = test_database_url().ok_or_else(|| anyhow::anyhow!("test database URL is missing"))?;
    let database = Database::connect(&database_url).await?;
    database.migrate().await?;
    let admin = PgPoolOptions::new().connect(&database_url).await?;
    for table in ["log_topic_info", "log", "source", "block"] {
        let statement = format!("TRUNCATE TABLE {table} RESTART IDENTITY CASCADE");
        sqlx::query(sqlx::AssertSqlSafe(statement)).execute(&admin).await?;
    }
    sqlx::query(
        "UPDATE chain_info SET last_indexed_block = 0, last_indexed_tx_index = NULL, last_indexed_log_index = NULL, \
         head_block = NULL",
    )
    .execute(&admin)
    .await?;
    let source = NewSource {
        name: "indexer-test".to_owned(),
        address: [5; 20],
        kind: SourceKind::Builtin,
        from_block: 0,
        events: None,
    };
    database.upsert_source(&source).await?;
    database.store_source_batch("indexer-test", 2, &[]).await?;
    database
        .upsert_source(&NewSource {
            name: "custom-backfill".to_owned(),
            address: [7; 20],
            kind: SourceKind::Custom,
            from_block: 0,
            events: None,
        })
        .await?;
    let disappeared = RawLog {
        tx_index: 1,
        log_index: 1,
        block_number: 4,
        block_hash: [1; 32],
        transaction_hash: [2; 32],
        address: [5; 20],
        topics: vec![3; 32],
        data: vec![],
        removed: false,
    };
    database.store_logs(&[disappeared]).await?;

    let mut server = mockito::Server::new_async().await;
    let head = server
        .mock("POST", "/")
        .match_body(Matcher::PartialJson(json!({"method": "eth_blockNumber"})))
        .with_status(200)
        .with_body(r#"{"jsonrpc":"2.0","id":1,"result":"0x6"}"#)
        .create_async()
        .await;
    let block_hash = format!("0x{}", hex::encode([8; 32]));
    let blocks = server
        .mock("POST", "/")
        .match_body(Matcher::PartialJson(json!({"method": "eth_getBlockByNumber"})))
        .with_status(200)
        .with_body(format!(
            r#"{{"jsonrpc":"2.0","id":1,"result":{{"hash":"{block_hash}","timestamp":"0x64"}}}}"#
        ))
        .expect(5)
        .create_async()
        .await;
    let logs = server
        .mock("POST", "/")
        .match_body(Matcher::Regex(
            r#"(?s)"method":"eth_getLogs".*"fromBlock":"0x3".*"toBlock":"0x4""#.to_owned(),
        ))
        .with_status(200)
        .with_body(format!(
            r#"{{"jsonrpc":"2.0","id":1,"result":[{{"address":"0x{}","topics":["0x{}"],"data":"0x","transactionIndex":"0x2","blockNumber":"0x4","blockHash":"{}","transactionHash":"0x{}","logIndex":"0x2","removed":true}}]}}"#,
            hex::encode([5; 20]),
            hex::encode([4; 32]),
            block_hash,
            hex::encode([6; 32]),
        ))
        .create_async()
        .await;
    let custom_logs = server
        .mock("POST", "/")
        .match_body(Matcher::Regex(
            r#"(?s)"method":"eth_getLogs".*"fromBlock":"0x0".*"toBlock":"0x4""#.to_owned(),
        ))
        .with_status(200)
        .with_body(r#"{"jsonrpc":"2.0","id":1,"result":[]}"#)
        .create_async()
        .await;
    let no_code = server
        .mock("POST", "/")
        .match_body(Matcher::PartialJson(json!({"method": "eth_getCode"})))
        .with_status(200)
        .with_body(r#"{"jsonrpc":"2.0","id":1,"result":"0x"}"#)
        .create_async()
        .await;

    let rpc = RpcClient::new(&server.url())?;
    assert!(!rpc.has_code(&[7; 20]).await?);
    run_once(
        &database,
        &rpc,
        IndexerConfig {
            confirmations: 2,
            max_block_range: 100,
            poll_interval: Duration::from_millis(1),
            source_poll_interval: Duration::from_millis(1),
            backfill_concurrency: 1,
        },
    )
    .await?;

    head.assert_async().await;
    blocks.assert_async().await;
    logs.assert_async().await;
    custom_logs.assert_async().await;
    no_code.assert_async().await;
    let chain = database.chain_info().await?;
    assert_eq!(chain.last_indexed_block, 4);
    assert_eq!(chain.head_block, Some(6));
    let source = database
        .list_sources()
        .await?
        .into_iter()
        .find(|source| source.name == "indexer-test")
        .ok_or_else(|| anyhow::anyhow!("indexer source disappeared"))?;
    assert_eq!(source.indexed_to, 4);
    let custom = database
        .list_sources()
        .await?
        .into_iter()
        .find(|source| source.name == "custom-backfill")
        .ok_or_else(|| anyhow::anyhow!("custom backfill source disappeared"))?;
    assert_eq!(custom.indexed_to, 4);
    let removed: i64 = sqlx::query_scalar("SELECT count(*) FROM log WHERE removed")
        .fetch_one(&admin)
        .await?;
    assert_eq!(removed, 2);
    // Reconciliation only refreshes existing rows, so it never creates gaps in the filled range.
    let stored_blocks: i64 = sqlx::query_scalar("SELECT count(*) FROM block")
        .fetch_one(&admin)
        .await?;
    assert_eq!(stored_blocks, 0);

    Ok(())
}

#[tokio::test]
#[ignore = "requires BLOKLI_LIGHT_TEST_DATABASE_URL; run `just test-postgres`"]
async fn block_headers_fill_forwards_then_backwards_and_survive_restarts() -> anyhow::Result<()> {
    let database_url = test_database_url().ok_or_else(|| anyhow::anyhow!("test database URL is missing"))?;
    let database = Database::connect(&database_url).await?;
    database.migrate().await?;
    let admin = PgPoolOptions::new().connect(&database_url).await?;
    for table in ["log_topic_info", "log", "source", "block"] {
        let statement = format!("TRUNCATE TABLE {table} RESTART IDENTITY CASCADE");
        sqlx::query(sqlx::AssertSqlSafe(statement)).execute(&admin).await?;
    }
    let mut next_log_index = 0;
    for block_number in [10, 20, 20, 30, 40] {
        let mut log = sample_log([1; 32]);
        log.block_number = block_number;
        log.log_index = next_log_index;
        next_log_index += 1;
        database.store_logs(&[log]).await?;
    }

    // Answers every batch request with hash [1; 32] and a timestamp of ten seconds per block.
    let mut server = mockito::Server::new_async().await;
    server
        .mock("POST", "/")
        .with_status(200)
        .with_body_from_request(|request| {
            let body: serde_json::Value = serde_json::from_slice(request.body().expect("request body")).expect("json");
            let responses = body
                .as_array()
                .expect("batch request")
                .iter()
                .map(|call| {
                    let number = u64::from_str_radix(
                        call["params"][0].as_str().expect("quantity").trim_start_matches("0x"),
                        16,
                    )
                    .expect("hex quantity");
                    json!({"jsonrpc": "2.0", "id": call["id"], "result": {
                        "hash": format!("0x{}", hex::encode([1; 32])),
                        "timestamp": format!("0x{:x}", number * 10),
                    }})
                })
                .collect::<Vec<_>>();
            serde_json::to_vec(&responses).expect("response")
        })
        .create_async()
        .await;
    let rpc = RpcClient::new(&server.url())?;
    let timestamp = |number: i64| {
        let admin = admin.clone();
        async move {
            sqlx::query_scalar::<_, i64>("SELECT extract(epoch FROM timestamp)::bigint FROM block WHERE number = $1")
                .bind(number)
                .fetch_optional(&admin)
                .await
        }
    };

    // An empty table starts with the newest blocks. A batch of two covers blocks 40 and 30.
    let mut filler = BlockHeaderFiller::seed(&database).await?;
    assert_eq!(filler.fill_once(&database, &rpc, 2).await?, 2);
    assert_eq!(database.block_bounds().await?, Some((30, 40)));
    assert_eq!(timestamp(40).await?, Some(400));

    // A restart resumes from the stored range and goes on below it.
    let mut filler = BlockHeaderFiller::seed(&database).await?;
    assert_eq!(filler.fill_once(&database, &rpc, 2).await?, 2);
    assert_eq!(database.block_bounds().await?, Some((10, 40)));
    assert_eq!(database.log_blocks_below(10, 10).await?, Vec::<u64>::new());

    // New logs above the range are filled before any history.
    let mut late = sample_log([1; 32]);
    late.block_number = 50;
    late.log_index = next_log_index;
    database.store_logs(&[late]).await?;
    assert_eq!(filler.fill_once(&database, &rpc, 2).await?, 1);
    assert_eq!(timestamp(50).await?, Some(500));

    // A log that a backfill inserts inside the filled range is caught by the sweep.
    let mut hole = sample_log([1; 32]);
    hole.block_number = 25;
    hole.log_index = next_log_index + 1;
    database.store_logs(&[hole]).await?;
    assert_eq!(timestamp(25).await?, None);
    assert_eq!(filler.fill_once(&database, &rpc, 2).await?, 1);
    assert_eq!(timestamp(25).await?, Some(250));
    assert_eq!(filler.fill_once(&database, &rpc, 2).await?, 0);

    // Reconciliation refreshes a stored block whose hash changed, and adds no rows.
    let replacement = BlockHeader {
        number: 50,
        hash: [9; 32],
        timestamp: 5,
    };
    assert_eq!(database.refresh_blocks(&[replacement]).await?, 1);
    assert_eq!(timestamp(50).await?, Some(5));
    assert_eq!(
        database
            .refresh_blocks(&[BlockHeader {
                number: 60,
                hash: [9; 32],
                timestamp: 6
            }])
            .await?,
        0
    );
    assert_eq!(timestamp(60).await?, None);

    Ok(())
}

#[tokio::test]
#[ignore = "requires BLOKLI_LIGHT_TEST_DATABASE_URL; run `just test-postgres`"]
async fn migrations_create_the_topic0_chain_order_index() -> anyhow::Result<()> {
    let database_url = test_database_url().ok_or_else(|| anyhow::anyhow!("test database URL is missing"))?;
    let database = Database::connect(&database_url).await?;
    database.migrate().await?;

    let admin = PgPoolOptions::new().connect(&database_url).await?;
    let definition: String = sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes WHERE tablename = 'log' AND indexname = 'idx_log_topic0_chain_order'",
    )
    .fetch_one(&admin)
    .await?;
    assert!(definition.contains("block_number, tx_index, log_index"));
    Ok(())
}

fn sample_fee(number: u64, hash_byte: u8) -> BlockFee {
    BlockFee {
        number,
        hash: [hash_byte; 32],
        timestamp: number * 5,
        base_fee_per_gas: 7,
        gas_used: 1_000,
        gas_limit: 2_000,
        tx_count: 3,
        blob_gas_used: None,
        excess_blob_gas: None,
        priority_fees: Some([1, 2, 3, 4, u128::from(u64::MAX) * 10]),
    }
}

#[tokio::test]
#[ignore = "requires BLOKLI_LIGHT_TEST_DATABASE_URL; run `just test-postgres`"]
async fn block_fees_are_replaced_on_reorg_and_readable_by_the_reader_role() -> anyhow::Result<()> {
    let database_url = test_database_url().ok_or_else(|| anyhow::anyhow!("test database URL is missing"))?;
    let database = Database::connect(&database_url).await?;
    database.migrate().await?;
    let admin = PgPoolOptions::new().connect(&database_url).await?;
    sqlx::query("TRUNCATE TABLE block_fee").execute(&admin).await?;

    assert_eq!(database.block_fee_bounds().await?, None);
    database
        .store_block_fees(&[sample_fee(10, 1), sample_fee(11, 1), sample_fee(12, 1)])
        .await?;
    assert_eq!(database.block_fee_bounds().await?, Some((10, 12)));
    assert_eq!(
        database.block_fee_hashes(11, 12).await?,
        vec![(11, [1; 32]), (12, [1; 32])]
    );

    // The same hash is left alone, a different hash replaces the whole row.
    let mut changed = sample_fee(11, 9);
    changed.base_fee_per_gas = 99;
    changed.priority_fees = None;
    let mut unchanged = sample_fee(12, 1);
    unchanged.base_fee_per_gas = 99;
    database.store_block_fees(&[changed, unchanged]).await?;
    let rows: Vec<(i64, Vec<u8>, String, Option<String>)> = sqlx::query_as(
        "SELECT number, hash, base_fee_per_gas::text, priority_fee_p90::text FROM block_fee WHERE number >= 11 ORDER \
         BY number",
    )
    .fetch_all(&admin)
    .await?;
    assert_eq!(rows[0], (11, vec![9; 32], "99".to_owned(), None));
    assert_eq!(
        rows[1],
        (
            12,
            vec![1; 32],
            "7".to_owned(),
            Some("184467440737095516150".to_owned())
        )
    );

    let reader_user = "blokli_reader_fee_test";
    let reader_password = "reader-test-password";
    database.provision_reader(reader_user, reader_password).await?;
    let mut reader_url = Url::parse(&database_url)?;
    reader_url
        .set_username(reader_user)
        .map_err(|()| anyhow::anyhow!("invalid reader username"))?;
    reader_url
        .set_password(Some(reader_password))
        .map_err(|()| anyhow::anyhow!("invalid reader password"))?;
    let reader = PgPoolOptions::new().connect(reader_url.as_str()).await?;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM block_fee")
        .fetch_one(&reader)
        .await?;
    assert_eq!(count, 3);
    assert!(sqlx::query("DELETE FROM block_fee").execute(&reader).await.is_err());
    sqlx::query("SET default_transaction_read_only = off")
        .execute(&reader)
        .await?;
    assert!(sqlx::query("DELETE FROM block_fee").execute(&reader).await.is_err());
    Ok(())
}

#[tokio::test]
#[ignore = "requires BLOKLI_LIGHT_TEST_DATABASE_URL; run `just test-postgres`"]
async fn fee_collector_follows_then_backfills_resumes_and_replaces_reorgs() -> anyhow::Result<()> {
    let database_url = test_database_url().ok_or_else(|| anyhow::anyhow!("test database URL is missing"))?;
    let database = Database::connect(&database_url).await?;
    database.migrate().await?;
    let admin = PgPoolOptions::new().connect(&database_url).await?;
    sqlx::query("TRUNCATE TABLE block_fee").execute(&admin).await?;

    // A chain whose head and block hashes the test controls. Block hashes are `[salt; 32]`.
    let head = Arc::new(AtomicU64::new(1_000));
    let salt = Arc::new(AtomicU64::new(1));
    let fee_history_calls = Arc::new(AtomicU64::new(0));
    let mut server = mockito::Server::new_async().await;
    {
        let (head, salt, fee_history_calls) = (head.clone(), salt.clone(), fee_history_calls.clone());
        server
            .mock("POST", "/")
            .with_status(200)
            .with_body_from_request(move |request| {
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().expect("request body")).expect("json");
                let quantity = |value: &serde_json::Value| {
                    u64::from_str_radix(value.as_str().expect("quantity").trim_start_matches("0x"), 16).expect("hex")
                };
                let response = if let Some(calls) = body.as_array() {
                    serde_json::Value::Array(
                        calls
                            .iter()
                            .map(|call| {
                                let number = quantity(&call["params"][0]);
                                json!({"jsonrpc": "2.0", "id": call["id"], "result": {
                                    "hash": format!("0x{}", hex::encode([u8::try_from(salt.load(Ordering::SeqCst)).unwrap_or(0); 32])),
                                    "timestamp": format!("0x{:x}", number * 5),
                                    "baseFeePerGas": "0x7",
                                    "gasUsed": format!("0x{number:x}"),
                                    "gasLimit": "0x3e8",
                                    "transactions": [format!("0x{}", hex::encode([1; 32]))],
                                }})
                            })
                            .collect(),
                    )
                } else if body["method"] == "eth_blockNumber" {
                    json!({"jsonrpc": "2.0", "id": body["id"], "result": format!("0x{:x}", head.load(Ordering::SeqCst))})
                } else {
                    fee_history_calls.fetch_add(1, Ordering::SeqCst);
                    let (count, newest) = (quantity(&body["params"][0]), quantity(&body["params"][1]));
                    json!({"jsonrpc": "2.0", "id": body["id"], "result": {
                        "oldestBlock": format!("0x{:x}", newest + 1 - count),
                        "reward": (0..count).map(|_| ["0x1", "0x2", "0x3", "0x4", "0x5"]).collect::<Vec<_>>(),
                    }})
                };
                serde_json::to_vec(&response).expect("response")
            })
            .create_async()
            .await;
    }
    let rpc = RpcClient::new(&server.url())?;
    let config = FeeConfig {
        from_block: 800,
        confirmations: 3,
        poll_interval: Duration::from_secs(1),
    };

    // Confirmed head is 997. The first batch is the newest 100 blocks.
    let mut collector = FeeCollector::seed(&database, config).await?;
    assert_eq!(collector.fill_once(&database, &rpc).await?, 100);
    assert_eq!(database.block_fee_bounds().await?, Some((898, 997)));

    // A restart resumes from the stored range and goes on below it, down to from_block.
    let mut collector = FeeCollector::seed(&database, config).await?;
    assert_eq!(collector.fill_once(&database, &rpc).await?, 98);
    assert_eq!(database.block_fee_bounds().await?, Some((800, 997)));
    assert_eq!(fee_history_calls.load(Ordering::SeqCst), 2);

    // New blocks above the range are filled before anything else, and no block is skipped.
    head.store(1_010, Ordering::SeqCst);
    assert_eq!(collector.fill_once(&database, &rpc).await?, 10);
    assert_eq!(database.block_fee_bounds().await?, Some((800, 1_007)));
    let (count, base_fee, p90): (i64, String, String) =
        sqlx::query_as("SELECT count(*), max(base_fee_per_gas)::text, max(priority_fee_p90)::text FROM block_fee")
            .fetch_one(&admin)
            .await?;
    assert_eq!((count, base_fee.as_str(), p90.as_str()), (208, "7", "5"));

    // Caught up and below nothing: no fee history call, and no rows change while hashes match.
    let calls = fee_history_calls.load(Ordering::SeqCst);
    assert_eq!(collector.fill_once(&database, &rpc).await?, 0);
    assert_eq!(fee_history_calls.load(Ordering::SeqCst), calls);

    // A canonical hash change in the recent window replaces the stored rows.
    salt.store(2, Ordering::SeqCst);
    assert_eq!(collector.fill_once(&database, &rpc).await?, 7);
    let replaced: i64 = sqlx::query_scalar("SELECT count(*) FROM block_fee WHERE hash = $1")
        .bind(vec![2_u8; 32])
        .fetch_one(&admin)
        .await?;
    assert_eq!(replaced, 7);
    assert_eq!(collector.fill_once(&database, &rpc).await?, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires BLOKLI_LIGHT_TEST_DATABASE_URL; run `just test-postgres`"]
async fn fee_collector_halves_its_batch_when_fee_history_is_capped_and_never_fails() -> anyhow::Result<()> {
    let database_url = test_database_url().ok_or_else(|| anyhow::anyhow!("test database URL is missing"))?;
    let database = Database::connect(&database_url).await?;
    database.migrate().await?;
    let admin = PgPoolOptions::new().connect(&database_url).await?;
    sqlx::query("TRUNCATE TABLE block_fee").execute(&admin).await?;

    // The provider answers at most 40 blocks per eth_feeHistory call.
    let mut server = mockito::Server::new_async().await;
    server
        .mock("POST", "/")
        .with_status(200)
        .with_body_from_request(|request| {
            let body: serde_json::Value = serde_json::from_slice(request.body().expect("request body")).expect("json");
            let quantity = |value: &serde_json::Value| {
                u64::from_str_radix(value.as_str().expect("quantity").trim_start_matches("0x"), 16).expect("hex")
            };
            let response = if let Some(calls) = body.as_array() {
                serde_json::Value::Array(
                    calls
                        .iter()
                        .map(|call| {
                            json!({"jsonrpc": "2.0", "id": call["id"], "result": {
                                "hash": format!("0x{}", hex::encode([1; 32])),
                                "timestamp": "0x1", "baseFeePerGas": "0x7", "gasUsed": "0x1", "gasLimit": "0x2",
                                "transactions": [],
                            }})
                        })
                        .collect(),
                )
            } else if body["method"] == "eth_blockNumber" {
                json!({"jsonrpc": "2.0", "id": body["id"], "result": "0x3e8"})
            } else {
                let (count, newest) = (quantity(&body["params"][0]), quantity(&body["params"][1]));
                let count = count.min(40);
                json!({"jsonrpc": "2.0", "id": body["id"], "result": {
                    "oldestBlock": format!("0x{:x}", newest + 1 - count),
                    "reward": (0..count).map(|_| Vec::<String>::new()).collect::<Vec<_>>(),
                }})
            };
            serde_json::to_vec(&response).expect("response")
        })
        .create_async()
        .await;
    let rpc = RpcClient::new(&server.url())?;
    let config = FeeConfig {
        from_block: 0,
        confirmations: 3,
        poll_interval: Duration::from_millis(10),
    };

    // 100 and 50 are rejected as capped, then 25 blocks fit. Empty reward rows store NULL.
    let mut collector = FeeCollector::seed(&database, config).await?;
    assert_eq!(collector.fill_once(&database, &rpc).await?, 25);
    let nulls: i64 = sqlx::query_scalar("SELECT count(*) FROM block_fee WHERE priority_fee_p50 IS NULL")
        .fetch_one(&admin)
        .await?;
    assert_eq!(nulls, 25);

    // An unreachable RPC is retried forever: `run` never returns.
    let dead = RpcClient::new("http://127.0.0.1:1")?;
    assert!(
        tokio::time::timeout(Duration::from_millis(300), fees::run(&database, &dead, config))
            .await
            .is_err()
    );
    Ok(())
}
