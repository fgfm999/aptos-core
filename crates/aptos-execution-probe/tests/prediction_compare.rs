// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

#![cfg(unix)]
use aptos_config::config::ExecutionProbeDataFormat;
use aptos_crypto::HashValue;
use aptos_execution_probe::{
    payload::DataContext, prediction::Predictions, prediction_wire::CandidateChunk,
    start_configured,
};
use aptos_executor_types::execution_output::ExecutionOutput;
use serde_json::json;
use std::{
    fs,
    net::TcpListener,
    sync::Arc,
    time::{Duration, Instant},
};

// Run the real binary against both real servers, then interrupt a long trial.
#[tokio::test]
async fn ctrl_c_flushes_dual_stream_trial() {
    struct NoRead;
    impl aptos_storage_interface::DbReader for NoRead {}
    let addr = || {
        TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
    };
    let formal = addr();
    let f = start_configured(
        formal,
        4,
        Some(DataContext {
            db: Arc::new(NoRead),
            indexer_reader: None,
            format: ExecutionProbeDataFormat::Bcs,
        }),
        None,
    )
    .unwrap();
    let prediction = addr();
    let filter = r#"{"and":[{"type":"TransactionRootFilter","success":true,"txn_type":4},{"not":{"type":"UserTransactionFilter","payload":{"function":{"address":"0x50ead22afd6ffd9769e3b3d6e0e64a2a350d68e8b102c4e72e33d0b8cfdfdb06"}}}}]}"#;
    let p = Predictions::start(prediction, &f, filter, 2048, 64).unwrap();
    let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_prediction-probe-compare"))
        .args([
            "--formal",
            &format!("http://{formal}"),
            "--prediction",
            &format!("http://{prediction}"),
            "--filter-json",
            filter,
            "--out",
        ])
        .arg(&dir)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !dir.join("segments.jsonl").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let block = HashValue::new([42; 32]);
        let receipt = p
            .publish(
                (1, 0, 0),
                CandidateChunk {
                    block_id: block.to_vec(),
                    parent_block_id: vec![0; 32],
                    ..Default::default()
                },
                Arc::new(vec![]),
                vec![],
                Instant::now() + Duration::from_secs(2),
            )
            .unwrap();
        f.publish(
            f.capture().unwrap(),
            block,
            HashValue::zero(),
            ExecutionOutput::new_dummy_with_input_txns(vec![]),
        );
        receipt.finish(
            "match",
            &json!({"user_match":true,"bot_match":true,"bcs_match":true}),
        );
        // Wait for the first periodic flush, not a timing assumption about delivery.
        while !dir.join("summary.json").exists() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(std::process::Command::new("kill")
            .args(["-INT", &child.id().unwrap().to_string()])
            .status()
            .unwrap()
            .success());
        assert!(child.wait().await.unwrap().success());
    })
    .await
    .unwrap();
    let summary: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.join("summary.json")).unwrap()).unwrap();
    assert_eq!(summary["counts"]["empty"], 1);
    assert_eq!(summary["counts"]["match"], serde_json::Value::Null);
    fs::remove_dir_all(dir).unwrap();
}
