// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE
//! Live read-only comparison. No ledger cursor, signing or transaction submission.
#[path = "prediction/assemble.rs"]
mod assemble;
#[path = "prediction/report.rs"]
mod report;
use anyhow::{ensure, Context, Result};
use aptos_execution_probe::{
    prediction::canonical_filter,
    prediction_wire::{self as p, prediction_probe_client::PredictionProbeClient, Body},
    wire::{self as f, execution_probe_client::ExecutionProbeClient},
};
use assemble::{Assembler, Block};
use clap::Parser;
use report::Report;
use serde_json::json;
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, task::JoinSet};

#[derive(Parser)]
struct Args {
    #[clap(long, default_value = "http://127.0.0.1:50052")]
    formal: String,
    #[clap(long, default_value = "http://127.0.0.1:50053")]
    prediction: String,
    #[clap(long)]
    filter_json: String,
    #[clap(long)]
    out: PathBuf,
    #[clap(long, default_value_t = 3600)]
    seconds: u64,
    #[clap(long)]
    prediction_first: bool,
}
type Formal = tonic::Streaming<f::ProbeEvent>;
type Pred = tonic::Streaming<p::PredictionEvent>;
async fn connect(a: &Args) -> Result<(Formal, Pred, f::ProbeEvent, p::PredictionEvent)> {
    let formal = async {
        let mut c = ExecutionProbeClient::connect(a.formal.clone()).await?;
        let mut s = c
            .subscribe(f::SubscribeRequest {
                transaction_filter_json: a.filter_json.clone(),
                boundary_protocol_version: f::BOUNDARY_PROTOCOL_VERSION,
            })
            .await?
            .into_inner();
        let h = s.message().await?.context("formal ready")?;
        Ok::<_, anyhow::Error>((s, h))
    };
    let pred = async {
        let mut c = PredictionProbeClient::connect(a.prediction.clone()).await?;
        let mut s = c
            .subscribe(p::SubscribeRequest {
                transaction_filter_json: a.filter_json.clone(),
                protocol_version: p::VERSION,
            })
            .await?
            .into_inner();
        let h = s.message().await?.context("prediction ready")?;
        Ok::<_, anyhow::Error>((s, h))
    };
    let ((fs, f), (ps, p)) = if a.prediction_first {
        let (p, f) = tokio::try_join!(biased;pred,formal)?;
        (f, p)
    } else {
        tokio::try_join!(biased;formal,pred)?
    };
    validate(&f, &p, &a.filter_json)?;
    Ok((fs, ps, f, p))
}
fn validate(f: &f::ProbeEvent, p: &p::PredictionEvent, filter: &str) -> Result<()> {
    let Some(Body::Ready(r)) = &p.body else {
        anyhow::bail!("missing prediction ready")
    };
    ensure!(
        f.ready
            && f.include_data
            && f.data_format == f::DataFormat::Bcs as i32
            && f.bcs_schema_version == f::BCS_SCHEMA_VERSION
            && f.boundary_protocol_version == f::BOUNDARY_PROTOCOL_VERSION
            && r.protocol_version == p::VERSION
            && r.ttl_ms == 2000
            && r.bcs_schema_version == f.bcs_schema_version,
        "incompatible protocol"
    );
    ensure!(
        !p.session_id.is_empty()
            && !f.session_id.is_empty()
            && f.chain_id == p.chain_id
            && f.session_id == p.formal_session_id
            && f.stream_generation == p.stream_generation,
        "session or generation mismatch"
    );
    ensure!(
        f.transaction_filter_json == r.transaction_filter_json
            && f.subscription_filter_json == filter
            && r.subscription_filter_json == filter,
        "filter mismatch"
    );
    Ok(())
}
enum Frame {
    Formal(f::ProbeEvent),
    Pred(p::PredictionEvent),
}
async fn read<T: prost::Message + Default + 'static>(
    mut stream: tonic::Streaming<T>,
    tx: mpsc::Sender<(Instant, Frame)>,
    wrap: fn(T) -> Frame,
    name: &str,
) -> Result<()> {
    while let Some(frame) = stream.message().await? {
        let at = Instant::now();
        tx.try_send((at, wrap(frame)))
            .map_err(|_| anyhow::anyhow!("client backlog"))?;
    }
    anyhow::bail!("{name} EOF")
}
async fn session(a: &Args, r: &mut Report, tick: &mut tokio::time::Interval) -> Result<()> {
    let (fs, ps, f, mut p) = tokio::time::timeout(Duration::from_secs(6), connect(a)).await??;
    r.ready(&f, &p)?;
    p.body = None;
    let (tx, mut rx) = mpsc::channel(16);
    let mut tasks = JoinSet::new();
    tasks.spawn(read(fs, tx.clone(), Frame::Formal, "formal"));
    tasks.spawn(read(ps, tx, Frame::Pred, "prediction"));
    let mut formal = Assembler::default();
    let mut pred = Assembler::default();
    loop {
        let (at, frame) = tokio::select! {biased;
            _ = tick.tick() => {
                ensure!(!formal.expired() && !pred.expired(), "partial frame expired");
                r.tick()?;
                continue
            },
            x = rx.recv() => match x {
                Some(x) => x,
                None => return tasks.join_next().await.context("closed")??,
            },
            x = tasks.join_next() => return x.context("closed")??,
        };
        match frame {
            Frame::Formal(e) => {
                ensure!(e.boundary.is_none() && !e.ready, "formal boundary");
                ensure!(
                    e.session_id == f.session_id
                        && e.stream_generation == f.stream_generation
                        && e.chain_id == f.chain_id
                        && e.include_data
                        && e.data_format == f.data_format
                        && e.bcs_schema_version == f.bcs_schema_version,
                    "formal identity changed"
                );
                ensure!(
                    e.dropped_blocks == f.dropped_blocks,
                    "formal dropped_blocks"
                );
                ensure!(
                    e.transactions.len() == e.transaction_data.len()
                        && e.transactions
                            .iter()
                            .zip(&e.transaction_data)
                            .all(|(a, b)| a.hash == b.hash
                                && a.transaction_index == b.transaction_index),
                    "formal identity/data mismatch"
                );
                let chunk = p::CandidateChunk {
                    block_id: e.block_id,
                    parent_block_id: e.parent_block_id,
                    candidate_id: e.sequence,
                    chunk_index: e.chunk_index,
                    last_chunk: e.last_chunk,
                    transaction_data: e.transaction_data,
                    ..Default::default()
                };
                if let Some(block) = formal.push(chunk, at, true, e.execution_done_unix_nanos)? {
                    r.block(block, true)?
                }
                r.partial_formal = formal.partial();
            },
            Frame::Pred(mut e) => {
                let body = e.body.take().context("empty event")?;
                if let Body::Boundary(b) = &body {
                    anyhow::bail!("prediction boundary {}", b.reason)
                }
                ensure!(
                    e.dropped_blocks == p.dropped_blocks,
                    "prediction dropped_blocks"
                );
                ensure!(e == p, "prediction identity changed");
                match body {
                    Body::Candidate(c) => {
                        if let Some(block) = pred.push(c, at, false, 0)? {
                            r.block(block, false)?
                        }
                        r.partial_prediction = pred.partial();
                    },
                    Body::Verdict(v) => r.verdict(v, at)?,
                    _ => anyhow::bail!("unexpected control"),
                }
            },
        }
    }
}
async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("signal handler");
        tokio::select! {_=tokio::signal::ctrl_c()=>{},_=term.recv()=>{}}
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}
#[tokio::main]
async fn main() -> Result<()> {
    let mut a = Args::parse();
    a.filter_json = canonical_filter(&a.filter_json)?;
    let mut r = Report::new(&a.out)?;
    let end = tokio::time::sleep(Duration::from_secs(a.seconds));
    let signal = shutdown();
    tokio::pin!(end, signal);
    // Run maintenance independently of stream traffic, including failed handshakes.
    let mut tick = tokio::time::interval(Duration::from_millis(200));
    let mut retry = false;
    loop {
        let result = tokio::select! {
            _=&mut end=>break,
            _=&mut signal=>break,
            res=async{
                if retry{tokio::time::sleep(Duration::from_secs(1)).await;}
                session(&a,&mut r,&mut tick).await
            }=>res,
        };
        let error = result.unwrap_err();
        eprintln!("{error:#}");
        r.failure(json!({"error":error.to_string()}))?;
        r.close("disconnected")?;
        retry = true;
    }
    r.close("end")?;
    ensure!(r.segments > 0, "no compatible pair of streams");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn chunk(id: u64, index: u32, last: bool) -> p::CandidateChunk {
        p::CandidateChunk {
            block_id: vec![id as u8; 32],
            parent_block_id: vec![id as u8 - 1; 32],
            candidate_id: id,
            chunk_index: index,
            last_chunk: last,
            transaction_data: vec![f::ExecutedTransactionData {
                hash: vec![1; 32],
                transaction_index: index * 2 + 1,
                data_complete: true,
                transaction_bcs: vec![2],
                execution_output_bcs: vec![3],
                ..Default::default()
            }],
            ..Default::default()
        }
    }
    #[test]
    fn sparse_chain_and_missing_chunks() {
        let now = Instant::now();
        for formal in [false, true] {
            let mut a = Assembler::default();
            assert!(a
                .push(chunk(1, 0, false), now, formal, 0)
                .unwrap()
                .is_none());
            assert!(a.push(chunk(1, 2, true), now, formal, 0).is_err());
            let block = a.push(chunk(1, 1, true), now, formal, 0).unwrap().unwrap();
            assert_eq!(block.meta.transaction_data.len(), 2); // same hash, distinct indices
            let mut c = chunk(2, 0, true);
            c.parent_block_id = vec![9; 32];
            assert_eq!(a.push(c, now, formal, 0).is_err(), formal);
        }
    }
    #[test]
    fn reject_session_change() {
        let f = f::ProbeEvent {
            ready: true,
            include_data: true,
            session_id: "a".into(),
            data_format: 1,
            bcs_schema_version: 1,
            boundary_protocol_version: 1,
            ..Default::default()
        };
        let mut p = p::PredictionEvent {
            session_id: "p".into(),
            formal_session_id: "a".into(),
            body: Some(Body::Ready(p::Ready {
                ttl_ms: 2000,
                bcs_schema_version: 1,
                protocol_version: 1,
                ..Default::default()
            })),
            ..Default::default()
        };
        validate(&f, &p, "").unwrap();
        p.stream_generation = 1;
        assert!(validate(&f, &p, "").is_err());
    }
    #[test]
    fn both_orders_rejection_and_truncation() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut r = Report::new(&dir).unwrap();
        let now = Instant::now();
        for i in 1..=5 {
            let mut c = chunk(i, 0, true);
            let early = now - Duration::from_millis(9);
            let f = Assembler::default()
                .push(c.clone(), if i == 1 { early } else { now }, true, 1)
                .unwrap()
                .unwrap();
            if i == 3 {
                c.parent_block_id[0] = 42;
            }
            if i == 4 {
                c.transaction_data[0].transaction_bcs.push(9);
            }
            let pred = Assembler::default()
                .push(c.clone(), if i == 1 { now } else { early }, false, 0)
                .unwrap()
                .unwrap();
            let v = p::Verdict {
                candidate_id: i,
                block_id: c.block_id,
                status: if i == 5 { "reject" } else { "match" }.into(),
                user_match: Some(true),
                bot_match: Some(true),
                bcs_match: Some(true),
                ..Default::default()
            };
            if i == 1 {
                r.block(f, true).unwrap();
                r.block(pred, false).unwrap();
                r.verdict(v, now).unwrap();
            } else {
                r.verdict(v, early).unwrap();
                r.block(pred, false).unwrap();
                r.block(f, true).unwrap();
            }
        }
        r.partial_prediction = true;
        r.close("disconnected").unwrap();
        let v: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("summary.json")).unwrap()).unwrap();
        assert_eq!(v["counts"]["match"], 2);
        for key in ["wrong_parent", "different", "reject", "truncated"] {
            assert_eq!(v["counts"][key], 1);
        }
        assert_eq!(v["matched_nonempty_last_ms"]["negative"], 1);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
