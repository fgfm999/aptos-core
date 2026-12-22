// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE
//! Independent, lossy transport. A candidate ID also serves as the contiguous
//! publication sequence. Verdicts can be arbitrarily interleaved between blocks.
use crate::{
    prediction_wire::{
        prediction_probe_server::{PredictionProbe, PredictionProbeServer},
        *,
    },
    wire::{DataFormat, ExecutedTransactionData},
    Hub, Publisher,
};
use anyhow::{ensure, Result};
use prost::Message;
use std::{
    net::{SocketAddr, TcpListener},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::sync::{broadcast, mpsc, watch, OwnedSemaphorePermit, Semaphore};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status};

pub fn canonical_filter(json: &str) -> Result<String> {
    Ok(crate::filter::RawFilter::compile_subscription(json)?.1)
}

#[derive(Clone)]
pub struct Predictions(Arc<State>);
struct State {
    formal: Arc<Hub>,
    session: String,
    ready: Ready,
    changes: watch::Sender<(u64, u64, bool)>,
    queue: broadcast::Sender<Arc<Item>>,
    bytes: Arc<Semaphore>,
    clients: Arc<Semaphore>,
    sequence: AtomicU64,
    drops: AtomicU64,
}
struct Item {
    header: PredictionEvent,
    data: Option<(
        Arc<Vec<ExecutedTransactionData>>,
        Vec<usize>,
        OwnedSemaphorePermit,
        Instant,
    )>,
}
pub struct Receipt {
    publisher: Predictions,
    header: PredictionEvent,
    verdict: Option<Verdict>,
}
impl Receipt {
    pub fn id(&self) -> u64 {
        self.verdict.as_ref().unwrap().candidate_id
    }
    pub fn finish(mut self, reason: &str, row: &serde_json::Value) {
        let mut v = self.verdict.take().unwrap();
        v.status = match reason {
            "match" => "match",
            "expired" => "expired",
            "reset" | "stopped" => "invalidated",
            _ => "reject",
        }
        .into();
        v.reason = reason.into();
        v.user_match = row["user_match"].as_bool();
        v.bcs_match = row["bcs_match"].as_bool();
        v.bot_match = row["bot_match"].as_bool();
        v.metadata_match = row["metadata_match"].as_bool();
        self.send(v);
    }
    fn send(&mut self, v: Verdict) {
        self.header.body = Some(Body::Verdict(v));
        let _ = self.publisher.0.queue.send(Arc::new(Item {
            header: std::mem::take(&mut self.header),
            data: None,
        }));
    }
}
impl Drop for Receipt {
    fn drop(&mut self) {
        if let Some(v) = self.verdict.take() {
            self.send(v)
        }
    }
}

impl Predictions {
    pub fn start(
        addr: SocketAddr,
        probe: &Publisher,
        filter: &str,
        rate: u32,
        width: u16,
    ) -> Result<Self> {
        ensure!(
            addr.ip().is_loopback() && addr.port() != 0,
            "prediction requires a loopback port"
        );
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let service = Self::new(probe, filter, rate, width)?;
        let server = service.clone();
        std::thread::Builder::new()
            .name("prediction-probe".into())
            .spawn(move || {
                let run = || -> Result<()> {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()?
                        .block_on(async move {
                            let listener = tokio::net::TcpListener::from_std(listener)?;
                            tonic::transport::Server::builder()
                                .add_service(PredictionProbeServer::new(server))
                                .serve_with_incoming(TcpListenerStream::new(listener))
                                .await?;
                            Ok(())
                        })
                };
                if let Err(e) = run() {
                    aptos_logger::warn!("PredictionProbe failed: {}", e);
                }
            })?;
        Ok(service)
    }
    fn new(probe: &Publisher, filter: &str, rate: u32, width: u16) -> Result<Self> {
        let formal = probe.hub.clone();
        ensure!(
            formal.include_data && formal.data_format == DataFormat::Bcs,
            "requires BCS ExecutionProbe"
        );
        let ready = Ready {
            protocol_version: VERSION,
            bcs_schema_version: formal.bcs_schema_version,
            transaction_filter_json: formal.filter_json.clone(),
            subscription_filter_json: canonical_filter(filter)?,
            sample_rate: rate,
            window: width.into(),
            ttl_ms: 2000,
        };
        Ok(Self(Arc::new(State {
            formal,
            ready,
            session: uuid::Uuid::new_v4().to_string(),
            changes: watch::channel((0, 0, false)).0,
            queue: broadcast::channel(16).0,
            bytes: Arc::new(Semaphore::new(32 << 20)),
            clients: Arc::new(Semaphore::new(2)),
            sequence: AtomicU64::new(0),
            drops: AtomicU64::new(0),
        })))
    }
    pub fn reset(&self, generation: u64, tree: u64) {
        self.0.changes.send_modify(|v| {
            v.0 = generation;
            v.1 = tree;
        });
    }
    pub fn stop(&self) {
        self.0.changes.send_modify(|v| v.2 = true);
    }
    pub fn generation(&self) -> u64 {
        self.0.formal.generation.load(Ordering::Acquire)
    }
    pub fn sessions(&self) -> (&str, &str) {
        (&self.0.session, &self.0.formal.session)
    }
    pub fn interested(&self) -> bool {
        self.0.queue.receiver_count() != 0
    }
    fn header(&self) -> PredictionEvent {
        let s = &self.0;
        let (observer_generation, tree_generation, _) = *s.changes.borrow();
        PredictionEvent {
            session_id: s.session.clone(),
            formal_session_id: s.formal.session.clone(),
            chain_id: s.formal.chain,
            stream_generation: self.generation(),
            observer_generation,
            tree_generation,
            dropped_blocks: s.drops.load(Ordering::Relaxed),
            body: None,
        }
    }
    fn current(&self, h: &PredictionEvent) -> bool {
        self.generation() == h.stream_generation
            && *self.0.changes.borrow() == (h.observer_generation, h.tree_generation, false)
    }
    // Called only by the serial shadow worker. Charge the entire backing allocation,
    // including unselected transactions, until every receiver releases its reference.
    pub fn publish(
        &self,
        scope: (u64, u64, u64),
        mut chunk: CandidateChunk,
        data: Arc<Vec<ExecutedTransactionData>>,
        indices: Vec<usize>,
        deadline: Instant,
    ) -> Result<Receipt, &'static str> {
        let mut header = self.header();
        if scope
            != (
                header.stream_generation,
                header.observer_generation,
                header.tree_generation,
            )
            || !self.current(&header)
            || Instant::now() >= deadline
        {
            return Err("stale");
        }
        if !self.interested() {
            return Err("no_subscriber");
        }
        let size = data.capacity() * std::mem::size_of::<ExecutedTransactionData>()
            + indices.capacity() * std::mem::size_of::<usize>()
            + data
                .iter()
                .map(|d| {
                    d.hash.capacity()
                        + d.transaction_bcs.capacity()
                        + d.execution_output_bcs.capacity()
                        + d.raw_events_bcs.capacity()
                        + d.raw_write_set_bcs.capacity()
                })
                .sum::<usize>();
        let permit = self
            .0
            .bytes
            .clone()
            .try_acquire_many_owned(size.min(u32::MAX as usize) as u32)
            .map_err(|_| {
                self.0.drops.fetch_add(1, Ordering::Relaxed);
                "network_budget"
            })?;
        chunk.candidate_id = self.0.sequence.fetch_add(1, Ordering::Relaxed) + 1;
        let verdict = Verdict {
            candidate_id: chunk.candidate_id,
            block_id: chunk.block_id.clone(),
            status: "expired".into(),
            reason: "comparison_abandoned".into(),
            ..Default::default()
        };
        let receipt = Receipt {
            publisher: self.clone(),
            header: header.clone(),
            verdict: Some(verdict),
        };
        header.body = Some(Body::Candidate(chunk));
        self.0
            .queue
            .send(Arc::new(Item {
                header,
                data: Some((data, indices, permit, deadline)),
            }))
            .map_err(|_| "no_subscriber")?;
        Ok(receipt)
    }
}

const MAX: usize = 3 << 20;
impl Item {
    // Preflight the whole projection, but copy only one frame at a time.
    // Both nested fields have single-byte tags in protocol v1.
    fn frames(&self) -> Option<impl Iterator<Item = PredictionEvent> + '_> {
        let mut ranges = Vec::new();
        if let Some((data, indices, _, deadline)) = &self.data {
            let Some(Body::Candidate(base)) = &self.header.body else {
                return None;
            };
            if Instant::now() >= *deadline || !base.transaction_data.is_empty() {
                return None;
            }
            let outer = self.header.encoded_len() - nested_size(base.encoded_len());
            let mut chunk = base.clone();
            chunk.last_chunk = true;
            let mut start = 0;
            let mut bytes = chunk.encoded_len();
            for (offset, &i) in indices.iter().enumerate() {
                let n = nested_size(data.get(i)?.encoded_len());
                if outer + nested_size(bytes + n) > MAX {
                    if offset == start {
                        return None;
                    }
                    ranges.push(start..offset);
                    chunk.chunk_index += 1;
                    start = offset;
                    bytes = chunk.encoded_len();
                    if outer + nested_size(bytes + n) > MAX {
                        return None;
                    }
                }
                bytes += n;
            }
            ranges.push(start..indices.len());
        } else {
            ranges.push(0..0);
        }
        let count = ranges.len();
        Some(ranges.into_iter().enumerate().map(move |(i, range)| {
            let mut frame = self.header.clone();
            if let (Some(Body::Candidate(c)), Some((data, indices, _, _))) =
                (&mut frame.body, &self.data)
            {
                c.chunk_index = i as u32;
                c.last_chunk = i + 1 == count;
                c.transaction_data = indices[range].iter().map(|&j| data[j].clone()).collect();
            }
            debug_assert!(frame.encoded_len() <= MAX);
            frame
        }))
    }
}
fn nested_size(len: usize) -> usize {
    1 + prost::length_delimiter_len(len) + len
}

#[tonic::async_trait]
impl PredictionProbe for Predictions {
    type SubscribeStream = ReceiverStream<Result<PredictionEvent, Status>>;
    async fn subscribe(
        &self,
        req: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let req = req.into_inner();
        let s = &self.0;
        if req.protocol_version != VERSION
            || canonical_filter(&req.transaction_filter_json).ok().as_ref()
                != Some(&s.ready.subscription_filter_json)
        {
            return Err(Status::invalid_argument(
                "prediction version or filter mismatch",
            ));
        }
        let permit = s
            .clients
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("two subscribers max"))?;
        let mut changes = s.changes.subscribe();
        let mut formal = s.formal.boundaries.subscribe();
        let mut queue = s.queue.subscribe();
        let initial = self.header();
        if !self.current(&initial) {
            return Err(Status::unavailable("prediction stopped or resetting"));
        }
        let (tx, rx) = mpsc::channel(1);
        let this = self.clone();
        tx.try_send(Ok(PredictionEvent {
            body: Some(Body::Ready(s.ready.clone())),
            ..initial.clone()
        }))
        .map_err(|_| Status::cancelled("closed"))?;
        tokio::spawn(async move {
            let _permit = permit;
            // Ignore verdicts for candidates published before this subscription.
            let mut first_candidate = None;
            let reason = 'stream: loop {
                let item = tokio::select! {biased;
                    _=tx.closed()=>return,
                    _=changes.changed()=>break if changes.borrow().2{"stopped"}else{"observer_reset"},
                    _=formal.changed()=>break "formal_boundary",
                    item=queue.recv()=>match item{Ok(i)=>i,Err(_)=>break "subscriber_lag"},
                };
                if !this.current(&initial) {
                    break "reset";
                }
                if !this.current(&item.header) {
                    continue;
                }
                match &item.header.body {
                    Some(Body::Candidate(c)) => {
                        first_candidate.get_or_insert(c.candidate_id);
                    },
                    Some(Body::Verdict(v))
                        if first_candidate.is_none_or(|id| v.candidate_id < id) =>
                    {
                        continue
                    },
                    _ => {},
                }
                let Some(frames) = item.frames() else {
                    this.0.drops.fetch_add(1, Ordering::Relaxed);
                    break "expired_or_oversize";
                };
                for frame in frames {
                    if item
                        .data
                        .as_ref()
                        .is_some_and(|(_, _, _, deadline)| Instant::now() >= *deadline)
                    {
                        break 'stream "expired";
                    }
                    if !this.current(&initial) {
                        break 'stream "reset";
                    }
                    if !matches!(
                        tokio::time::timeout(Duration::from_millis(500), tx.send(Ok(frame))).await,
                        Ok(Ok(()))
                    ) {
                        return;
                    }
                }
            };
            let _ = tx.try_send(Ok(PredictionEvent {
                body: Some(Body::Boundary(Boundary {
                    reason: reason.into(),
                })),
                ..this.header()
            }));
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{payload::DataContext, tests::user, wire};
    use aptos_config::config::ExecutionProbeDataFormat;
    use aptos_crypto::HashValue;
    use aptos_executor_types::execution_output::ExecutionOutput;
    use tokio_stream::StreamExt;
    const FILTER: &str = r#"{"type":"TransactionRootFilter","success":true,"txn_type":4}"#;
    fn fixture() -> (Publisher, Predictions, SocketAddr) {
        struct NoRead;
        impl aptos_storage_interface::DbReader for NoRead {}
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let f = crate::start_listener_with_data(
            listener,
            4,
            Some(DataContext {
                db: Arc::new(NoRead),
                indexer_reader: None,
                format: ExecutionProbeDataFormat::Bcs,
            }),
            None,
        )
        .unwrap();
        let p = Predictions::new(&f, FILTER, 2048, 64).unwrap();
        (f, p, addr)
    }
    fn req() -> SubscribeRequest {
        SubscribeRequest {
            protocol_version: VERSION,
            transaction_filter_json: FILTER.into(),
        }
    }
    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(2)
    }
    #[tokio::test]
    async fn candidate_crosses_grpc_before_formal_publication() {
        let (f, p, addr) = fixture();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other = listener.local_addr().unwrap();
        let server = tonic::transport::Server::builder()
            .add_service(PredictionProbeServer::new(p.clone()))
            .serve_with_incoming(TcpListenerStream::new(listener));
        tokio::spawn(server);
        let mut fc =
            wire::execution_probe_client::ExecutionProbeClient::connect(format!("http://{addr}"))
                .await
                .unwrap();
        let mut fs = fc
            .subscribe(wire::SubscribeRequest {
                transaction_filter_json: canonical_filter(FILTER).unwrap(),
                boundary_protocol_version: 1,
            })
            .await
            .unwrap()
            .into_inner();
        let ready = fs.message().await.unwrap().unwrap();
        let mut pc =
            prediction_probe_client::PredictionProbeClient::connect(format!("http://{other}"))
                .await
                .unwrap();
        assert!(pc.subscribe(SubscribeRequest::default()).await.is_err());
        let mut ps = pc.subscribe(req()).await.unwrap().into_inner();
        assert_eq!(
            ps.message().await.unwrap().unwrap().formal_session_id,
            ready.session_id
        );
        let out = ExecutionOutput::new_dummy_with_input_txns(vec![user()]);
        let id = crate::successful_ids(&out.to_commit, None).pop().unwrap();
        let data = crate::payload::convert_bcs_one(
            &id,
            &out.to_commit.transactions[0],
            &out.to_commit.transaction_outputs[0],
        );
        let block = HashValue::new([1; 32]);
        let receipt = p
            .publish(
                (1, 0, 0),
                CandidateChunk {
                    block_id: block.to_vec(),
                    parent_block_id: vec![0; 32],
                    ..Default::default()
                },
                Arc::new(vec![data]),
                vec![0],
                deadline(),
            )
            .unwrap();
        // No formal publication until the network client sees the entire candidate.
        let got = tokio::time::timeout(Duration::from_secs(3), ps.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Some(Body::Candidate(c)) = got.body else {
            panic!()
        };
        assert!(c.last_chunk);
        f.publish(f.capture().unwrap(), block, HashValue::zero(), out);
        let actual = fs.message().await.unwrap().unwrap();
        assert_eq!(actual.transaction_data, c.transaction_data);
        drop(receipt);
        assert!(
            matches!(ps.message().await.unwrap().unwrap().body,Some(Body::Verdict(v)) if v.status=="expired")
        );
        f.executor_finish();
        assert!(matches!(
            ps.message().await.unwrap().unwrap().body,
            Some(Body::Boundary(_))
        ));
    }
    #[tokio::test]
    async fn admission_and_boundaries() {
        let (_f, p, _) = fixture();
        let submit = || {
            p.publish(
                (1, 0, 0),
                Default::default(),
                Arc::new(vec![]),
                vec![],
                deadline(),
            )
        };
        assert_eq!(submit().err(), Some("no_subscriber"));
        let mut stream = p.subscribe(Request::new(req())).await.unwrap().into_inner();
        let _second = p.subscribe(Request::new(req())).await.unwrap();
        assert!(p.subscribe(Request::new(req())).await.is_err());
        stream.next().await.unwrap().unwrap();
        p.reset(1, 2);
        assert!(matches!(
            stream.next().await.unwrap().unwrap().body,
            Some(Body::Boundary(_))
        ));
        assert_eq!(submit().err(), Some("stale"));
        p.stop();
        assert!(p.subscribe(Request::new(req())).await.is_err());
    }
    #[tokio::test]
    async fn chunk_budget_empty_tail_and_lag() {
        let (_f, p, _) = fixture();
        let mut rx = p.0.queue.subscribe();
        let send = |size, indices| {
            p.publish(
                (1, 0, 0),
                Default::default(),
                Arc::new(vec![
                    ExecutedTransactionData {
                        transaction_bcs: vec![1; size],
                        ..Default::default()
                    };
                    2
                ]),
                indices,
                deadline(),
            )
        };
        let _receipt = send(1, vec![]).unwrap();
        assert!(
            matches!(&rx.recv().await.unwrap().frames().unwrap().next().unwrap().body,Some(Body::Candidate(c)) if c.last_chunk && c.transaction_data.is_empty())
        );
        let _receipt = send(MAX / 2, vec![0, 1]).unwrap();
        let parts: Vec<_> = rx.recv().await.unwrap().frames().unwrap().collect();
        assert_eq!(parts.len(), 2);
        assert!(parts.iter().all(|p| p.encoded_len() <= MAX));
        let _receipt = send(MAX, vec![0]).unwrap();
        assert!(rx.recv().await.unwrap().frames().is_none());
        for _ in 0..18 {
            drop(send(1, vec![]).unwrap())
        }
        assert!(matches!(
            rx.recv().await,
            Err(broadcast::error::RecvError::Lagged(_))
        ));
    }
}
