// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

//! D2a prepares inputs. D2b additionally executes a private prediction.
//! D3a publishes only on a separate endpoint. Predictions never enter the formal tree.
mod execute;
use super::prediction::{delta, Prediction, Rules};
use crate::{
    consensus_observer::network::observer_message::BlockPayload,
    pipeline::pipeline_builder::build_auxiliary_info,
};
use aptos_config::config::{ExecutionConfig, ShadowReplayMode};
use aptos_consensus_types::block::Block;
use aptos_crypto::HashValue;
use aptos_executor::block_executor::BlockExecutor;
use aptos_infallible::Mutex;
use aptos_logger::info;
use aptos_resource_viewer::module_view::CachedModuleView;
use aptos_types::{
    block_executor::config::BlockExecutorConfigFromOnchain,
    block_metadata_ext::BlockMetadataExt,
    decryption::OnchainPerBlockDecryptionKeyV2,
    on_chain_config::OnChainConfig,
    transaction::{
        signature_verified_transaction::SignatureVerifiedTransaction as Verified, AuxiliaryInfo,
        SignedTransaction, Transaction, TransactionExecutableRef,
    },
    vm::module_metadata::get_randomness_annotation_for_entry_function,
};
use aptos_vm::aptos_vm::AptosVMBlockExecutor;
use move_core_types::account_address::AccountAddress;
use move_vm_runtime::ModuleStorage;
use once_cell::sync::OnceCell;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Weak},
    time::{Duration, Instant},
};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};

type Executor = BlockExecutor<AptosVMBlockExecutor>;
type Outcome<T> = Result<T, &'static str>;
const HISTORY: usize = 512;
const WAIT: Duration = Duration::from_millis(150);
static SERVICE: OnceCell<Service> = OnceCell::new();

struct Service {
    worker: Option<execute::Worker>,
    executor: Weak<Executor>,
    rate: u32,
    log_blocks: bool,
    width: u16,
    permits: Arc<Semaphore>,
    reports: Arc<Semaphore>,
    state: Mutex<State>,
}

struct Epoch {
    number: u64,
    validators: Arc<[AccountAddress]>,
    config: BlockExecutorConfigFromOnchain,
    aux_version: u8,
    supports_v3: bool,
}

#[derive(Default)]
struct State {
    epoch: Option<Arc<Epoch>>,
    generation: u64,
    tree: u64,
    ids: VecDeque<HashValue>,
    entries: HashMap<HashValue, Entry>,
    windows: VecDeque<u64>,
}

#[derive(Default)]
struct Entry {
    order: Option<Instant>,
    limit: Option<Option<u64>>,
    sample: Option<Arc<Sample>>,
    expired: bool,
    parent: Option<Parent>,
    notify: Option<watch::Sender<Option<Parent>>>,
    completed: bool,
    gap_step: Option<execute::Scan>,
}

#[derive(Clone)]
struct Parent {
    done: Instant,
    template: Option<Arc<Header>>,
}

impl Entry {
    // Register and publish under the same history lock. A parent that already
    // completed is immediately visible to a new receiver.
    fn subscribe(&mut self) -> watch::Receiver<Option<Parent>> {
        self.notify
            .get_or_insert_with(|| watch::channel(self.parent.clone()).0)
            .subscribe()
    }

    fn publish(&mut self, parent: Parent) {
        if let Some(sender) = self.notify.take() {
            sender.send_replace(Some(parent.clone()));
        }
        self.parent = Some(parent);
    }
}

impl State {
    fn clear(&mut self, tree: u64) {
        self.generation += 1;
        self.tree = tree;
        if let Some(p) = predictions() {
            p.reset(self.generation, tree);
        }
        self.entries.clear();
        self.ids.clear();
        self.windows.clear();
    }

    fn entry(&mut self, id: HashValue) -> &mut Entry {
        if !self.entries.contains_key(&id) {
            if self.ids.len() == HISTORY {
                if let Some(old) = self.ids.pop_front() {
                    self.entries.remove(&old);
                }
            }
            self.ids.push_back(id);
        }
        self.entries.entry(id).or_default()
    }

    // Positions follow consensus rounds, not delivery order. Both a late
    // payload and a formal block without a usable payload use the same key.
    fn position(&self, round: u64, width: u16) -> Option<(u64, u64)> {
        let first = *self.windows.iter().rev().find(|&&first| first <= round)?;
        let offset = round - first;
        (offset < u64::from(width)).then_some((first, offset + 1))
    }

    fn select(&mut self, id: HashValue, round: u64, rate: u32, width: u16) -> bool {
        if self.position(round, width).is_some() {
            return true;
        }
        let mut bytes = [0; 4];
        bytes.copy_from_slice(&id.as_ref()[..4]);
        if rate == 0
            || u32::from_le_bytes(bytes) % rate != 0
            || self.windows.back().is_some_and(|&last| round <= last)
        {
            return false;
        }
        if self.windows.len() == HISTORY {
            self.windows.pop_front();
        }
        self.windows.push_back(round);
        true
    }
}

type PredictionConfig = Option<(std::net::SocketAddr, aptos_execution_probe::Publisher)>;
fn predictions() -> Option<&'static aptos_execution_probe::prediction::Predictions> {
    SERVICE.get()?.worker.as_ref()?.predictions.as_ref()
}
pub(crate) fn install(
    config: &ExecutionConfig,
    executor: &Arc<Executor>,
    prediction: PredictionConfig,
) {
    if !config.shadow_replay_enabled
        || config.shadow_replay_sample_rate == 0
        || config.shadow_replay_mode == ShadowReplayMode::Replay
    {
        return;
    }
    let (mode, worker) = if config.shadow_replay_mode == ShadowReplayMode::PayloadExecute {
        let Some(worker) = execute::Worker::new(config, executor, prediction) else {
            return;
        };
        ("payload_execute", Some(worker))
    } else {
        ("payload_prepare", None)
    };
    let service = Service {
        worker,
        executor: Arc::downgrade(executor),
        rate: config.shadow_replay_sample_rate,
        log_blocks: config.shadow_replay_log_blocks,
        width: config.shadow_replay_window.max(1),
        permits: Arc::new(Semaphore::new(8)),
        reports: Arc::new(Semaphore::new(128)),
        state: Mutex::new(State::default()),
    };
    if SERVICE.set(service).is_ok() {
        info!(
            "OBSERVER_D2_CONFIG mode={} sample_rate={} window={} max_pending=8 wait_ms=150",
            mode, config.shadow_replay_sample_rate, config.shadow_replay_window
        );
    }
}

pub(super) fn enabled() -> bool {
    SERVICE.get().is_some()
}

pub(crate) fn epoch(
    number: u64,
    validators: Arc<[AccountAddress]>,
    config: BlockExecutorConfigFromOnchain,
    aux_version: u8,
    supports_v3: bool,
) {
    let Some(s) = SERVICE.get() else { return };
    let Some(executor) = s.executor.upgrade() else {
        return;
    };
    let mut state = s.state.lock();
    state.clear(executor.shadow_generation());
    state.epoch = Some(Arc::new(Epoch {
        number,
        validators,
        config,
        aux_version,
        supports_v3,
    }));
}

pub(crate) fn reset() {
    if let Some(s) = SERVICE.get() {
        let mut state = s.state.lock();
        let tree = state.tree;
        state.clear(tree);
    }
}

pub(super) fn order(id: HashValue, at: Instant) {
    if let Some(s) = SERVICE.get() {
        let mut state = s.state.lock();
        let entry = state.entry(id);
        entry.order = Some(entry.order.map_or(at, |old| old.min(at)));
    }
}

pub(super) fn prepared(id: HashValue, limit: Option<u64>) {
    if let Some(s) = SERVICE.get() {
        s.state.lock().entry(id).limit = Some(limit);
    }
}

struct Sample {
    id: HashValue,
    parent: Option<HashValue>,
    round: u64,
    timestamp: u64,
    received: Instant,
    verified: Instant,
    limit: Option<u64>,
    gas: Option<u64>,
    tree: u64,
    result: OnceCell<Outcome<Prepared>>,
}

struct Prepared {
    ticket: Mutex<Option<Outcome<execute::Ticket>>>,
    ready: Instant,
    parent_done: Instant,
    shuffle_done: Instant,
    sig_done: Instant,
    prepare_start: Instant,
    snapshot_ready: Instant,
    version: u64,
    header: Header,
    users: Vec<(HashValue, bool)>,
    aux: Vec<AuxiliaryInfo>,
    config: Vec<u8>,
}

// The template deliberately retains neither random bytes nor decryption data.
struct Header {
    id: HashValue,
    epoch: u64,
    round: u64,
    timestamp: u64,
    proposer: AccountAddress,
    votes: Vec<u8>,
    failed: bool,
    random: bool,
    decryption: bool,
}

impl Header {
    fn from_txn(txn: &Verified) -> Option<Self> {
        let Transaction::BlockMetadataExt(BlockMetadataExt::V3(m)) = txn.borrow_into_inner() else {
            return None;
        };
        Some(Self {
            id: m.id,
            epoch: m.epoch,
            round: m.round,
            timestamp: m.timestamp_usecs,
            proposer: m.proposer,
            votes: m.previous_block_votes_bitvec.clone(),
            failed: !m.failed_proposer_indices.is_empty(),
            random: m.randomness.is_some(),
            decryption: m.decryption_payload.is_some(),
        })
    }
}

// Return true only when D2a also owns the P0 ordering work.
pub(super) fn verified(
    payload: &BlockPayload,
    received: Instant,
    verified: Instant,
    parent: Option<HashValue>,
    rules: Option<Rules>,
    p0: Option<Arc<OnceCell<Prediction>>>,
) -> bool {
    let Some(service) = SERVICE.get() else {
        return false;
    };
    let Some(executor) = service.executor.upgrade() else {
        return false;
    };
    let id = payload.block().id();
    let input = payload.transaction_payload();
    let (epoch, sample, notify) = {
        let mut state = service.state.lock();
        let tree = executor.shadow_generation();
        if tree != state.tree {
            state.clear(tree);
        }
        let Some(epoch) = state.epoch.clone().filter(|e| e.number == payload.epoch()) else {
            return false;
        };
        if !state.select(id, payload.round(), service.rate, service.width) {
            return false;
        }
        let entry = state.entry(id);
        if entry.completed || entry.sample.is_some() {
            return false;
        }
        let sample = Arc::new(Sample {
            id,
            parent,
            round: payload.round(),
            timestamp: payload.block().timestamp_usecs(),
            received,
            verified,
            limit: input.transaction_limit(),
            gas: input.gas_limit(),
            tree,
            result: OnceCell::new(),
        });
        entry.sample = Some(sample.clone());
        let weak = Arc::downgrade(&sample);
        // A payload that never becomes a formal block must not pin a result.
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let Some(old) = weak.upgrade() else { return };
            let mut state = service.state.lock();
            if let Some(entry) = state.entries.get_mut(&id) {
                if entry.sample.as_ref().is_some_and(|s| Arc::ptr_eq(s, &old)) {
                    entry.sample = None;
                    entry.expired = true;
                    drop(state);
                    info!(
                        "OBSERVER_D2_EXPIRED block={} round={}",
                        id.to_hex(),
                        old.round
                    );
                }
            }
        });
        let notify = parent.map(|p| state.entry(p).subscribe());
        (epoch, sample, notify)
    };
    let skip = |reason| {
        let _ = sample.result.set(Err(reason));
        false
    };
    let Some(notify) = notify else {
        return skip("no_parent");
    };
    let Some(rules) = rules.filter(|r| r.supports(epoch.number)) else {
        return skip("unsupported_rules");
    };
    if !epoch.supports_v3 || epoch.aux_version > 1 {
        return skip("unsupported_epoch");
    }
    let txns = input.transaction_slice();
    if txns.len() > 128
        || txns
            .iter()
            .map(SignedTransaction::txn_bytes_len)
            .sum::<usize>()
            > 2 << 20
    {
        return skip("oversize");
    }
    if txns.iter().any(SignedTransaction::is_encrypted_txn) {
        return skip("encrypted");
    }
    let Ok(permit) = service.permits.clone().try_acquire_owned() else {
        return skip("busy");
    };
    let txns = txns.to_vec();
    tokio::spawn(async move {
        let result = prepare(epoch, sample.clone(), notify, txns, rules, p0, permit).await;
        let _ = sample.result.set(result);
    });
    true
}

async fn prepare(
    epoch: Arc<Epoch>,
    sample: Arc<Sample>,
    mut notify: watch::Receiver<Option<Parent>>,
    txns: Vec<SignedTransaction>,
    rules: Rules,
    p0: Option<Arc<OnceCell<Prediction>>>,
    permit: OwnedSemaphorePermit,
) -> Outcome<Prepared> {
    let limit = sample.limit;
    let (mut users, start, shuffle_done, sig_done) = tokio::task::spawn_blocking(move || {
        let start = Instant::now();
        let ordered = rules.prepare(txns, limit, p0.as_deref());
        let shuffle_done = Instant::now();
        let users: Vec<Verified> = ordered
            .into_iter()
            .map(|t| Transaction::UserTransaction(t).into())
            .collect();
        (users, start, shuffle_done, Instant::now())
    })
    .await
    .map_err(|_| "prepare_worker")?;
    let budget = WAIT
        .checked_sub(sample.received.elapsed())
        .ok_or("prepare_timeout")?;
    let parent = tokio::time::timeout(budget, notify.wait_for(Option::is_some))
        .await
        .map_err(|_| "parent_timeout")?
        .map_err(|_| "parent_reset")?
        .clone()
        .ok_or("no_parent")?;
    tokio::task::spawn_blocking(move || {
        let template = parent.template.ok_or("no_v3_template")?;
        let (metadata, proposer) = metadata(&epoch, &sample, &template)?;
        let executor = SERVICE
            .get()
            .and_then(|s| s.executor.upgrade())
            .ok_or("executor_gone")?;
        if sample.received.elapsed() > WAIT {
            return Err("prepare_timeout");
        }
        let view = executor
            .shadow_parent_view(template.id, sample.tree)
            .ok_or("stale_parent")?;
        let snapshot_ready = Instant::now();
        let version = view.next_version();
        if OnchainPerBlockDecryptionKeyV2::fetch_config(&view)
            .map_err(|_| "epoch_read")?
            .is_none()
        {
            return Err("legacy_epoch");
        }
        // Same metadata inspection as PipelineBuilder::rand_txns_check, but
        // a private view and fail closed on lookup errors.
        let modules = CachedModuleView::new(view);
        for user in &users {
            let txn = user
                .borrow_into_inner()
                .try_as_signed_user_txn()
                .ok_or("not_user")?;
            if let TransactionExecutableRef::EntryFunction(entry) =
                txn.executable_ref().map_err(|_| "unknown_payload")?
            {
                let module = modules
                    .unmetered_get_deserialized_module(
                        entry.module().address(),
                        entry.module().name(),
                    )
                    .map_err(|_| "module_read")?
                    .ok_or("module_missing")?;
                if get_randomness_annotation_for_entry_function(entry, &module.metadata).is_some() {
                    return Err("randomness");
                }
            }
        }
        drop(modules);
        users.insert(0, Verified::from(Transaction::from(metadata)));
        let aux = build_auxiliary_info(&users, epoch.aux_version, Some(proposer));
        let header = Header::from_txn(&users[0]).ok_or("metadata")?;
        let onchain = epoch.config.with_block_gas_limit_override(sample.gas);
        let config = encode_config(onchain)?;
        if executor.shadow_generation() != sample.tree {
            return Err("reset");
        }
        let ready = Instant::now();
        if ready.duration_since(sample.received) > WAIT {
            return Err("prepare_timeout");
        }
        let identities = identity(&users[1..]);
        let ticket = SERVICE.get().and_then(|s| s.worker.as_ref()).map(|worker| {
            worker.submit(
                &sample,
                aptos_executor::block_executor::PredictionInput {
                    block: sample.id,
                    parent: template.id,
                    epoch: epoch.number,
                    generation: 0,
                    version,
                    config: onchain,
                    txns: users,
                    aux: aux.clone(),
                },
                permit,
            )
        });
        Ok(Prepared {
            ticket: Mutex::new(ticket),
            ready,
            parent_done: parent.done,
            shuffle_done,
            sig_done,
            prepare_start: start,
            snapshot_ready,
            version,
            header,
            users: identities,
            aux,
            config,
        })
    })
    .await
    .map_err(|_| "state_worker")?
}

fn identity(users: &[Verified]) -> Vec<(HashValue, bool)> {
    users.iter().map(|t| (t.hash(), t.is_valid())).collect()
}

fn encode_config(config: BlockExecutorConfigFromOnchain) -> Outcome<Vec<u8>> {
    bcs::to_bytes(&config).map_err(|_| "config_encoding")
}

fn metadata(epoch: &Epoch, sample: &Sample, parent: &Header) -> Outcome<(BlockMetadataExt, usize)> {
    if sample.parent != Some(parent.id)
        || parent.epoch != epoch.number
        || parent.round.checked_add(1) != Some(sample.round)
        || parent.proposer == AccountAddress::ZERO
        || sample.timestamp < parent.timestamp
    {
        return Err("invalid_template");
    }
    let proposer = epoch
        .validators
        .iter()
        .position(|a| *a == parent.proposer)
        .ok_or("unknown_author")?;
    if parent.votes.len() != epoch.validators.len().div_ceil(8) {
        return Err("invalid_bitvec");
    }
    Ok((
        BlockMetadataExt::new_v3(
            sample.id,
            epoch.number,
            sample.round,
            parent.proposer,
            parent.votes.clone(),
            vec![],
            sample.timestamp,
            None,
            None,
        ),
        proposer,
    ))
}

pub(crate) struct Formal {
    generation: u64,
    tree: u64,
    variant: &'static str,
    header: Option<Arc<Header>>,
    aux: Vec<AuxiliaryInfo>,
    config: BlockExecutorConfigFromOnchain,
}

pub(crate) fn formal_input(
    block: &Block,
    txns: &[Verified],
    aux: &[AuxiliaryInfo],
    config: BlockExecutorConfigFromOnchain,
) -> Option<Formal> {
    let service = SERVICE.get()?;
    let executor = service.executor.upgrade()?;
    let tree = executor.shadow_generation();
    let (generation, sampled) = {
        let mut state = service.state.lock();
        if state.epoch.as_ref()?.number != block.epoch() {
            return None;
        }
        if tree != state.tree {
            state.clear(tree);
        }
        // A missing first payload must not suppress the entire formal window.
        let sampled = state.select(block.id(), block.round(), service.rate, service.width);
        (state.generation, sampled)
    };
    let first = txns.first()?;
    Some(Formal {
        generation,
        tree,
        variant: first.borrow_into_inner().type_name(),
        header: Header::from_txn(first).map(Arc::new),
        aux: if sampled && aux.len() <= 130 {
            aux.to_vec()
        } else {
            vec![]
        },
        config,
    })
}

impl Formal {
    pub(crate) fn completed(
        self,
        block: &Block,
        start: Instant,
        done: Instant,
        users: &[Verified],
        gas: Option<u64>,
    ) {
        let Some(service) = SERVICE.get() else { return };
        let Some(executor) = service.executor.upgrade() else {
            return;
        };
        let id = block.id();
        let (position, sample, order, limit, expired, scan) = {
            let mut state = service.state.lock();
            if state.generation != self.generation || executor.shadow_generation() != self.tree {
                return;
            }
            let position = state.position(block.round(), service.width);
            let entry = state.entry(id);
            if entry.completed {
                return;
            }
            entry.completed = true;
            if position.is_some() && service.worker.as_ref().is_some_and(|w| w.auditing()) {
                // Install an independent cell before notifying children. Eviction
                // or reset detaches it even if an old scanner finishes later.
                entry.gap_step = Some(Arc::new(OnceCell::new()));
            }
            // Publish all parents, including those outside a sample window.
            entry.publish(Parent {
                done,
                template: self.header.clone(),
            });
            (
                position,
                entry.sample.take(),
                entry.order,
                entry.limit,
                entry.expired,
                entry.gap_step.clone(),
            )
        };
        let Some((window, pos)) = position else {
            return;
        };
        let formal = service
            .worker
            .as_ref()
            .and_then(|_| executor.shadow_output(id, self.tree));
        if let (Some(worker), Some(scan)) = (&service.worker, &scan) {
            worker.scan(
                scan.clone(),
                formal.as_ref(),
                aptos_executor::block_executor::GapScope {
                    epoch: block.epoch(),
                    generation: self.generation,
                    tree: self.tree,
                    window,
                },
                id,
                block.parent_id(),
                done,
            );
        }
        // Detect holes in the independent window manifest even with out-of-order reports.
        static SAMPLES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let sample_seq =
            predictions().map(|_| SAMPLES.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1);
        let sessions = predictions().map(|p| p.sessions());
        let stream_generation = predictions().map(|p| p.generation());
        let Ok(report_permit) = service.reports.clone().try_acquire_owned() else {
            info!(
                "OBSERVER_D2 {}",
                serde_json::json!({"generation":self.generation,"epoch":block.epoch(),"sample_seq":sample_seq,"formal_session_id":sessions.map(|s|s.1),"stream_generation":stream_generation,"delivery":"report_busy","bot_count":null,
                "block_id":id.to_hex(),"window_id":window,"window_pos":pos,"user_count":users.len(),"result":"report_busy"})
            );
            return;
        };
        let version = executor.shadow_formal_version(id, self.tree);
        let actual = if users.len() <= 128 {
            identity(users)
        } else {
            vec![]
        };
        let parent = block.parent_id();
        let epoch = block.epoch();
        let round = block.round();
        let count = users.len();
        let validators = block.validator_txns().map_or(0, |v| v.len());
        // No waiting for a late preparation. Freeze the outcome at formal
        // completion, even if the log task runs after a later block.
        let result = sample
            .as_ref()
            .map(|s| {
                s.result.get().map_or(Err("unfinished"), |r| {
                    r.as_ref().map_err(|e| *e).and_then(|p| {
                        if p.ready <= done {
                            Ok(())
                        } else {
                            Err("unfinished")
                        }
                    })
                })
            })
            .unwrap_or(Err(if expired {
                "expired"
            } else {
                "missing_payload"
            }));

        tokio::spawn(async move {
            // Formal execution never waits on a prediction. Only this bounded
            // reporting task joins the two possible arrival orders.
            let mut pending = match (&service.worker, &sample, result) {
                (Some(_), Some(s), Ok(())) => execute::receive(s).await,
                (_, _, Err(reason)) => Err(reason),
                _ => Err("disabled"),
            };
            tokio::task::spawn_blocking(move || {
                let _report_permit = report_permit;
                let mut row = serde_json::json!({
                    "generation":self.generation,"tree_generation":self.tree,"epoch":epoch,"round":round,
                    "block_id":id.to_hex(),"parent_id":parent.to_hex(),"window_id":window,"window_pos":pos,
                    "user_count":count,"validator_count":validators,"variant":self.variant,
                    "randomness_present":self.header.as_ref().map(|m|m.random),
                    "decryption_present":self.header.as_ref().map(|m|m.decryption),
                    "failed_authors":self.header.as_ref().map(|m|m.failed),
                    "formal_us":delta(done,start),"result":result.err().unwrap_or("unsupported_actual")
                });
                if let Some(scan) = scan {
                    execute::report_scan(&mut row, &scan);
                }
                if let Some(s) = &sample {
                    let time = |t| delta(t, s.received);
                    let parent_match = s.parent == Some(parent);
                    let limit_match = limit == Some(s.limit);
                    let gas_match = gas == s.gas;
                    let timing = serde_json::json!({
                        "verified_us":time(s.verified),"order_us":order.map(time),"start_us":time(start),
                        "done_us":time(done),"parent_match":parent_match,
                        "limit_match":limit_match,"gas_match":gas_match
                    });
                    merge(&mut row, timing);
                    if let (Ok(()), Some(Ok(p))) = (result, s.result.get()) {
                        let before = order.is_some_and(|o| p.ready < o);
                        let order_match =
                            p.users.iter().map(|t| t.0).eq(actual.iter().map(|t| t.0))
                                && actual.len() == count;
                        let signatures_match = order_match && p.users == actual;
                        let version_match = version == Some(p.version);
                        let config_match =
                            encode_config(self.config).is_ok_and(|bytes| p.config == bytes);
                        let persisted_match = p.aux.len() == self.aux.len()
                            && p.aux
                                .iter()
                                .zip(&self.aux)
                                .all(|(a, b)| a.persisted_info() == b.persisted_info());
                        let proposer_index_match = p.aux.len() == self.aux.len()
                            && p.aux.iter().zip(&self.aux).all(|(a, b)| {
                                a.ephemeral_info().as_ref().map(|v| v.proposer_index)
                                    == b.ephemeral_info().as_ref().map(|v| v.proposer_index)
                            });
                        let header = self.header.as_ref();
                        let author = header.is_some_and(|h| h.proposer == p.header.proposer);
                        let votes = header.is_some_and(|h| h.votes == p.header.votes);
                        let fields = header.is_some_and(|h| {
                            h.timestamp == p.header.timestamp
                                && h.id == p.header.id
                                && h.round == p.header.round
                                && h.epoch == p.header.epoch
                        });
                        let supported = validators == 0
                            && header.is_some_and(|h| !h.random && !h.decryption && !h.failed);
                        let compatible = parent_match
                            && limit_match
                            && gas_match
                            && signatures_match
                            && version_match
                            && config_match
                            && persisted_match
                            && fields;
                        let exact =
                            compatible && supported && author && votes && proposer_index_match;
                        let status = classify(supported, compatible, exact, order, p.ready);
                        merge(
                            &mut row,
                            serde_json::json!({
                                "result":status,"ready_us":time(p.ready),"parent_done_us":time(p.parent_done),
                                "snapshot_ready_us":time(p.snapshot_ready),"prepare_queue_us":delta(p.prepare_start,s.verified),
                                "shuffle_done_us":time(p.shuffle_done),"sig_verify_us":delta(p.sig_done,p.shuffle_done),
                                "sig_done_us":time(p.sig_done),"lead_start_us":delta(start,p.ready),
                                "lead_order_us":order.map(|o|delta(o,p.ready)),"budget_us":delta(done,p.ready),
                                "before_order":before,"order_match":order_match,"signatures_match":signatures_match,
                                "version_match":version_match,"config_match":config_match,"persisted_match":persisted_match,
                                "proposer_index_match":proposer_index_match,"author_match":author,"votes_match":votes,
                                "header_fields_match":fields,"exact":exact,"compatible":compatible
                            }),
                        );
                    }
                }
                if let Some(worker) = &service.worker {
                    row["bot_count"] = serde_json::json!(worker.formal_count(formal.as_ref()));
                    let receipt = pending.as_mut().ok().and_then(|p| p.receipt.take());
                    if let Some((prediction_session, formal_session)) = sessions {
                        merge(
                            &mut row,
                            serde_json::json!({"sample_seq":sample_seq,"prediction_session_id":prediction_session,"formal_session_id":formal_session,
                         "stream_generation":stream_generation,"candidate_id":receipt.as_ref().map(|r|r.id()),
                         "delivery":pending.as_ref().map(|p|p.delivery).unwrap_or("no_candidate")}),
                        );
                    }
                    let status = match &sample {
                        Some(s) => worker
                            .compare(
                                &mut row,
                                pending,
                                formal,
                                s,
                                self.generation,
                                order,
                                start,
                                done,
                            )
                            .unwrap_or_else(|e| e),
                        None => "missing_payload",
                    };
                    row["execution"] = serde_json::json!(status);
                    if let Some(r) = receipt {
                        r.finish(status, &row);
                    }
                }
                if service.log_blocks || row["user_match"] == false || row["bot_match"] == false {
                    info!("OBSERVER_D2 {}", row);
                }
            });
        });
    }
}

fn classify(
    supported: bool,
    compatible: bool,
    exact: bool,
    order: Option<Instant>,
    ready: Instant,
) -> &'static str {
    if !supported {
        "unsupported_actual"
    } else if !compatible {
        "input_mismatch"
    } else if let Some(order) = order {
        if ready >= order {
            "late"
        } else if exact {
            "ready_exact"
        } else {
            "ready_approx"
        }
    } else {
        "missing_order"
    }
}

fn merge(target: &mut serde_json::Value, source: serde_json::Value) {
    if let (Some(target), serde_json::Value::Object(fields)) = (target.as_object_mut(), source) {
        target.extend(fields);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn positions_are_stable_across_gaps_duplicates_and_epoch_reset() {
        let mut state = State::default();
        let hit = HashValue::zero();
        let miss = HashValue::new([1; 32]);
        assert!(!state.select(miss, 99, 512, 64));
        assert!(state.select(hit, 100, 512, 64));
        assert!(state.select(miss, 163, 512, 64));
        assert!(state.select(hit, 101, 512, 64));
        assert_eq!(state.position(101, 64), Some((100, 2)));
        assert_eq!(state.position(163, 64), Some((100, 64)));
        assert!(!state.select(hit, 99, 512, 64));
        assert!(!state.select(miss, 164, 512, 64));
        assert_eq!(state.windows.len(), 1);
        state.clear(9);
        assert_eq!(state.position(163, 64), None);
        assert_eq!(state.generation, 1);
    }

    #[tokio::test]
    async fn parent_notifications_cover_both_arrival_orders_and_reset() {
        let mut state = State::default();
        let id = HashValue::zero();
        let t = Instant::now();
        let mut waiting = state.entry(id).subscribe();
        state.entry(id).publish(Parent {
            done: t,
            template: None,
        });
        assert_eq!(
            waiting
                .wait_for(Option::is_some)
                .await
                .unwrap()
                .as_ref()
                .unwrap()
                .done,
            t
        );
        let early = state.entry(id).subscribe();
        assert_eq!(early.borrow().as_ref().unwrap().done, t);
        let mut stale = state.entry(HashValue::new([1; 32])).subscribe();
        state.clear(1);
        assert!(stale.wait_for(Option::is_some).await.is_err());
    }

    #[test]
    fn template_preserves_child_fields_and_drops_parent_secrets() {
        let author = AccountAddress::ONE;
        let epoch = Epoch {
            number: 5,
            validators: Arc::from([author]),
            config: BlockExecutorConfigFromOnchain::new_no_block_limit(),
            aux_version: 1,
            supports_v3: true,
        };
        let mut parent = Header {
            id: HashValue::zero(),
            epoch: 5,
            round: 1,
            timestamp: 111,
            proposer: author,
            votes: vec![128],
            failed: true,
            random: true,
            decryption: true,
        };
        let now = Instant::now();
        let sample = Sample {
            id: HashValue::new([1; 32]),
            parent: Some(parent.id),
            round: 2,
            timestamp: 222,
            received: now,
            verified: now,
            limit: None,
            gas: None,
            tree: 0,
            result: OnceCell::new(),
        };
        let (m, index) = metadata(&epoch, &sample, &parent).unwrap();
        let first = Verified::from(Transaction::from(m));
        let header = Header::from_txn(&first).unwrap();
        assert_eq!(
            (header.id, header.round, header.timestamp),
            (sample.id, 2, 222)
        );
        assert!(!header.failed && !header.random && !header.decryption);
        assert_eq!(header.votes, parent.votes);
        assert_eq!(index, 0);
        parent.votes.clear();
        assert_eq!(
            metadata(&epoch, &sample, &parent).unwrap_err(),
            "invalid_bitvec"
        );
        parent.epoch = 4;
        assert_eq!(
            metadata(&epoch, &sample, &parent).unwrap_err(),
            "invalid_template"
        );
    }

    #[test]
    fn strict_deadline_and_unsupported_fields_never_count_as_ready() {
        let t = Instant::now();
        let after = t + Duration::from_millis(1);
        assert_eq!(classify(true, true, true, Some(after), t), "ready_exact");
        assert_eq!(classify(true, true, false, Some(after), t), "ready_approx");
        assert_eq!(classify(true, true, true, Some(t), t), "late");
        assert_eq!(classify(true, true, true, Some(t), after), "late");
        assert_eq!(classify(true, true, true, None, t), "missing_order");
        assert_eq!(
            classify(false, true, false, Some(after), t),
            "unsupported_actual"
        );
        assert_eq!(
            classify(true, false, false, Some(after), t),
            "input_mismatch"
        );
    }
}
