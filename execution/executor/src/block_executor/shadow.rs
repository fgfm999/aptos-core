// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

//! P1a. Replay the exact prepared input after successful execution. Block-STM
//! has process-global speculative logs, so even a second VM instance in the
//! node would not isolate the two executions. Only the node holds a DB view.
//! Never send the child's results to the execution tree or the probe.

use anyhow::{ensure, Result};
use aptos_block_executor::txn_provider::default::DefaultTxnProvider;
use aptos_config::config::ExecutionConfig;
use aptos_crypto::HashValue;
use aptos_executor_types::execution_output::ExecutionOutput;
use aptos_infallible::Mutex;
use aptos_logger::prelude::*;
use aptos_storage_interface::state_store::state_view::cached_state_view::CachedStateView;
use aptos_types::{
    block_executor::{
        config::BlockExecutorConfigFromOnchain, partitioner::ExecutableTransactions,
        transaction_slice_metadata::TransactionSliceMetadata,
    },
    state_store::{
        state_key::StateKey, state_slot::StateSlot, state_storage_usage::StateStorageUsage,
        StateViewId, StateViewResult, TStateView,
    },
    transaction::{
        signature_verified_transaction::SignatureVerifiedTransaction, AuxiliaryInfo,
        BlockEndInfoExt, BlockEpiloguePayload, EphemeralAuxiliaryInfo, PersistedAuxiliaryInfo,
        Transaction, TransactionAuxiliaryData, TransactionOutput, TransactionStatus,
    },
};
use aptos_vm::{aptos_vm::AptosVMBlockExecutor, VMBlockExecutor};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    io::{Read, Write},
    os::unix::{io::OwnedFd, net::UnixStream},
    process::{Command, Stdio},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

pub const WORKER_ARG: &str = "--observer-shadow-replay-worker";
const MAX_FRAME: usize = 32 << 20;
const TIMEOUT: Duration = Duration::from_secs(if cfg!(debug_assertions) { 30 } else { 5 });

fn send(w: &mut impl Write, value: &impl Serialize) -> Result<()> {
    let bytes = bcs::to_bytes(value)?;
    ensure!(bytes.len() <= MAX_FRAME, "oversize frame");
    w.write_all(&(bytes.len() as u32).to_le_bytes())?;
    w.write_all(&bytes)?;
    w.flush()?;
    Ok(())
}

fn recv<T: DeserializeOwned>(r: &mut impl Read) -> Result<T> {
    let mut len = [0; 4];
    r.read_exact(&mut len)?;
    let n = u32::from_le_bytes(len) as usize;
    ensure!(n <= MAX_FRAME, "oversize frame");
    let mut bytes = vec![0; n];
    r.read_exact(&mut bytes)?;
    Ok(bcs::from_bytes(&bytes)?)
}

#[derive(Serialize, Deserialize)]
struct Input {
    block: HashValue,
    parent: HashValue,
    config: BlockExecutorConfigFromOnchain,
    txns: Vec<SignatureVerifiedTransaction>,
    aux: Vec<(PersistedAuxiliaryInfo, Option<u64>)>,
    version: u64,
    usage: StateStorageUsage,
}

#[derive(Serialize, Deserialize)]
struct Output {
    vm_us: u64,
    peak_rss_kib: Option<u64>,
    cpu_ticks: Option<u64>,
    probe_bcs: Vec<Vec<u8>>,
    epilogue: Option<Transaction>,
    // TBlockEndInfoExt serializes only its persistent fields in V1.
    epilogue_hot_keys: Option<std::collections::BTreeSet<StateKey>>,
    outputs: Vec<TransactionOutput>,
    // TransactionOutput BCS omits diagnostic data. Compare it separately.
    diagnostics: Vec<TransactionAuxiliaryData>,
}

#[derive(Serialize, Deserialize)]
enum Message {
    Read(StateKey),
    Done(Box<Output>),
}

struct Snapshot<R, W> {
    id: HashValue,
    version: u64,
    usage: StateStorageUsage,
    io: Mutex<(R, W)>,
}

impl<R: Read, W: Write> TStateView for Snapshot<R, W> {
    type Key = StateKey;
    fn id(&self) -> StateViewId {
        StateViewId::BlockExecution { block_id: self.id }
    }
    fn next_version(&self) -> u64 {
        self.version
    }
    fn get_usage(&self) -> StateViewResult<StateStorageUsage> {
        Ok(self.usage)
    }
    fn get_state_slot(&self, key: &StateKey) -> StateViewResult<StateSlot> {
        let mut io = self.io.lock();
        send(&mut io.1, &Message::Read(key.clone()))?;
        Ok(recv(&mut io.0)?)
    }
}

// The worker is a short-lived invocation of the same binary. No node startup,
// keys, writable storage, network listener, ledger update or commit callbacks.
pub fn worker(configure: impl FnOnce(ExecutionConfig)) -> Result<()> {
    let mut r = std::io::stdin();
    configure(recv(&mut r)?);
    execute::<AptosVMBlockExecutor>(r, std::io::stdout())
}

fn execute<V: VMBlockExecutor>(mut r: impl Read + Send, w: impl Write + Send) -> Result<()> {
    let input: Input = recv(&mut r)?;
    let view = Snapshot {
        id: input.block,
        version: input.version,
        usage: input.usage,
        io: Mutex::new((r, w)),
    };
    let aux = input
        .aux
        .into_iter()
        .map(|(p, e)| {
            AuxiliaryInfo::new(
                p,
                e.map(|proposer_index| EphemeralAuxiliaryInfo { proposer_index }),
            )
        })
        .collect();
    let provider = DefaultTxnProvider::new(input.txns, aux);
    let vm = V::new();
    let start = Instant::now();
    let (mut outputs, epilogue) = vm
        .execute_block(
            &provider,
            &view,
            input.config,
            TransactionSliceMetadata::block(input.parent, input.block),
        )?
        .into_inner();
    let vm_us = start.elapsed().as_micros() as u64;
    if input.config.hotness_in_epilogue() {
        for output in &mut outputs {
            output.convert_write_set_to_v1();
        }
    }
    // Preserve the exact probe encoding before transporting V0 write sets
    // as V1. V0 serde drops hotness and native trading extensions.
    let probe_bcs = outputs
        .iter()
        .map(bcs::to_bytes)
        .collect::<Result<Vec<_>, _>>()?;
    for output in &mut outputs {
        output.convert_write_set_to_v1();
    }
    let diagnostics = outputs.iter().map(|o| o.auxiliary_data().clone()).collect();
    // The worker handles one block, so Linux process totals include VM
    // startup and all execution threads. Other platforms report unavailable.
    let peak_rss_kib = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("VmHWM:"))?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        });
    let cpu_ticks = std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|s| {
            let mut fields = s.rsplit_once(')')?.1.split_whitespace();
            let user = fields.nth(11)?.parse::<u64>().ok()?;
            user.checked_add(fields.next()?.parse().ok()?)
        });
    let epilogue = epilogue.map(|t| t.into_inner());
    let epilogue_hot_keys = match &epilogue {
        Some(Transaction::BlockEpilogue(payload @ BlockEpiloguePayload::V1 { .. })) => {
            payload.try_get_keys_to_make_hot().cloned()
        },
        _ => None,
    };
    let result = Output {
        vm_us,
        peak_rss_kib,
        cpu_ticks,
        probe_bcs,
        outputs,
        diagnostics,
        epilogue,
        epilogue_hot_keys,
    };
    send(&mut view.io.lock().1, &Message::Done(Box::new(result)))?;
    Ok(())
}

fn exchange(
    stream: &mut UnixStream,
    input: &Input,
    view: &CachedStateView,
) -> Result<(Box<Output>, usize)> {
    let start = Instant::now();
    send(stream, input)?;
    let mut reads = 0;
    loop {
        ensure!(start.elapsed() < TIMEOUT, "replay deadline");
        match recv(stream)? {
            Message::Read(key) => {
                reads += 1;
                send(stream, &view.get_state_slot(&key)?)?;
            },
            Message::Done(mut result) => {
                if let Some(Transaction::BlockEpilogue(BlockEpiloguePayload::V1 {
                    block_end_info,
                    ..
                })) = &mut result.epilogue
                {
                    let keys = result
                        .epilogue_hot_keys
                        .take()
                        .ok_or_else(|| anyhow::anyhow!("missing epilogue hot keys"))?;
                    *block_end_info = BlockEndInfoExt::new(block_end_info.to_persistent(), keys);
                }
                return Ok((result, reads));
            },
        }
    }
}

fn replay(
    executable: &std::path::Path,
    config: &ExecutionConfig,
    input: &Input,
    view: &CachedStateView,
) -> Result<(Box<Output>, usize)> {
    let (mut stream, remote) = UnixStream::pair()?;
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    let mut child = Command::new(executable)
        .arg(WORKER_ARG)
        .stdin(Stdio::from(OwnedFd::from(remote.try_clone()?)))
        .stdout(Stdio::from(OwnedFd::from(remote)))
        .spawn()?;
    let result = send(&mut stream, config).and_then(|()| exchange(&mut stream, input, view));
    // A complete Done frame is the last action. Also reap a stuck or failed VM.
    let _ = child.kill();
    child.wait()?;
    result
}

// Formal output is partitioned. Walk each partition in original input order,
// including discarded transactions and the retry suffix. Never join by hash.
fn compare(input: &Input, formal: &ExecutionOutput, shadow: &Output) -> Result<()> {
    let n = input.txns.len() + usize::from(shadow.epilogue.is_some());
    ensure!(formal.first_version == input.version, "version");
    ensure!(
        shadow.outputs.len() == n
            && shadow.probe_bcs.len() == n
            && shadow.diagnostics.len() == n
            && n == formal.to_commit.len() + formal.to_discard.len() + formal.to_retry.len(),
        "length"
    );
    let mut keep = formal.to_commit.iter();
    let mut discard = formal.to_discard.iter();
    let mut retry = formal.to_retry.iter();
    for (idx, (txn, output)) in input
        .txns
        .iter()
        .map(|t| t.borrow_into_inner())
        .chain(shadow.epilogue.iter())
        .zip(&shadow.outputs)
        .enumerate()
    {
        if idx < input.txns.len() {
            ensure!(
                formal.statuses_for_input_txns.get(idx) == Some(output.status()),
                "status index={idx}"
            );
        }
        let row = match output.status() {
            TransactionStatus::Keep(_) => keep.next(),
            TransactionStatus::Discard(_) => discard.next(),
            TransactionStatus::Retry => retry.next(),
        };
        let (expected, actual, aux) =
            row.ok_or_else(|| anyhow::anyhow!("partition index={idx}"))?;
        ensure!(txn == expected, "transaction index={idx}");
        if idx < input.aux.len() {
            ensure!(&input.aux[idx].0 == aux, "aux index={idx}");
        }
        ensure!(actual.status() == output.status(), "status index={idx}");
        ensure!(actual.gas_used() == output.gas_used(), "gas index={idx}");
        ensure!(actual.events() == output.events(), "events index={idx}");
        ensure!(
            &actual.write_set().clone().into_v1() == output.write_set(),
            "write_set index={idx}"
        );
        ensure!(
            actual.auxiliary_data() == &shadow.diagnostics[idx],
            "diagnostics index={idx}"
        );
        ensure!(
            bcs::to_bytes(actual)? == shadow.probe_bcs[idx],
            "bcs index={idx}"
        );
    }
    Ok(())
}

pub(super) type Hook<'a> = (&'a Arc<Replay>, &'a mut Option<(Capture, ExecutionOutput)>);

pub(super) struct Replay {
    config: ExecutionConfig,
    queue: std::sync::mpsc::SyncSender<(Capture, ExecutionOutput, Instant)>,
    busy: AtomicBool,
    stopped: AtomicBool,
    generation: AtomicU64,
}

pub(super) struct Capture {
    replay: Arc<Replay>,
    generation: u64,
    input: Input,
    view: CachedStateView,
    capture_us: u64,
}

impl Drop for Capture {
    fn drop(&mut self) {
        self.replay.busy.store(false, Ordering::Release);
    }
}

impl Replay {
    pub(super) fn new(mut config: ExecutionConfig) -> Arc<Self> {
        config.genesis = None;
        config.genesis_waypoint = None;
        config.genesis_file_location.clear();
        let (queue, rx) = std::sync::mpsc::sync_channel::<(Capture, ExecutionOutput, Instant)>(1);
        let worker = std::thread::Builder::new()
            .name("observer-replay".into())
            .spawn(move || {
                for (job, formal, queued) in rx {
                    job.run(formal, queued);
                }
            });
        if let Err(error) = &worker {
            warn!("OBSERVER_SHADOW result=spawn_error reason={}", error);
        }
        Arc::new(Self {
            queue,
            config,
            busy: AtomicBool::new(false),
            stopped: AtomicBool::new(worker.is_err()),
            generation: AtomicU64::new(0),
        })
    }

    pub(super) fn invalidate(&self) {
        self.generation.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn capture(
        self: &Arc<Self>,
        block: HashValue,
        parent: HashValue,
        config: BlockExecutorConfigFromOnchain,
        txns: &ExecutableTransactions,
        aux: &[AuxiliaryInfo],
        snapshot: impl FnOnce() -> Result<CachedStateView>,
    ) -> Option<Capture> {
        let rate = self.config.shadow_replay_sample_rate;
        let sample = u32::from_le_bytes(block.as_ref()[..4].try_into().ok()?);
        if rate == 0 || sample % rate != 0 || self.stopped.load(Ordering::Acquire) {
            return None;
        }
        let start = Instant::now();
        let ExecutableTransactions::Unsharded(txns) = txns else {
            return None;
        };
        let users = txns
            .iter()
            .filter_map(|t| t.borrow_into_inner().try_as_signed_user_txn());
        if users.clone().next().is_none() {
            info!("OBSERVER_SHADOW block={} result=empty", block.to_hex());
            return None;
        }
        if users.clone().any(|t| t.is_encrypted_txn()) {
            info!("OBSERVER_SHADOW block={} result=encrypted", block.to_hex());
            return None;
        }
        if txns.len() > 130
            || users.clone().count() > 128
            || users.map(|t| t.txn_bytes_len()).sum::<usize>() > 2 << 20
        {
            info!("OBSERVER_SHADOW block={} result=oversize", block.to_hex());
            return None;
        }
        if self.busy.swap(true, Ordering::AcqRel) {
            info!("OBSERVER_SHADOW block={} result=busy", block.to_hex());
            return None;
        }
        let Ok((view, usage)) = snapshot().and_then(|v| {
            let usage = v.get_usage()?;
            Ok((v, usage))
        }) else {
            self.busy.store(false, Ordering::Release);
            warn!(
                "OBSERVER_SHADOW block={} result=snapshot_error",
                block.to_hex()
            );
            return None;
        };
        let input = Input {
            block,
            parent,
            config,
            txns: txns.clone(),
            aux: aux
                .iter()
                .map(|a| {
                    (
                        *a.persisted_info(),
                        a.ephemeral_info().map(|e| e.proposer_index),
                    )
                })
                .collect(),
            version: view.next_version(),
            usage,
        };
        Some(Capture {
            replay: self.clone(),
            generation: self.generation.load(Ordering::Relaxed),
            input,
            view,
            capture_us: start.elapsed().as_micros() as u64,
        })
    }
}

impl Capture {
    pub(super) fn submit(self, formal: ExecutionOutput) {
        let block = self.input.block;
        let runner = self.replay.clone();
        if runner
            .queue
            .try_send((self, formal, Instant::now()))
            .is_err()
        {
            runner.stopped.store(true, Ordering::Release);
            warn!(
                "OBSERVER_SHADOW block={} result=queue_error stopped=true",
                block.to_hex()
            );
        }
    }

    fn run(&self, formal: ExecutionOutput, queued: Instant) {
        let start = Instant::now();
        let block = self.input.block;
        let result = std::env::current_exe()
            .map_err(anyhow::Error::from)
            .and_then(|exe| replay(&exe, &self.replay.config, &self.input, &self.view));
        let replay_us = start.elapsed().as_micros();
        if self.replay.generation.load(Ordering::Relaxed) != self.generation {
            info!("OBSERVER_SHADOW block={} result=reset", block.to_hex());
            return;
        }
        let (output, reads) = match result {
            Ok(value) => value,
            Err(e) => {
                self.replay.stopped.store(true, Ordering::Release);
                warn!(
                    "OBSERVER_SHADOW block={} result=worker_error stopped=true reason={}",
                    block.to_hex(),
                    e
                );
                return;
            },
        };
        let comparison = compare(&self.input, &formal, &output);
        let compare_us = start.elapsed().as_micros().saturating_sub(replay_us);
        let status = if comparison.is_ok() {
            "match"
        } else {
            "mismatch"
        };
        let metadata = self
            .input
            .txns
            .first()
            .map(|t| t.borrow_into_inner().type_name())
            .unwrap_or("empty");
        let users = self
            .input
            .txns
            .iter()
            .filter(|t| t.borrow_into_inner().try_as_signed_user_txn().is_some())
            .count();
        info!("OBSERVER_SHADOW block={} parent={} result={} metadata={} inputs={} users={} keep={} discard={} retry={} capture_us={} queue_us={} vm_us={} replay_us={} reads={} compare_us={} peak_rss_kib={} cpu_ticks={}",
            block.to_hex(),self.input.parent.to_hex(),status,metadata,self.input.txns.len(),users,
            formal.to_commit.len(),formal.to_discard.len(),formal.to_retry.len(),self.capture_us,
            start.duration_since(queued).as_micros(),output.vm_us,replay_us,reads,compare_us,output.peak_rss_kib.unwrap_or_default(),output.cpu_ticks.unwrap_or_default());
        if let Err(e) = comparison {
            self.replay.stopped.store(true, Ordering::Release);
            warn!("OBSERVER_SHADOW_STOP block={} reason={}", block.to_hex(), e);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aptos_cached_packages::aptos_stdlib;
    use aptos_crypto::PrivateKey;
    use aptos_executor_test_helpers::{gen_block_id, get_test_signed_transaction};
    use aptos_executor_types::BlockExecutorTrait;
    use aptos_types::{
        account_config::aptos_test_root_address,
        block_executor::partitioner::ExecutableBlock,
        block_metadata::BlockMetadata,
        test_helpers::transaction_test_helpers::{block, TEST_BLOCK_EXECUTOR_ONCHAIN_CONFIG},
        transaction::WriteSetPayload,
    };

    #[test]
    fn disabled_sampling_does_not_open_a_snapshot() {
        let runner = Replay::new(ExecutionConfig::default());
        assert_eq!(runner.config.shadow_replay_sample_rate, 0);
        assert!(runner
            .capture(
                gen_block_id(0),
                gen_block_id(1),
                TEST_BLOCK_EXECUTOR_ONCHAIN_CONFIG,
                &ExecutableTransactions::Unsharded(vec![]),
                &[],
                || panic!()
            )
            .is_none());
    }

    #[test]
    fn reject_truncated_or_oversize_frames() {
        assert!(recv::<Input>(&mut &u32::MAX.to_le_bytes()[..]).is_err());
        assert!(recv::<Input>(&mut &10u32.to_le_bytes()[..]).is_err());
    }

    // Set APTOS_SHADOW_TEST_BINARY to also exercise the actual aptos-node worker entry point.
    #[test]
    fn replay_real_block_and_detect_tampering() {
        let path = aptos_temppath::TempPath::new();
        path.create_as_dir().unwrap();
        let (genesis, validators) =
            aptos_vm_genesis::test_genesis_change_set_and_validators(Some(1));
        let db = aptos_storage_interface::DbReaderWriter::new(aptos_db::AptosDB::new_for_test(
            path.path(),
        ));
        let genesis = Transaction::GenesisTransaction(WriteSetPayload::Direct(genesis));
        let waypoint =
            crate::db_bootstrapper::generate_waypoint::<AptosVMBlockExecutor>(&db, &genesis)
                .unwrap();
        crate::db_bootstrapper::maybe_bootstrap::<AptosVMBlockExecutor>(&db, &genesis, waypoint)
            .unwrap();
        let executor =
            crate::block_executor::BlockExecutor::<AptosVMBlockExecutor>::new(db.clone());
        let parent = executor.committed_block_id();
        let id = gen_block_id(1);
        let author = validators[0].data.owner_address;
        let key = &aptos_vm_genesis::GENESIS_KEYPAIR.0;
        let mint = get_test_signed_transaction(
            aptos_test_root_address(),
            0,
            key.clone(),
            key.public_key(),
            Some(aptos_stdlib::aptos_coin_mint(author, 1_000_000)),
        );
        let metadata = Transaction::BlockMetadata(BlockMetadata::new(
            id,
            1,
            1,
            author,
            vec![0],
            vec![],
            1_000_000,
        ));
        let block: ExecutableBlock = (id, block(vec![metadata, mint.clone(), mint])).into();
        let config = TEST_BLOCK_EXECUTOR_ONCHAIN_CONFIG;
        let runner = Replay::new(ExecutionConfig {
            shadow_replay_sample_rate: 1,
            ..Default::default()
        });
        let job = runner
            .capture(
                id,
                parent,
                config,
                &block.transactions,
                &block.auxiliary_info,
                || Ok(executor.state_view(parent)?),
            )
            .unwrap();
        assert!(runner
            .capture(
                id,
                parent,
                config,
                &block.transactions,
                &block.auxiliary_info,
                || panic!()
            )
            .is_none());
        executor
            .execute_and_update_state(block, parent, config)
            .unwrap();
        let formal = executor
            .inner
            .read()
            .as_ref()
            .unwrap()
            .block_tree
            .get_block(id)
            .unwrap()
            .output
            .execution_output
            .clone();
        let (mut output, reads) = if let Some(bin) = std::env::var_os("APTOS_SHADOW_TEST_BINARY") {
            replay(
                std::path::Path::new(&bin),
                &runner.config,
                &job.input,
                &job.view,
            )
            .unwrap()
        } else {
            let (mut node, vm) = UnixStream::pair().unwrap();
            let handle = std::thread::spawn(move || {
                execute::<AptosVMBlockExecutor>(vm.try_clone().unwrap(), vm)
            });
            let result = exchange(&mut node, &job.input, &job.view).unwrap();
            handle.join().unwrap().unwrap();
            result
        };
        assert!(reads > 0);
        assert_eq!(formal.to_discard.len(), 1);
        assert!(formal.to_commit.transaction_outputs[1]
            .status()
            .as_kept_status()
            .unwrap()
            .is_success());
        assert_eq!(
            formal.to_commit.transactions.last(),
            output.epilogue.as_ref()
        );
        compare(&job.input, &formal, &output).unwrap();
        output.outputs[1] = TransactionOutput::new_empty_success();
        assert!(compare(&job.input, &formal, &output).is_err());
        output.outputs.pop();
        assert!(compare(&job.input, &formal, &output).is_err());
        assert_eq!(db.reader.get_latest_ledger_info_version().unwrap(), 0);
        drop(job);
        assert!(!runner.busy.load(Ordering::Acquire));
    }
}
