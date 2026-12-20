// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

//! PFN diagnostic replay. The only input from storage is an independent read
//! view of the formal block's parent. Never insert replay output into the tree,
//! publish it, or call ledger/state-update workflows on the replay thread.

use anyhow::{ensure, Result};
use aptos_block_executor::txn_provider::{default::DefaultTxnProvider, TxnProvider};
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
    state_store::StateView,
    transaction::{
        signature_verified_transaction::SignatureVerifiedTransaction, AuxiliaryInfo, Transaction,
        TransactionOutput, TransactionStatus,
    },
};
use aptos_vm::aptos_vm::ShadowBlockExecutor;
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, Arc,
    },
    time::{Duration, Instant},
};

const HOLD_BUDGET: Duration = Duration::from_millis(100);

struct Input {
    block: HashValue,
    parent: HashValue,
    config: BlockExecutorConfigFromOnchain,
    provider: DefaultTxnProvider<SignatureVerifiedTransaction, AuxiliaryInfo>,
    version: u64,
    epoch: u64,
}

struct Output {
    epilogue: Option<Transaction>,
    outputs: Vec<TransactionOutput>,
    vm_time: Duration,
}

// A single owner, no sharing of the formal module manager, no set_* VM globals.
// A skipped block must break cache continuity even in a continuous sample window.
#[derive(Default)]
struct Engine {
    cached: Option<(u64, u64, HashValue, ShadowBlockExecutor)>,
}

impl Engine {
    fn execute(
        &mut self,
        input: &Input,
        view: &(impl StateView + Sync),
        generation: u64,
        concurrency: usize,
    ) -> Result<(Output, bool)> {
        let cached = self
            .cached
            .take()
            .filter(|(g, e, _, _)| (*g, *e) == (generation, input.epoch));
        // Pass the real parent to check_ready even after a sampling gap. It
        // flushes modules and layouts when the previous child does not match.
        let (executor, consecutive) = match cached {
            Some((_, _, id, executor)) => (executor, id == input.parent),
            None => (ShadowBlockExecutor::new(concurrency), false),
        };
        let start = Instant::now();
        let (mut outputs, epilogue) = executor
            .execute_block(
                &input.provider,
                view,
                input.config,
                TransactionSliceMetadata::block(input.parent, input.block),
            )?
            .into_inner();
        let vm_time = start.elapsed();
        if input.config.hotness_in_epilogue() {
            for output in &mut outputs {
                output.convert_write_set_to_v1();
            }
        }
        self.cached = Some((generation, input.epoch, input.block, executor));
        Ok((
            Output {
                outputs,
                epilogue: epilogue.map(|txn| txn.into_inner()),
                vm_time,
            },
            consecutive,
        ))
    }
}

// Walk each formal partition in input order, including duplicates and retries.
fn compare(input: &Input, formal: &ExecutionOutput, shadow: &Output) -> Result<()> {
    let txns = input.provider.get_txns();
    let n = txns.len() + usize::from(shadow.epilogue.is_some());
    ensure!(formal.first_version == input.version, "version");
    ensure!(
        formal.statuses_for_input_txns.len() == txns.len()
            && shadow.outputs.len() == n
            && n == formal.to_commit.len() + formal.to_discard.len() + formal.to_retry.len(),
        "length"
    );
    let mut keep = formal.to_commit.iter();
    let mut discard = formal.to_discard.iter();
    let mut retry = formal.to_retry.iter();
    for (idx, (txn, output)) in txns
        .iter()
        .map(|t| t.borrow_into_inner())
        .chain(shadow.epilogue.iter())
        .zip(&shadow.outputs)
        .enumerate()
    {
        if let Some(status) = formal.statuses_for_input_txns.get(idx) {
            ensure!(status == output.status(), "status index={idx}");
        }
        let row = match output.status() {
            TransactionStatus::Keep(_) => keep.next(),
            TransactionStatus::Discard(_) => discard.next(),
            TransactionStatus::Retry => retry.next(),
        };
        let (expected, actual, info) =
            row.ok_or_else(|| anyhow::anyhow!("partition index={idx}"))?;
        ensure!(txn == expected, "transaction index={idx}");
        if idx < txns.len() {
            ensure!(
                input
                    .provider
                    .get_auxiliary_info(idx as u32)
                    .persisted_info()
                    == info,
                "aux index={idx}"
            );
        }
        ensure!(actual.status() == output.status(), "status index={idx}");
        ensure!(actual.gas_used() == output.gas_used(), "gas index={idx}");
        ensure!(actual.events() == output.events(), "events index={idx}");
        // V0 BCS omits native extensions and hot keys. Check both the complete
        // in-memory output and the exact bytes the existing probe would send.
        ensure!(
            actual.write_set() == output.write_set(),
            "write_set index={idx}"
        );
        ensure!(
            actual.auxiliary_data() == output.auxiliary_data(),
            "diagnostics index={idx}"
        );
        ensure!(
            bcs::to_bytes(actual)? == bcs::to_bytes(output)?,
            "bcs index={idx}"
        );
    }
    Ok(())
}

pub(super) type Hook<'a> = (&'a Arc<Replay>, &'a mut Option<(Capture, ExecutionOutput)>);

// The formal executor serializes formal executions. Accumulating active time
// gives the overlap with any number of subsequent formal blocks.
#[derive(Default)]
struct Activity {
    since: Option<Instant>,
    total: Duration,
}

impl Activity {
    fn elapsed(&self) -> Duration {
        self.total + self.since.map_or(Duration::ZERO, |t| t.elapsed())
    }
}

pub(super) struct Formal<'a>(&'a Replay);
impl Drop for Formal<'_> {
    fn drop(&mut self) {
        let mut activity = self.0.activity.lock();
        activity.total = activity.elapsed();
        activity.since = None;
    }
}

pub(super) struct Replay {
    hold_budget: Duration,
    #[cfg(test)]
    matches: AtomicU64,
    rate: u32,
    window: u16,
    remaining: Mutex<u16>,
    queue: mpsc::SyncSender<(Capture, ExecutionOutput, Instant)>,
    busy: AtomicBool,
    stopped: AtomicBool,
    generation: AtomicU64,
    activity: Mutex<Activity>,
}

struct Permit(Arc<Replay>);
impl Drop for Permit {
    fn drop(&mut self) {
        self.0.busy.store(false, Ordering::Release);
    }
}

pub(super) struct Capture {
    permit: Permit,
    generation: u64,
    input: Input,
    view: CachedStateView,
    captured: Instant,
    capture_us: u64,
}

impl Replay {
    pub(super) fn new(config: &ExecutionConfig) -> Arc<Self> {
        let concurrency = usize::from(config.shadow_replay_concurrency);
        let (queue, rx) = mpsc::sync_channel::<(Capture, ExecutionOutput, Instant)>(1);
        let worker = std::thread::Builder::new()
            .name("observer-replay".into())
            .spawn(move || {
                let mut engine = Engine::default();
                for (job, formal, queued) in rx {
                    job.run(&mut engine, concurrency, formal, queued);
                }
            });
        if let Err(error) = &worker {
            warn!("OBSERVER_SHADOW result=spawn_error reason={}", error);
        }
        if worker.is_ok() {
            info!("OBSERVER_SHADOW_CONFIG mode=in_process sample_rate={} window={} requested_concurrency={} hold_budget_ms={}",
                config.shadow_replay_sample_rate, config.shadow_replay_window, concurrency, HOLD_BUDGET.as_millis());
        }
        Arc::new(Self {
            hold_budget: HOLD_BUDGET,
            #[cfg(test)]
            matches: AtomicU64::new(0),
            rate: config.shadow_replay_sample_rate,
            window: config.shadow_replay_window.max(1),
            remaining: Mutex::new(0),
            queue,
            busy: AtomicBool::new(false),
            stopped: AtomicBool::new(worker.is_err()),
            generation: AtomicU64::new(0),
            activity: Mutex::new(Activity::default()),
        })
    }

    pub(super) fn enter_formal(&self) -> Formal<'_> {
        self.activity.lock().since = Some(Instant::now());
        Formal(self)
    }

    pub(super) fn invalidate(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
        *self.remaining.lock() = 0;
    }

    fn sampled(&self, block: HashValue) -> bool {
        if self.rate == 0 || self.stopped.load(Ordering::Acquire) {
            return false;
        }
        let mut remaining = self.remaining.lock();
        if *remaining != 0 {
            *remaining -= 1;
            return true;
        }
        let mut bytes = [0; 4];
        bytes.copy_from_slice(&block.as_ref()[..4]);
        if u32::from_le_bytes(bytes) % self.rate != 0 {
            return false;
        }
        *remaining = self.window - 1;
        true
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
        if !self.sampled(block) {
            return None;
        }
        let captured = Instant::now();
        let ExecutableTransactions::Unsharded(txns) = txns else {
            return None;
        };
        if txns.len() != aux.len() {
            warn!(
                "OBSERVER_SHADOW block={} result=invalid_aux",
                block.to_hex()
            );
            return None;
        }
        let epoch = match txns.first()?.borrow_into_inner() {
            Transaction::BlockMetadata(m) => m.epoch(),
            Transaction::BlockMetadataExt(m) => m.epoch(),
            _ => {
                info!(
                    "OBSERVER_SHADOW block={} result=no_metadata",
                    block.to_hex()
                );
                return None;
            },
        };
        let users = txns
            .iter()
            .filter_map(|t| t.borrow_into_inner().try_as_signed_user_txn());
        if users.clone().next().is_none() && self.window == 1 && self.rate != 1 {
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
        let permit = Permit(self.clone());
        let Ok(view) = snapshot() else {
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
            provider: DefaultTxnProvider::new(txns.clone(), aux.to_vec()),
            version: view.next_version(),
            epoch,
        };
        Some(Capture {
            permit,
            generation: self.generation.load(Ordering::Acquire),
            input,
            view,
            captured,
            capture_us: captured.elapsed().as_micros() as u64,
        })
    }
}

impl Capture {
    pub(super) fn submit(self, formal: ExecutionOutput) {
        let runner = self.permit.0.clone();
        let block = self.input.block;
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

    fn run(
        self,
        engine: &mut Engine,
        concurrency: usize,
        formal: ExecutionOutput,
        queued: Instant,
    ) {
        let Self {
            permit,
            generation,
            input,
            view,
            captured,
            capture_us,
        } = self;
        let runner = &permit.0;
        let block = input.block;
        let start = Instant::now();
        let stale = || runner.generation.load(Ordering::Acquire) != generation;
        if stale() || formal.next_epoch_state.is_some() {
            engine.cached = None;
            info!("OBSERVER_SHADOW block={} result=reset", block.to_hex());
            return;
        }
        if captured.elapsed() > runner.hold_budget {
            drop(view);
            runner.stopped.store(true, Ordering::Release);
            engine.cached = None;
            warn!("OBSERVER_SHADOW block={} result=timeout stopped=true stage=before_vm snapshot_hold_us={}",
                block.to_hex(), captured.elapsed().as_micros());
            return;
        }
        let active = runner.activity.lock().elapsed();
        let result = engine.execute(&input, &view, generation, concurrency);
        let overlap = runner.activity.lock().elapsed().saturating_sub(active);
        drop(view);
        let held = captured.elapsed();
        let replay_us = start.elapsed().as_micros();
        if stale() {
            engine.cached = None;
            info!("OBSERVER_SHADOW block={} result=reset", block.to_hex());
            return;
        }
        let (output, consecutive) = match result {
            Ok(out) => out,
            Err(e) => {
                runner.stopped.store(true, Ordering::Release);
                warn!(
                    "OBSERVER_SHADOW block={} result=worker_error stopped=true reason={}",
                    block.to_hex(),
                    e
                );
                return;
            },
        };
        let metadata = input.provider.get_txns()[0].borrow_into_inner().type_name();
        let users = input
            .provider
            .get_txns()
            .iter()
            .filter(|t| t.borrow_into_inner().try_as_signed_user_txn().is_some())
            .count();
        let parent = input.parent;
        let count = input.provider.get_txns().len();
        let epoch = input.epoch;
        let compare_start = Instant::now();
        let comparison = compare(&input, &formal, &output);
        let compare_us = compare_start.elapsed().as_micros();
        if stale() {
            engine.cached = None;
            info!("OBSERVER_SHADOW block={} result=reset", block.to_hex());
            return;
        }
        let status = if comparison.is_err() {
            "mismatch"
        } else if held > runner.hold_budget {
            "timeout"
        } else {
            #[cfg(test)]
            runner.matches.fetch_add(1, Ordering::Relaxed);
            "match"
        };
        info!(
            "OBSERVER_SHADOW block={} parent={} epoch={} generation={} result={} metadata={} inputs={} users={} \
             keep={} discard={} retry={} capture_us={} queue_us={} vm_us={} replay_us={} compare_us={} \
             snapshot_hold_us={} overlap_us={} consecutive={}",
            block.to_hex(), parent.to_hex(), epoch, generation, status, metadata, count, users,
            formal.to_commit.len(), formal.to_discard.len(), formal.to_retry.len(), capture_us,
            start.duration_since(queued).as_micros(), output.vm_time.as_micros(), replay_us,
            compare_us, held.as_micros(), overlap.as_micros(), consecutive
        );
        if status != "match" {
            runner.stopped.store(true, Ordering::Release);
            engine.cached = None;
            warn!(
                "OBSERVER_SHADOW_STOP block={} reason={}",
                block.to_hex(),
                comparison
                    .err()
                    .map_or_else(|| "snapshot_timeout".to_owned(), |e| e.to_string())
            );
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
        let runner = Replay::new(&ExecutionConfig::default());
        assert_eq!(runner.rate, 0);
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

    use aptos_types::state_store::{
        state_key::StateKey, state_slot::StateSlot, state_storage_usage::StateStorageUsage,
        StateViewId, StateViewResult, TStateView,
    };
    use aptos_vm::{aptos_vm::AptosVMBlockExecutor, VMBlockExecutor};

    #[test]
    fn windows_stop_at_reset_and_respect_the_rate() {
        let replay = Replay::new(&ExecutionConfig {
            shadow_replay_sample_rate: 128,
            shadow_replay_window: 3,
            ..Default::default()
        });
        assert!(!replay.sampled(gen_block_id(1)));
        assert!(replay.sampled(gen_block_id(0)));
        assert!(replay.sampled(gen_block_id(1)));
        assert!(replay.sampled(gen_block_id(2)));
        assert!(!replay.sampled(gen_block_id(3)));
        assert!(replay.sampled(gen_block_id(0)));
        replay.invalidate();
        assert!(!replay.sampled(gen_block_id(1)));
    }

    // Force both VMs into execute_block concurrently, before either can
    // finish its first state read. No barrier is present in production.
    struct GatedView<'a> {
        base: &'a CachedStateView,
        sync: &'a (std::sync::Mutex<u8>, std::sync::Condvar),
        entered: AtomicBool,
    }
    impl TStateView for GatedView<'_> {
        type Key = StateKey;
        fn get_state_slot(&self, k: &StateKey) -> StateViewResult<StateSlot> {
            if !self.entered.swap(true, Ordering::SeqCst) {
                let (lock, signal) = self.sync;
                let mut entered = lock.lock().unwrap();
                *entered += 1;
                signal.notify_all();
                let (entered, _) = signal
                    .wait_timeout_while(entered, Duration::from_secs(20), |n| *n < 2)
                    .unwrap();
                assert_eq!(*entered, 2, "VM execution did not overlap");
            }
            self.base.get_state_slot(k)
        }
        fn id(&self) -> StateViewId {
            self.base.id()
        }
        fn get_usage(&self) -> StateViewResult<StateStorageUsage> {
            self.base.get_usage()
        }
        fn next_version(&self) -> u64 {
            self.base.next_version()
        }
    }

    fn wait_for_worker(runner: &Replay) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while runner.busy.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn serial_and_concurrent_replay_match_the_formal_block() {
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
        let mut settings = ExecutionConfig {
            shadow_replay_sample_rate: 1,
            ..Default::default()
        };
        let executor = executor.with_shadow_replay(&settings);
        assert!(executor.replay.is_none());
        settings.shadow_replay_enabled = true;
        let mut executor = executor.with_shadow_replay(&settings);
        // Debug builds spend much longer verifying the genesis framework.
        Arc::get_mut(executor.replay.as_mut().unwrap())
            .unwrap()
            .hold_budget = Duration::from_secs(30);
        let background = executor.replay.as_ref().unwrap();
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
        let runner = Replay::new(&ExecutionConfig {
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
        wait_for_worker(background);
        assert_eq!(background.matches.load(Ordering::Acquire), 1);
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

        assert_eq!(formal.to_discard.len(), 1);
        assert!(formal.to_commit.transaction_outputs[1]
            .status()
            .as_kept_status()
            .unwrap()
            .is_success());
        let mut engine = Engine::default();
        let (mut serial, continuous) = engine.execute(&job.input, &job.view, 0, 1).unwrap();
        assert!(!continuous);
        compare(&job.input, &formal, &serial).unwrap();
        eprintln!("D0 single worker cold VM: {:?}", serial.vm_time);
        serial.outputs[1] = TransactionOutput::new_empty_success();
        assert!(compare(&job.input, &formal, &serial).is_err());

        let other_view = executor.state_view(parent).unwrap();
        let sync = (std::sync::Mutex::new(0), std::sync::Condvar::new());
        let live = GatedView {
            base: &other_view,
            sync: &sync,
            entered: AtomicBool::new(false),
        };
        let shadow = GatedView {
            base: &job.view,
            sync: &sync,
            entered: AtomicBool::new(false),
        };
        let mut engine = Engine::default();
        let parallel = std::thread::scope(|scope| {
            let worker = scope.spawn(|| engine.execute(&job.input, &shadow, 0, 2).unwrap().0);
            let (outputs, epilogue) = AptosVMBlockExecutor::new()
                .execute_block(
                    &job.input.provider,
                    &live,
                    config,
                    TransactionSliceMetadata::block(parent, id),
                )
                .unwrap()
                .into_inner();
            let parallel = worker.join().unwrap();
            assert_eq!(outputs, parallel.outputs);
            assert_eq!(epilogue.map(|e| e.into_inner()), parallel.epilogue);
            parallel
        });
        assert!(live.entered.load(Ordering::Acquire) && shadow.entered.load(Ordering::Acquire));
        compare(&job.input, &formal, &parallel).unwrap();
        eprintln!("D1 concurrent cold VM: {:?}", parallel.vm_time);
        drop(job);
        assert!(!runner.busy.load(Ordering::Acquire));

        // A metadata-only successor must retain the previous module manager.
        let next = gen_block_id(2);
        let metadata = Transaction::BlockMetadata(BlockMetadata::new(
            next,
            1,
            2,
            author,
            vec![0],
            vec![],
            2_000_000,
        ));
        let successor: ExecutableBlock = (
            next,
            aptos_types::test_helpers::transaction_test_helpers::block(vec![metadata]),
        )
            .into();
        let follow = runner
            .capture(
                next,
                id,
                config,
                &successor.transactions,
                &successor.auxiliary_info,
                || Ok(executor.state_view(id)?),
            )
            .unwrap();
        let retry_txns = follow.input.provider.get_txns().clone();
        let retry_aux = successor.auxiliary_info.clone();
        executor
            .execute_and_update_state(successor, id, config)
            .unwrap();
        wait_for_worker(background);
        assert_eq!(background.matches.load(Ordering::Acquire), 2);
        let expected = executor
            .inner
            .read()
            .as_ref()
            .unwrap()
            .block_tree
            .get_block(next)
            .unwrap()
            .output
            .execution_output
            .clone();
        let (warm, continuous) = engine.execute(&follow.input, &follow.view, 0, 2).unwrap();
        assert!(continuous);
        compare(&follow.input, &expected, &warm).unwrap();
        eprintln!("D1 consecutive VM: {:?}", warm.vm_time);
        // Replaying the same block again cannot count as a consecutive hit.
        let (repeated, continuous) = engine.execute(&follow.input, &follow.view, 0, 2).unwrap();
        assert!(!continuous);
        compare(&follow.input, &expected, &repeated).unwrap();
        runner.invalidate();
        follow.run(&mut engine, 2, expected.clone(), Instant::now());
        assert!(engine.cached.is_none());
        assert!(!runner.busy.load(Ordering::Acquire));
        // An expired snapshot sent through the actual queue must stop
        // sampling before executing, and release the only in-flight permit.
        let mut expired = runner
            .capture(
                next,
                id,
                config,
                &ExecutableTransactions::Unsharded(retry_txns),
                &retry_aux,
                || Ok(executor.state_view(id)?),
            )
            .unwrap();
        expired.captured -= HOLD_BUDGET;
        expired.submit(expected);
        wait_for_worker(&runner);
        assert!(runner.stopped.load(Ordering::Acquire));
        assert!(!runner.sampled(next));
        assert_eq!(db.reader.get_latest_ledger_info_version().unwrap(), 0);
    }
}
