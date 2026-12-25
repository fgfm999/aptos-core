// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

//! PFN diagnostic replay. The only input from storage is an independent read
//! view of the formal block's parent. Never insert replay output into the tree,
//! publish it, or call ledger/state-update workflows on the replay thread.

pub(super) mod prediction;
use anyhow::{ensure, Result};
use aptos_block_executor::shadow_timing::{self, ShadowTiming};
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
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc, Arc,
    },
    time::{Duration, Instant},
};

// Bound retained state references independently of the requested sample window.
const MAX_IN_FLIGHT: usize = 8;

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
    phases: ShadowTiming,
}

// A single owner, no sharing of the formal module manager, no set_* VM globals.
// A skipped block must break cache continuity even in a continuous sample window.
#[derive(Default)]
struct Engine {
    timeout_generation: u64,
    last_window: Option<u64>,
    failed_window: Option<u64>,
    timeouts: u16,
    cached: Option<(u64, u64, HashValue, ShadowBlockExecutor)>,
}

impl Engine {
    // A healthy prefix does not prove a window succeeded. Wait until its
    // final block or the next window before breaking the timeout streak.
    fn begin_window(&mut self, generation: u64, id: u64) -> bool {
        if self.timeout_generation != generation {
            self.timeout_generation = generation;
            self.timeouts = 0;
            self.last_window = None;
            self.failed_window = None;
        }
        if self.failed_window == Some(id) {
            return false;
        }
        if self.last_window != Some(id) {
            if self.last_window != self.failed_window {
                self.timeouts = 0;
            }
            self.last_window = Some(id);
        }
        true
    }

    fn record_timeout(&mut self, runner: &Replay, block: HashValue, window: Window) -> bool {
        // Drop only the unissued tail of this window. The producer may
        // already be capturing the next one while this VM was running.
        {
            let mut sampler = runner.sampler.lock();
            if sampler.id == window.id {
                sampler.remaining = 0;
            }
        }
        self.failed_window = Some(window.id);
        self.cached = None;
        self.timeouts = self.timeouts.saturating_add(1);
        let stop = self.timeouts >= runner.timeout_limit;
        if stop {
            runner.stopped.store(true, Ordering::Release);
            warn!(
                "OBSERVER_SHADOW_STOP block={} reason=snapshot_timeout window_id={} streak={}",
                block.to_hex(),
                window.id,
                self.timeouts
            );
        }
        stop
    }

    fn execute(
        &mut self,
        input: &Input,
        view: &(impl StateView + Sync),
        generation: u64,
        concurrency: usize,
    ) -> Result<(Output, bool)> {
        let (output, consecutive, _) = self
            .execute_if(input, view, generation, concurrency, None, || {
                Some(Instant::now())
            })?
            .ok_or_else(|| anyhow::anyhow!("replay unexpectedly cancelled"))?;
        Ok((output, consecutive))
    }

    fn execute_if(
        &mut self,
        input: &Input,
        view: &(impl StateView + Sync),
        generation: u64,
        concurrency: usize,
        gap: Option<aptos_block_executor::shadow_gap::Permit>,
        admit: impl FnOnce() -> Option<Instant>,
    ) -> Result<Option<(Output, bool, Instant)>> {
        // Check the deadline before consuming the last validated executor.
        let fresh = (!self
            .cached
            .as_ref()
            .is_some_and(|(g, e, _, _)| (*g, *e) == (generation, input.epoch)))
        .then(|| ShadowBlockExecutor::new(concurrency));
        shadow_timing::take();
        let Some(start) = admit() else {
            return Ok(None);
        };
        let cached = self.cached.take();
        // Pass the real parent to check_ready even after a sampling gap. It
        // flushes modules and layouts when the previous child does not match.
        let (mut executor, consecutive) = match (fresh, cached) {
            (Some(vm), _) => (vm, false),
            (None, Some((_, _, id, vm))) => (vm, id == input.parent),
            _ => anyhow::bail!("missing Shadow executor"),
        };
        let metadata = TransactionSliceMetadata::block(input.parent, input.block);
        let (mut outputs, epilogue) = if let Some(grant) = gap {
            executor.execute_prediction(
                &input.provider,
                view,
                input.config,
                metadata,
                Some(grant),
            )?
        } else {
            executor.execute_block(&input.provider, view, input.config, metadata)?
        }
        .into_inner();
        let vm_time = start.elapsed();
        if input.config.hotness_in_epilogue() {
            for output in &mut outputs {
                output.convert_write_set_to_v1();
            }
        }
        self.cached = Some((generation, input.epoch, input.block, executor));
        Ok(Some((
            Output {
                outputs,
                epilogue: epilogue.map(|txn| txn.into_inner()),
                vm_time,
                phases: shadow_timing::take(),
            },
            consecutive,
            start,
        )))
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

#[derive(Default)]
struct Sampler {
    id: u64,
    remaining: u16,
}

#[derive(Clone, Copy, Debug)]
struct Window {
    id: u64,
    position: u16,
}

pub(super) struct Replay {
    hold_budget: Duration,
    timeout_limit: u16,
    #[cfg(test)]
    matches: AtomicU64,
    #[cfg(test)]
    consecutive_matches: AtomicU64,
    rate: u32,
    window: u16,
    sampler: Mutex<Sampler>,
    queue: mpsc::SyncSender<(Capture, ExecutionOutput, Instant)>,
    capacity: usize,
    in_flight: AtomicUsize,
    stopped: AtomicBool,
    generation: AtomicU64,
    activity: Mutex<Activity>,
}

struct Permit(Arc<Replay>);
impl Drop for Permit {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(super) struct Capture {
    permit: Permit,
    window: Window,
    generation: u64,
    input: Input,
    view: CachedStateView,
    captured: Instant,
    capture_us: u64,
}

impl Replay {
    pub(super) fn new(config: &ExecutionConfig) -> Arc<Self> {
        let concurrency = usize::from(config.shadow_replay_concurrency);
        let capacity = usize::from(config.shadow_replay_window).clamp(1, MAX_IN_FLIGHT);
        let hold_budget = Duration::from_millis(config.shadow_replay_hold_budget_ms.into());
        let (queue, rx) = mpsc::sync_channel::<(Capture, ExecutionOutput, Instant)>(capacity);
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
            info!("OBSERVER_SHADOW_CONFIG mode=in_process sample_rate={} window={} requested_concurrency={} hold_budget_ms={} timeout_limit={} capacity={} timeout_unit=window",
                config.shadow_replay_sample_rate, config.shadow_replay_window, concurrency, hold_budget.as_millis(), config.shadow_replay_timeout_limit, capacity);
        }
        Arc::new(Self {
            hold_budget,
            timeout_limit: config.shadow_replay_timeout_limit,
            #[cfg(test)]
            matches: AtomicU64::new(0),
            #[cfg(test)]
            consecutive_matches: AtomicU64::new(0),
            rate: config.shadow_replay_sample_rate,
            window: config.shadow_replay_window.max(1),
            sampler: Mutex::new(Sampler::default()),
            queue,
            capacity,
            in_flight: AtomicUsize::new(0),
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
        self.sampler.lock().remaining = 0;
    }

    fn sampled(&self, block: HashValue) -> Option<Window> {
        if self.rate == 0 || self.stopped.load(Ordering::Acquire) {
            return None;
        }
        let mut sampler = self.sampler.lock();
        if sampler.remaining == 0 {
            let mut bytes = [0; 4];
            bytes.copy_from_slice(&block.as_ref()[..4]);
            if u32::from_le_bytes(bytes) % self.rate != 0 {
                return None;
            }
            sampler.id += 1;
            sampler.remaining = self.window;
        }
        sampler.remaining -= 1;
        Some(Window {
            id: sampler.id,
            position: self.window - sampler.remaining,
        })
    }

    // Includes snapshots being captured, waiting and running. Release on every
    // exit path, including failed formal execution and invalidated queued jobs.
    fn reserve(self: &Arc<Self>) -> Option<Permit> {
        self.in_flight
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < self.capacity).then_some(n + 1)
            })
            .ok()
            .map(|_| Permit(self.clone()))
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
        let window = self.sampled(block)?;
        let captured = Instant::now();
        let ExecutableTransactions::Unsharded(txns) = txns else {
            return None;
        };
        if txns.len() != aux.len() {
            warn!(
                "OBSERVER_SHADOW block={} result=invalid_aux window_id={} window_pos={}",
                block.to_hex(),
                window.id,
                window.position
            );
            return None;
        }
        let epoch = match txns.first()?.borrow_into_inner() {
            Transaction::BlockMetadata(m) => m.epoch(),
            Transaction::BlockMetadataExt(m) => m.epoch(),
            _ => {
                info!(
                    "OBSERVER_SHADOW block={} result=no_metadata window_id={} window_pos={}",
                    block.to_hex(),
                    window.id,
                    window.position
                );
                return None;
            },
        };
        let users = txns
            .iter()
            .filter_map(|t| t.borrow_into_inner().try_as_signed_user_txn());
        if users.clone().next().is_none() && self.window == 1 && self.rate != 1 {
            info!(
                "OBSERVER_SHADOW block={} result=empty window_id={} window_pos={}",
                block.to_hex(),
                window.id,
                window.position
            );
            return None;
        }
        if users.clone().any(|t| t.is_encrypted_txn()) {
            info!(
                "OBSERVER_SHADOW block={} result=encrypted window_id={} window_pos={}",
                block.to_hex(),
                window.id,
                window.position
            );
            return None;
        }
        if txns.len() > 130
            || users.clone().count() > 128
            || users.map(|t| t.txn_bytes_len()).sum::<usize>() > 2 << 20
        {
            info!(
                "OBSERVER_SHADOW block={} result=oversize window_id={} window_pos={}",
                block.to_hex(),
                window.id,
                window.position
            );
            return None;
        }
        let Some(permit) = self.reserve() else {
            info!(
                "OBSERVER_SHADOW block={} result=busy window_id={} window_pos={}",
                block.to_hex(),
                window.id,
                window.position
            );
            return None;
        };
        let Ok(view) = snapshot() else {
            warn!(
                "OBSERVER_SHADOW block={} result=snapshot_error window_id={} window_pos={}",
                block.to_hex(),
                window.id,
                window.position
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
            window,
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
            window,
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
        if runner.stopped.load(Ordering::Acquire) {
            info!(
                "OBSERVER_SHADOW block={} result=cancelled window_id={} window_pos={}",
                block.to_hex(),
                window.id,
                window.position
            );
            return;
        }
        if stale() || formal.next_epoch_state.is_some() {
            engine.timeouts = 0;
            engine.cached = None;
            info!(
                "OBSERVER_SHADOW block={} result=reset window_id={} window_pos={}",
                block.to_hex(),
                window.id,
                window.position
            );
            return;
        }
        // The queue is FIFO. Siblings of an expired snapshot share its
        // backlog, so release them without re-entering a cold VM.
        if !engine.begin_window(generation, window.id) {
            info!("OBSERVER_SHADOW block={} result=cancelled reason=window_timeout window_id={} window_pos={}",
                block.to_hex(), window.id, window.position);
            return;
        }
        if captured.elapsed() > runner.hold_budget {
            drop(view);
            let held = captured.elapsed();
            let stopped = engine.record_timeout(runner, block, window);
            warn!("OBSERVER_SHADOW block={} result=timeout stopped={} streak={} stage=before_vm snapshot_hold_us={} queue_us={} window_id={} window_pos={}",
                block.to_hex(), stopped, engine.timeouts, held.as_micros(), start.duration_since(queued).as_micros(), window.id, window.position);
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
            info!(
                "OBSERVER_SHADOW block={} result=reset window_id={} window_pos={}",
                block.to_hex(),
                window.id,
                window.position
            );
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
            info!(
                "OBSERVER_SHADOW block={} result=reset window_id={} window_pos={}",
                block.to_hex(),
                window.id,
                window.position
            );
            return;
        }
        let status = if comparison.is_err() {
            runner.stopped.store(true, Ordering::Release);
            engine.cached = None;
            "mismatch"
        } else if held > runner.hold_budget {
            engine.record_timeout(runner, block, window);
            "timeout"
        } else {
            if window.position == runner.window {
                engine.timeouts = 0;
            }
            #[cfg(test)]
            {
                runner.matches.fetch_add(1, Ordering::Relaxed);
                if consecutive {
                    runner.consecutive_matches.fetch_add(1, Ordering::Relaxed);
                }
            }
            "match"
        };
        info!(
            "OBSERVER_SHADOW block={} parent={} epoch={} generation={} result={} metadata={} inputs={} users={} \
             keep={} discard={} retry={} capture_us={} queue_us={} vm_us={} replay_us={} compare_us={} \
             snapshot_hold_us={} overlap_us={} consecutive={} cache_ready_us={} framework_prefetch_us={} \
             block_execution_us={} streak={} stopped={} window_id={} window_pos={}",
            block.to_hex(), parent.to_hex(), epoch, generation, status, metadata, count, users,
            formal.to_commit.len(), formal.to_discard.len(), formal.to_retry.len(), capture_us,
            start.duration_since(queued).as_micros(), output.vm_time.as_micros(), replay_us,
            compare_us, held.as_micros(), overlap.as_micros(), consecutive,
            output.phases.cache_ready.as_micros(), output.phases.framework_prefetch.as_micros(),
            output.phases.block_execution.as_micros(), engine.timeouts, runner.stopped.load(Ordering::Acquire), window.id, window.position
        );
        if let Err(error) = comparison {
            warn!(
                "OBSERVER_SHADOW_STOP block={} reason={}",
                block.to_hex(),
                error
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
        assert!(replay.sampled(gen_block_id(1)).is_none());
        assert!(replay.sampled(gen_block_id(0)).is_some());
        assert!(replay.sampled(gen_block_id(1)).is_some());
        assert!(replay.sampled(gen_block_id(2)).is_some());
        assert!(replay.sampled(gen_block_id(3)).is_none());
        assert!(replay.sampled(gen_block_id(0)).is_some());
        replay.invalidate();
        assert!(replay.sampled(gen_block_id(1)).is_none());
    }

    #[test]
    fn late_timeout_preserves_the_next_window_and_reset_clears_streak() {
        let runner = Replay::new(&ExecutionConfig {
            shadow_replay_sample_rate: 1,
            shadow_replay_window: 2,
            ..Default::default()
        });
        let id = gen_block_id(1);
        let a = runner.sampled(id).unwrap();
        let b = runner.sampled(id).unwrap();
        let c = runner.sampled(id).unwrap();
        let mut engine = Engine::default();
        assert!(engine.begin_window(0, a.id));
        assert!(!engine.record_timeout(&runner, id, a));
        assert!(!engine.begin_window(0, b.id));
        let d = runner.sampled(id).unwrap();
        assert_eq!((c.id, 2), (d.id, d.position));
        assert!(engine.begin_window(0, c.id));
        assert_eq!(engine.timeouts, 1);
        assert!(engine.begin_window(1, c.id));
        assert_eq!(engine.timeouts, 0);
    }

    #[test]
    fn window_retains_successors_without_unbounded_backlog() {
        for window in [1, 4, 100] {
            let runner = Replay::new(&ExecutionConfig {
                shadow_replay_window: window,
                ..Default::default()
            });
            let mut permits: Vec<_> = (0..usize::from(window).min(MAX_IN_FLIGHT))
                .map(|_| runner.reserve().unwrap())
                .collect();
            assert!(runner.reserve().is_none());
            permits.pop();
            assert!(runner.reserve().is_some());
            drop(permits);
            assert_eq!(runner.in_flight.load(Ordering::Acquire), 0);
        }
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
        while runner.in_flight.load(Ordering::Acquire) != 0 {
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
        settings.shadow_replay_mode = aptos_config::config::ShadowReplayMode::PayloadPrepare;
        let executor = executor.with_shadow_replay(&settings);
        assert!(executor.replay.is_none());
        settings.shadow_replay_mode = aptos_config::config::ShadowReplayMode::Replay;
        settings.shadow_replay_window = 4;
        settings.shadow_replay_hold_budget_ms = 30_000;
        let executor = executor.with_shadow_replay(&settings);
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
        let first_aux = block.auxiliary_info.clone();
        let first_txns = ExecutableTransactions::Unsharded(job.input.provider.get_txns().clone());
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

        let generation = executor.shadow_generation();
        let parent_view = executor.shadow_parent_view(parent, generation).unwrap();
        assert_eq!(
            Some(parent_view.next_version()),
            executor.shadow_formal_version(id, generation)
        );
        assert!(executor.shadow_parent_view(id, generation + 1).is_none());
        assert!(executor
            .shadow_parent_view(gen_block_id(99), generation)
            .is_none());
        let mut predictor = prediction::PredictionVm::default();
        let candidate_input = || prediction::PredictionInput {
            block: id,
            parent,
            epoch: 1,
            generation,
            version: formal.first_version,
            config,
            txns: job.input.provider.get_txns().clone(),
            aux: first_aux.clone(),
        };
        assert!(predictor
            .run(candidate_input(), parent_view, 1, || None)
            .unwrap()
            .is_none());
        use aptos_block_executor::shadow_gap::{Scope, Step};
        use aptos_config::config::ShadowGapCacheMode;
        let scope = Scope {
            epoch: 1,
            tree: generation,
            generation,
            window: 1,
        };
        let policy = prediction::GapPolicy {
            mode: ShadowGapCacheMode::Reuse,
            scope,
            max: 2,
            continuous: false,
        };
        let mut observed = prediction::PredictionVm::default();
        let observe = prediction::GapPolicy {
            mode: ShadowGapCacheMode::Observe,
            ..policy
        };
        let baseline = observed
            .run_with_gap(
                candidate_input(),
                executor.shadow_parent_view(parent, generation).unwrap(),
                1,
                Some(observe),
                |_| Err("no_anchor"),
                || Some(Instant::now()),
            )
            .unwrap()
            .unwrap();
        assert!(baseline.compare(&formal, None).unwrap().full);
        baseline.allow_cache_reuse();
        let mut candidate = predictor
            .run_with_gap(
                candidate_input(),
                executor.shadow_parent_view(parent, generation).unwrap(),
                1,
                Some(policy),
                |_| Err("no_anchor"),
                || Some(Instant::now()),
            )
            .unwrap()
            .unwrap();
        let comparison = candidate
            .compare(&executor.shadow_output(id, generation).unwrap(), None)
            .unwrap();
        assert!(comparison.full && comparison.metadata && comparison.epilogue);
        assert!(comparison.user_diff.is_none() && comparison.bcs_match);
        assert_eq!(comparison.bot_match, None);
        assert_eq!(candidate.depth, 1);
        candidate.allow_cache_reuse();

        assert_eq!(formal.to_discard.len(), 1);
        assert!(formal.to_commit.transaction_outputs[1]
            .status()
            .as_kept_status()
            .unwrap()
            .is_success());
        let mut engine = Engine::default();
        let (mut serial, continuous) = engine.execute(&job.input, &job.view, 0, 1).unwrap();
        assert!(!continuous);
        assert!(!serial.phases.cache_ready.is_zero());
        assert!(!serial.phases.block_execution.is_zero());
        assert!(
            serial.phases.cache_ready
                + serial.phases.framework_prefetch
                + serial.phases.block_execution
                <= serial.vm_time
        );
        compare(&job.input, &formal, &serial).unwrap();
        eprintln!("D0 cold VM {:?} {:?}", serial.vm_time, serial.phases);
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
        assert_eq!(runner.in_flight.load(Ordering::Acquire), 0);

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
        // B1 was validated, B2 ran only on the formal path. Execute real B3
        // against B2 twice and compare both candidates to the formal result.
        let step1 = Step::scan(
            scope,
            id,
            parent,
            formal.first_version,
            &formal.to_commit.transaction_outputs,
        );
        let step2 = Step::scan(
            scope,
            next,
            id,
            expected.first_version,
            &expected.to_commit.transaction_outputs,
        );
        assert_eq!((step1.status(), step2.status()), ("clean", "clean"));
        let lookup = |key| {
            if key == id {
                Ok(step1)
            } else if key == next {
                Ok(step2)
            } else {
                Err("missing_step")
            }
        };
        let third_id = gen_block_id(3);
        let mint2 = get_test_signed_transaction(
            aptos_test_root_address(),
            1,
            key.clone(),
            key.public_key(),
            Some(aptos_stdlib::aptos_coin_mint(author, 100)),
        );
        let third_txns = aptos_types::test_helpers::transaction_test_helpers::block(vec![
            Transaction::BlockMetadata(BlockMetadata::new(
                third_id,
                1,
                3,
                author,
                vec![0],
                vec![],
                3_000_000,
            )),
            mint2,
        ]);
        let third_block: ExecutableBlock = (third_id, third_txns.clone()).into();
        let third_input = || prediction::PredictionInput {
            block: third_id,
            parent: next,
            epoch: 1,
            generation,
            version: expected.next_version(),
            config,
            txns: third_txns.clone(),
            aux: third_block.auxiliary_info.clone(),
        };
        let view = || executor.shadow_parent_view(next, generation).unwrap();
        // An Order arriving at the final gate cannot consume B1's cache.
        assert!(predictor
            .run_with_gap(third_input(), view(), 1, Some(policy), lookup, || None)
            .unwrap()
            .is_none());
        let hot = predictor
            .run_with_gap(third_input(), view(), 1, Some(policy), lookup, || {
                Some(Instant::now())
            })
            .unwrap()
            .unwrap();
        let cold = observed
            .run_with_gap(third_input(), view(), 1, Some(observe), lookup, || {
                Some(Instant::now())
            })
            .unwrap()
            .unwrap();
        assert_eq!(cold.gap.decision, "eligible");
        assert!(!cold.gap.reused && !cold.framework_prefetch.is_zero());
        assert_eq!(hot.gap.decision, "eligible");
        assert!(hot.gap.reused && hot.framework_prefetch.is_zero());
        assert_eq!((hot.gap.skipped, hot.depth, hot.gap.age), (1, 1, 2));
        executor
            .execute_and_update_state(third_block, next, config)
            .unwrap();
        wait_for_worker(background);
        let actual = executor.shadow_output(third_id, generation).unwrap();
        assert!(hot.compare(&actual, None).unwrap().full);
        assert!(cold.compare(&actual, None).unwrap().full);
        assert!(actual.to_commit.transaction_outputs[1]
            .status()
            .as_kept_status()
            .unwrap()
            .is_success());
        candidate.check_differences(&formal);
        let (warm, continuous) = engine.execute(&follow.input, &follow.view, 0, 2).unwrap();
        assert!(continuous);
        assert!(warm.phases.framework_prefetch.is_zero());
        compare(&follow.input, &expected, &warm).unwrap();
        eprintln!("D1 consecutive VM {:?} {:?}", warm.vm_time, warm.phases);
        // Replaying the same block again cannot count as a consecutive hit.
        let (repeated, continuous) = engine.execute(&follow.input, &follow.view, 0, 2).unwrap();
        assert!(!continuous);
        compare(&follow.input, &expected, &repeated).unwrap();
        runner.invalidate();
        follow.run(&mut engine, 2, expected.clone(), Instant::now());
        assert!(engine.cached.is_none());
        assert_eq!(runner.in_flight.load(Ordering::Acquire), 0);
        // A single expired snapshot does not stop collection. An on-time
        // match breaks the streak, even if the same block is replayed.
        let runner = Replay::new(&ExecutionConfig {
            shadow_replay_sample_rate: 1,
            shadow_replay_hold_budget_ms: 30_000,
            shadow_replay_window: 4,
            ..Default::default()
        });
        let retry = ExecutableTransactions::Unsharded(retry_txns);
        let make_job = || {
            runner
                .capture(next, id, config, &retry, &retry_aux, || {
                    Ok(executor.state_view(id)?)
                })
                .unwrap()
        };
        // Hold both snapshots before the first submission, then send them
        // back-to-back. The worker must see the parent before the child.
        let first = runner
            .capture(id, parent, config, &first_txns, &first_aux, || {
                Ok(executor.state_view(parent)?)
            })
            .unwrap();
        let child = make_job();
        assert_eq!(runner.in_flight.load(Ordering::Acquire), 2);
        first.submit(formal);
        child.submit(expected.clone());
        wait_for_worker(&runner);
        assert_eq!(runner.matches.load(Ordering::Acquire), 2);
        assert_eq!(runner.consecutive_matches.load(Ordering::Acquire), 1);
        let expire = |mut job: Capture| {
            job.captured -= runner.hold_budget;
            job.submit(expected.clone());
        };
        // Pre-capture both siblings so the second would have timed out too.
        let third = make_job();
        let fourth = make_job();
        expire(third);
        expire(fourth);
        wait_for_worker(&runner);
        assert!(!runner.stopped.load(Ordering::Acquire));
        // A healthy window clears the previous timeout.
        for _ in 0..4 {
            make_job().submit(expected.clone());
        }
        wait_for_worker(&runner);
        assert_eq!(runner.matches.load(Ordering::Acquire), 6);
        for _ in 0..2 {
            let siblings = [make_job(), make_job(), make_job(), make_job()];
            for sibling in siblings {
                expire(sibling);
            }
            wait_for_worker(&runner);
            assert!(!runner.stopped.load(Ordering::Acquire));
        }
        // Matching the first block alone does not rescue a failed window.
        make_job().submit(expected.clone());
        expire(make_job());
        wait_for_worker(&runner);
        assert!(runner.stopped.load(Ordering::Acquire));
        assert!(runner.sampled(next).is_none());
        assert_eq!(db.reader.get_latest_ledger_info_version().unwrap(), 0);
    }
}
