// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

#![forbid(unsafe_code)]

use crate::{
    logging::{LogEntry, LogSchema},
    metrics::{
        BLOCK_EXECUTION_WORKFLOW_WHOLE, COMMIT_BLOCKS, CONCURRENCY_GAUGE,
        GET_BLOCK_EXECUTION_OUTPUT_BY_EXECUTING, OTHER_TIMERS, SAVE_TRANSACTIONS,
        TRANSACTIONS_SAVED, UPDATE_LEDGER,
    },
    types::partial_state_compute_result::PartialStateComputeResult,
    workflow::{
        do_get_execution_output::DoGetExecutionOutput, do_ledger_update::DoLedgerUpdate,
        do_state_checkpoint::DoStateCheckpoint,
    },
};
use anyhow::Result;
use aptos_crypto::HashValue;
use aptos_executor_types::{
    state_compute_result::StateComputeResult, BlockExecutorTrait, ExecutorError, ExecutorResult,
};
use aptos_experimental_runtimes::thread_manager::THREAD_MANAGER;
use aptos_infallible::{Mutex, RwLock};
use aptos_logger::prelude::*;
use aptos_metrics_core::{IntGaugeVecHelper, TimerHelper};
use aptos_storage_interface::{
    state_store::{
        collateral::{CollateralParent, ShardedCollateralLayers},
        orders::{OrderParent, ShardedOrderLayers},
        positions::{PositionParent, ShardedPositionLayers},
        state_summary::{ProvablePositionStateSummary, ProvableStateSummary},
        state_view::cached_state_view::CachedStateView,
    },
    DbReaderWriter,
};
use aptos_types::{
    block_executor::{
        config::BlockExecutorConfigFromOnchain, partitioner::ExecutableBlock,
        transaction_slice_metadata::TransactionSliceMetadata,
    },
    ledger_info::LedgerInfoWithSignatures,
    state_store::StateViewId,
};
use aptos_vm::VMBlockExecutor;
use block_tree::BlockTree;
use fail::fail_point;
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Instant,
};

pub mod block_tree;
mod shadow;
pub use aptos_block_executor::shadow_gap::{Scope as GapScope, Step as GapStep};
pub use shadow::prediction::{Candidate, Comparison, GapPolicy, PredictionInput, PredictionVm};

pub struct BlockExecutor<V> {
    pub db: DbReaderWriter,
    inner: RwLock<Option<BlockExecutorInner<V>>>,
    execution_lock: Mutex<()>,
    probe: Option<aptos_execution_probe::Publisher>,
    replay: Option<Arc<shadow::Replay>>,
    shadow_generation: AtomicU64,
}

impl<V> BlockExecutor<V>
where
    V: VMBlockExecutor,
{
    pub fn new(db: DbReaderWriter) -> Self {
        Self {
            db,
            inner: RwLock::new(None),
            execution_lock: Mutex::new(()),
            probe: None,
            replay: None,
            shadow_generation: AtomicU64::new(0),
        }
    }

    pub fn with_execution_probe(mut self, probe: Option<aptos_execution_probe::Publisher>) -> Self {
        self.probe = probe;
        self
    }

    pub fn with_shadow_replay(mut self, config: &aptos_config::config::ExecutionConfig) -> Self {
        if config.shadow_replay_enabled
            && config.shadow_replay_sample_rate != 0
            && config.shadow_replay_mode == aptos_config::config::ShadowReplayMode::Replay
        {
            self.replay = Some(shadow::Replay::new(config));
        }
        self
    }

    pub fn shadow_generation(&self) -> u64 {
        self.shadow_generation.load(Ordering::Acquire)
    }

    pub fn shadow_filter(&self, json: &str) -> Option<aptos_execution_probe::DiagnosticFilter> {
        self.probe.as_ref()?.diagnostic_filter(json).ok()
    }

    pub fn shadow_output(
        &self,
        id: HashValue,
        generation: u64,
    ) -> Option<aptos_executor_types::execution_output::ExecutionOutput> {
        let inner = self.inner.inner().try_read().ok()?;
        let block = inner.as_ref()?.block_tree.get_block(id).ok()?;
        (self.shadow_generation() == generation && !block.output.has_reconfiguration())
            .then(|| block.output.execution_output.clone())
    }

    /// D2 only. Never initialize, promote, or advance the live tree from a prediction.
    pub fn shadow_parent_view(
        &self,
        parent: HashValue,
        generation: u64,
    ) -> Option<CachedStateView> {
        let current = {
            let inner = self.inner.inner().try_read().ok()?;
            let block = inner.as_ref()?.block_tree.get_block(parent).ok()?;
            if block.output.has_reconfiguration() || self.shadow_generation() != generation {
                return None;
            }
            block.output.result_state().latest().clone()
        };
        let (hot, base) = self.db.reader.get_persisted_state().ok()?;
        if self.shadow_generation() != generation
            || !current.is_descendant_of(&base)
            || !base.can_be_delta_base_of(&current)
        {
            return None;
        }
        Some(CachedStateView::new_impl(
            StateViewId::BlockExecution { block_id: parent },
            self.db.reader.clone(),
            hot,
            base,
            current,
        ))
    }

    /// Look up the actual input version after a successful formal execution.
    pub fn shadow_formal_version(&self, id: HashValue, generation: u64) -> Option<u64> {
        let inner = self.inner.inner().try_read().ok()?;
        let block = inner.as_ref()?.block_tree.get_block(id).ok()?;
        (self.shadow_generation() == generation && !block.output.has_reconfiguration())
            .then_some(block.output.execution_output.first_version)
    }

    fn maybe_initialize(&self) -> Result<()> {
        if self.inner.read().is_none() {
            self.reset()?;
        }
        Ok(())
    }
}

impl<V> BlockExecutorTrait for BlockExecutor<V>
where
    V: VMBlockExecutor,
{
    fn committed_block_id(&self) -> HashValue {
        let _guard = CONCURRENCY_GAUGE.concurrency_with(&["block", "committed_block_id"]);

        self.maybe_initialize().expect("Failed to initialize.");
        self.inner
            .read()
            .as_ref()
            .expect("BlockExecutor is not reset")
            .committed_block_id()
    }

    fn reset(&self) -> Result<()> {
        let _guard = CONCURRENCY_GAUGE.concurrency_with(&["block", "reset"]);

        let mut inner = self.inner.write();
        self.shadow_generation.fetch_add(1, Ordering::AcqRel);
        if let Some(replay) = &self.replay {
            replay.invalidate();
        }
        let next = BlockExecutorInner::new(self.db.clone())?;
        if let Some(probe) = &self.probe {
            let ledger = self.db.reader.get_latest_ledger_info()?;
            probe.executor_reset(ledger.ledger_info(), next.committed_block_id());
        }
        *inner = Some(next);
        Ok(())
    }

    fn execute_and_update_state(
        &self,
        block: ExecutableBlock,
        parent_block_id: HashValue,
        onchain_config: BlockExecutorConfigFromOnchain,
    ) -> ExecutorResult<()> {
        let _guard = CONCURRENCY_GAUGE.concurrency_with(&["block", "execute_and_state_checkpoint"]);

        self.maybe_initialize()?;
        // guarantee only one block being executed at a time
        let _guard = self.execution_lock.lock();
        let block_id = block.block_id;
        let inner = self.inner.read();
        let capture = self.probe.as_ref().and_then(|probe| probe.capture());
        let mut captured = None;
        let output = inner
            .as_ref()
            .ok_or_else(|| ExecutorError::InternalError {
                error: "BlockExecutor is not reset".into(),
            })?
            .execute_and_update_state(
                block,
                parent_block_id,
                onchain_config,
                capture.is_some(),
                self.replay.as_ref().map(|replay| (replay, &mut captured)),
            )?;
        drop(inner);
        if let (Some(probe), Some(generation), Some(output)) = (&self.probe, capture, output) {
            probe.publish(generation, block_id, parent_block_id, output);
        }
        if let Some((job, expected)) = captured {
            // Preserve parent/child order. Submission is a nonblocking try_send.
            job.submit(expected);
        }
        Ok(())
    }

    fn ledger_update(
        &self,
        block_id: HashValue,
        parent_block_id: HashValue,
    ) -> ExecutorResult<StateComputeResult> {
        let _guard = CONCURRENCY_GAUGE.concurrency_with(&["block", "ledger_update"]);

        self.inner
            .read()
            .as_ref()
            .ok_or_else(|| ExecutorError::InternalError {
                error: "BlockExecutor is not reset".into(),
            })?
            .ledger_update(block_id, parent_block_id)
    }

    fn pre_commit_block(&self, block_id: HashValue) -> ExecutorResult<()> {
        let _guard = CONCURRENCY_GAUGE.concurrency_with(&["block", "pre_commit_block"]);

        self.inner
            .read()
            .as_ref()
            .ok_or_else(|| ExecutorError::InternalError {
                error: "BlockExecutor is not reset".into(),
            })?
            .pre_commit_block(block_id)
    }

    fn commit_ledger(&self, ledger_info_with_sigs: LedgerInfoWithSignatures) -> ExecutorResult<()> {
        let _guard = CONCURRENCY_GAUGE.concurrency_with(&["block", "commit_ledger"]);
        let epoch_boundary = ledger_info_with_sigs.ledger_info().ends_epoch();
        // Only epoch transitions serialize commit/root promotion against execution.
        // Ordinary commits keep their existing concurrency and IO path.
        let _execution = (epoch_boundary && (self.probe.is_some() || self.replay.is_some()))
            .then(|| self.execution_lock.lock());
        let inner = self.inner.read();
        let inner = inner.as_ref().ok_or_else(|| ExecutorError::InternalError {
            error: "BlockExecutor is not reset".into(),
        })?;
        let previous_root = epoch_boundary.then(|| inner.committed_block_id());
        let boundary_ledger = epoch_boundary.then(|| ledger_info_with_sigs.ledger_info().clone());
        inner.commit_ledger(ledger_info_with_sigs)?;
        if epoch_boundary && previous_root != Some(inner.committed_block_id()) {
            self.shadow_generation.fetch_add(1, Ordering::AcqRel);
            if let Some(replay) = &self.replay {
                replay.invalidate();
            }
            if let Some(probe) = &self.probe {
                probe.epoch_root(
                    boundary_ledger.as_ref().expect("epoch boundary ledger"),
                    inner.committed_block_id(),
                );
            }
        }
        Ok(())
    }

    fn finish(&self) {
        let _guard = CONCURRENCY_GAUGE.concurrency_with(&["block", "finish"]);

        let mut inner = self.inner.write();
        self.shadow_generation.fetch_add(1, Ordering::AcqRel);
        if let Some(replay) = &self.replay {
            replay.invalidate();
        }
        if let Some(probe) = &self.probe {
            probe.executor_finish();
        }
        *inner = None;
    }

    fn state_view(&self, block_id: HashValue) -> ExecutorResult<CachedStateView> {
        self.maybe_initialize()?;
        self.inner.read().as_ref().unwrap().state_view(block_id)
    }
}

struct BlockExecutorInner<V> {
    db: DbReaderWriter,
    block_tree: BlockTree,
    block_executor: V,
}

impl<V> BlockExecutorInner<V>
where
    V: VMBlockExecutor,
{
    pub fn new(db: DbReaderWriter) -> Result<Self> {
        let block_tree = BlockTree::new(&db.reader)?;
        Ok(Self {
            db,
            block_tree,
            block_executor: V::new(),
        })
    }
}

impl<V> BlockExecutorInner<V>
where
    V: VMBlockExecutor,
{
    fn committed_block_id(&self) -> HashValue {
        self.block_tree.root_block().id
    }

    fn execute_and_update_state(
        &self,
        block: ExecutableBlock,
        parent_block_id: HashValue,
        onchain_config: BlockExecutorConfigFromOnchain,
        capture_probe: bool,
        replay: Option<shadow::Hook<'_>>,
    ) -> ExecutorResult<Option<aptos_executor_types::execution_output::ExecutionOutput>> {
        let _timer = BLOCK_EXECUTION_WORKFLOW_WHOLE.start_timer();
        let ExecutableBlock {
            block_id,
            transactions,
            auxiliary_info,
        } = block;
        // Use the observer's stable 1/128 sample without depending on consensus.
        let timing_start = (block_id.as_ref()[0] & 127 == 0
            && aptos_logger::enabled!(aptos_logger::Level::Info))
        .then(Instant::now);
        let mut state_view_us = None;
        let mut execution_output_us = None;
        let mut block_vec = self
            .block_tree
            .get_blocks_opt(&[block_id, parent_block_id])?;
        let parent_block = block_vec
            .pop()
            .expect("Must exist.")
            .ok_or(ExecutorError::BlockNotFound(parent_block_id))?;
        let parent_output = &parent_block.output;
        info!(
            block_id = block_id,
            first_version = parent_output.execution_output.next_version(),
            "execute_block"
        );
        let committed_block_id = self.committed_block_id();
        let position_floor = self.prepare_position_base(block_id, parent_output)?;
        let order_floor = self.prepare_order_base(block_id, parent_output)?;
        let collateral_floor = self.prepare_collateral_base(block_id, parent_output)?;

        // Record ExecutionStart for traced transactions.
        // block_txns is populated at proposal time (round_manager::process_proposal).
        {
            let store = aptos_transaction_tracing::store::TransactionTraceStore::global();
            if store.is_enabled() {
                store.record_block_stage(
                    &block_id,
                    aptos_transaction_tracing::types::TransactionStage::ExecutionStart,
                );
            }
        }

        let execution_output = if parent_block_id != committed_block_id
            && parent_output.has_reconfiguration()
        {
            // ignore reconfiguration suffix, even if the block is non-empty
            info!(
                LogSchema::new(LogEntry::BlockExecutor).block_id(block_id),
                "reconfig_descendant_block_received"
            );
            parent_output.execution_output.reconfig_suffix()
        } else {
            let state_view_start = timing_start.map(|_| Instant::now());
            let state_view = {
                let _timer = OTHER_TIMERS.timer_with(&["get_state_view"]);
                CachedStateView::new(
                    StateViewId::BlockExecution { block_id },
                    Arc::clone(&self.db.reader),
                    parent_output.result_state().latest().clone(),
                )?
            };

            state_view_us = state_view_start.map(|at| at.elapsed().as_micros() as u64);
            let execution_output_start = timing_start.map(|_| Instant::now());
            let _timer = GET_BLOCK_EXECUTION_OUTPUT_BY_EXECUTING.start_timer();
            fail_point!("executor::block_executor_execute_block", |_| {
                Err(ExecutorError::from(anyhow::anyhow!(
                    "Injected error in block_executor_execute_block"
                )))
            });

            let observer = replay.as_ref().map(|(runner, _)| *runner);
            let job = replay.and_then(|(runner, slot)| {
                runner
                    .capture(
                        block_id,
                        parent_block_id,
                        onchain_config,
                        &transactions,
                        &auxiliary_info,
                        || {
                            // Use the same frozen hot/persisted pair as the formal VM.
                            // Each view keeps its own read set.
                            let base = state_view.persisted_state();
                            let current = state_view.current_state();
                            anyhow::ensure!(
                                current.is_descendant_of(base)
                                    && base.can_be_delta_base_of(current),
                                "stale parent"
                            );
                            Ok(CachedStateView::new_impl(
                                StateViewId::BlockExecution { block_id },
                                Arc::clone(&self.db.reader),
                                state_view.persisted_hot_state(),
                                base.clone(),
                                current.clone(),
                            ))
                        },
                    )
                    .map(|capture| (capture, slot))
            });
            let formal = observer.map(|runner| runner.enter_formal());
            let output = DoGetExecutionOutput::by_transaction_execution(
                &self.block_executor,
                transactions,
                auxiliary_info,
                parent_output.result_state(),
                parent_output
                    .result_positions()
                    .zip(position_floor.as_ref())
                    .map(|(overlay, floor)| PositionParent { overlay, floor }),
                parent_output
                    .result_orders()
                    .zip(order_floor.as_ref())
                    .map(|(overlay, floor)| OrderParent { overlay, floor }),
                parent_output
                    .result_collateral()
                    .zip(collateral_floor.as_ref())
                    .map(|(overlay, floor)| CollateralParent { overlay, floor }),
                state_view,
                onchain_config,
                TransactionSliceMetadata::block(parent_block_id, block_id),
            )?;
            drop(formal);
            if let Some((job, slot)) = job {
                *slot = Some((job, output.clone()));
            }
            execution_output_us = execution_output_start.map(|at| at.elapsed().as_micros() as u64);
            output
        };
        let result_processing_start = timing_start.map(|_| Instant::now());

        // Record Executed(Keep/Retry/Discard) for traced txns in this block.
        {
            let store = aptos_transaction_tracing::store::TransactionTraceStore::global();
            if store.is_enabled() {
                let retry_hashes: Vec<HashValue> = execution_output
                    .to_retry
                    .transactions
                    .iter()
                    .map(|t| t.committed_hash())
                    .collect();
                let discard_hashes: Vec<HashValue> = execution_output
                    .to_discard
                    .transactions
                    .iter()
                    .map(|t| t.committed_hash())
                    .collect();
                store.record_execution_result(&block_id, &retry_hashes, &discard_hashes);
            }
        }

        let probe_output = capture_probe.then(|| execution_output.clone());
        let output = PartialStateComputeResult::new(execution_output);
        let _ = self
            .block_tree
            .add_block(parent_block_id, block_id, output)?;
        if let Some(start) = timing_start {
            info!(
                block_id = block_id.to_hex(),
                state_view_us = state_view_us,
                execution_output_us = execution_output_us,
                result_processing_us =
                    result_processing_start.map(|at| at.elapsed().as_micros() as u64),
                total_us = start.elapsed().as_micros() as u64,
                "OBSERVER_EXECUTOR_TIMING"
            );
        }
        Ok(probe_output)
    }

    /// Advances the position base, and refuses a block that can no
    /// longer read against it.
    ///
    /// Called under `execution_lock`, so the base can't move while a
    /// block executes — which is what lets one check here cover every
    /// read the VM goes on to make.
    fn prepare_position_base(
        &self,
        block_id: HashValue,
        parent_output: &PartialStateComputeResult,
    ) -> ExecutorResult<Option<ShardedPositionLayers>> {
        let Some(parent_positions) = parent_output.result_positions() else {
            return Ok(None);
        };
        // Advance only to a version this block descends from. A block
        // that doesn't is on a dead branch; leaving the base where it is
        // keeps that block readable until it's pruned.
        let certified = self.block_tree.root_block();
        let target = certified
            .output
            .result_positions()
            .filter(|certified_positions| parent_positions.is_descendant_of(certified_positions));
        let floor = self
            .db
            .writer
            .advance_position_base(target)
            .map_err(anyhow::Error::from)?
            .ok_or_else(|| ExecutorError::InternalError {
                error: "parent carries positions but native-position storage is absent".into(),
            })?;
        if !parent_positions.descends_from(&floor) {
            // The base already sits past this block's branch point, so
            // its reads would resolve against the certified branch.
            return Err(ExecutorError::StaleBranch(block_id));
        }
        Ok(Some(floor))
    }

    /// The order analog of [`Self::prepare_position_base`], under the same
    /// lock.
    fn prepare_order_base(
        &self,
        block_id: HashValue,
        parent_output: &PartialStateComputeResult,
    ) -> ExecutorResult<Option<ShardedOrderLayers>> {
        let Some(parent_orders) = parent_output.result_orders() else {
            return Ok(None);
        };
        let certified = self.block_tree.root_block();
        let target = certified
            .output
            .result_orders()
            .filter(|certified_orders| parent_orders.is_descendant_of(certified_orders));
        let floor = self
            .db
            .writer
            .advance_order_base(target)
            .map_err(anyhow::Error::from)?
            .ok_or_else(|| ExecutorError::InternalError {
                error: "parent carries orders but trading-native storage is absent".into(),
            })?;
        if !parent_orders.descends_from(&floor) {
            return Err(ExecutorError::StaleBranch(block_id));
        }
        Ok(Some(floor))
    }

    /// The collateral analog of [`Self::prepare_position_base`], under the
    /// same lock.
    fn prepare_collateral_base(
        &self,
        block_id: HashValue,
        parent_output: &PartialStateComputeResult,
    ) -> ExecutorResult<Option<ShardedCollateralLayers>> {
        let Some(parent_collateral) = parent_output.result_collateral() else {
            return Ok(None);
        };
        let certified = self.block_tree.root_block();
        let target = certified
            .output
            .result_collateral()
            .filter(|certified_collateral| {
                parent_collateral.is_descendant_of(certified_collateral)
            });
        let floor = self
            .db
            .writer
            .advance_collateral_base(target)
            .map_err(anyhow::Error::from)?
            .ok_or_else(|| ExecutorError::InternalError {
                error: "parent carries collateral but trading-native storage is absent".into(),
            })?;
        if !parent_collateral.descends_from(&floor) {
            return Err(ExecutorError::StaleBranch(block_id));
        }
        Ok(Some(floor))
    }

    fn ledger_update(
        &self,
        block_id: HashValue,
        parent_block_id: HashValue,
    ) -> ExecutorResult<StateComputeResult> {
        let _timer = UPDATE_LEDGER.start_timer();
        info!(
            LogSchema::new(LogEntry::BlockExecutor).block_id(block_id),
            "ledger_update"
        );
        let committed_block_id = self.committed_block_id();
        let mut block_vec = self
            .block_tree
            .get_blocks_opt(&[block_id, parent_block_id])?;
        let parent_block = block_vec
            .pop()
            .expect("Must exist.")
            .ok_or(ExecutorError::BlockNotFound(parent_block_id))?;
        // At this point of time two things must happen
        // 1. The block tree must also have the current block id with or without the ledger update output.
        // 2. We must have the ledger update output of the parent block.
        // Above is not ture if the block is on a forked branch.
        let block = block_vec
            .pop()
            .expect("Must exist")
            .ok_or(ExecutorError::BlockNotFound(parent_block_id))?;
        parent_block.ensure_has_child(block_id)?;
        let output = &block.output;
        let parent_out = &parent_block.output;

        // TODO(aldenhu): remove, assuming no retries.
        if let Some(complete_result) = block.output.get_complete_result() {
            info!(block_id = block_id, "ledger_update already done.");
            return Ok(complete_result);
        }

        if parent_block_id != committed_block_id && parent_out.has_reconfiguration() {
            info!(block_id = block_id, "ledger_update for reconfig suffix.");

            // Parent must have done all state checkpoint and ledger update since this method
            // is being called.
            output.set_state_checkpoint_output(
                parent_out
                    .ensure_state_checkpoint_output()?
                    .reconfig_suffix(),
            );
            output.set_ledger_update_output(
                parent_out.ensure_ledger_update_output()?.reconfig_suffix(),
            );
        } else {
            THREAD_MANAGER.get_non_exe_cpu_pool().install(|| {
                // TODO(aldenhu): remove? no known strategy to recover from this failure
                fail_point!("executor::block_state_checkpoint", |_| {
                    Err(anyhow::anyhow!("Injected error in block state checkpoint."))
                });
                let parent_state_summary = parent_block.output.ensure_result_state_summary()?;
                let position_persisted = output
                    .execution_output
                    .compute_trading_native_state_roots
                    .then(|| ProvablePositionStateSummary::new_persisted(self.db.reader.as_ref()))
                    .transpose()?;
                let parent_position_summary =
                    parent_block.output.ensure_result_position_state_summary()?;
                output.set_state_checkpoint_output(
                    DoStateCheckpoint::run()
                        .execution_output(&output.execution_output)
                        .parent_state_summary(parent_state_summary)
                        .persisted_state_summary(&ProvableStateSummary::new_persisted(
                            self.db.reader.as_ref(),
                        )?)
                        .maybe_parent_position_state_summary(parent_position_summary)
                        .maybe_persisted_position_state_summary(position_persisted.as_ref())
                        .build()?,
                );
                output.set_ledger_update_output(DoLedgerUpdate::run(
                    &output.execution_output,
                    output.ensure_state_checkpoint_output()?,
                    parent_out
                        .ensure_ledger_update_output()?
                        .transaction_accumulator
                        .clone(),
                )?);
                Result::<_>::Ok(())
            })?;
        }

        Ok(block.output.expect_complete_result())
    }

    fn pre_commit_block(&self, block_id: HashValue) -> ExecutorResult<()> {
        let _timer = COMMIT_BLOCKS.start_timer();
        info!(
            LogSchema::new(LogEntry::BlockExecutor).block_id(block_id),
            "pre_commit_block",
        );

        let block = self.block_tree.get_block(block_id)?;

        fail_point!("executor::pre_commit_block", |_| {
            Err(anyhow::anyhow!("Injected error in pre_commit_block.").into())
        });

        let output = block.output.expect_complete_result();
        let num_txns = output.num_transactions_to_commit();
        if num_txns != 0 {
            let _timer = SAVE_TRANSACTIONS.start_timer();
            self.db
                .writer
                .pre_commit_ledger(output.as_chunk_to_commit(), false)?;
            TRANSACTIONS_SAVED.observe(num_txns as f64);
        }

        Ok(())
    }

    fn commit_ledger(&self, ledger_info_with_sigs: LedgerInfoWithSignatures) -> ExecutorResult<()> {
        let _timer = OTHER_TIMERS.timer_with(&["commit_ledger"]);

        let block_id = ledger_info_with_sigs.ledger_info().consensus_block_id();
        info!(
            LogSchema::new(LogEntry::BlockExecutor).block_id(block_id),
            "commit_ledger"
        );

        // Check for any potential retries
        // TODO: do we still have such retries?
        let committed_block = self.block_tree.root_block();
        if committed_block.num_persisted_transactions()?
            == ledger_info_with_sigs.ledger_info().version() + 1
        {
            return Ok(());
        }

        // Confirm the block to be committed is tracked in the tree.
        self.block_tree.get_block(block_id)?;

        fail_point!("executor::commit_blocks", |_| {
            Err(anyhow::anyhow!("Injected error in commit_blocks.").into())
        });

        let target_version = ledger_info_with_sigs.ledger_info().version();
        self.db
            .writer
            .commit_ledger(target_version, Some(&ledger_info_with_sigs), None)?;

        self.block_tree.prune(ledger_info_with_sigs.ledger_info())?;

        Ok(())
    }

    fn state_view(&self, block_id: HashValue) -> ExecutorResult<CachedStateView> {
        let mut block_vec = self.block_tree.get_blocks_opt(&[block_id])?;
        let block = block_vec
            .pop()
            .expect("Must exist.")
            .ok_or(ExecutorError::BlockNotFound(block_id))?;
        Ok(CachedStateView::new(
            StateViewId::BlockExecution { block_id },
            Arc::clone(&self.db.reader),
            block.output.result_state().latest().clone(),
        )?)
    }
}
