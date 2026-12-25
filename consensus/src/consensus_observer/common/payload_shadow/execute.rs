// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

//! D2b comparison remains independent of optional D3a best-effort delivery.
use super::*;
use aptos_config::config::ShadowGapCacheMode;
use aptos_execution_probe::{
    prediction::{Predictions, Receipt},
    prediction_wire::CandidateChunk,
    DiagnosticFilter,
};
use aptos_executor::block_executor::{
    Candidate, GapPolicy, GapScope, GapStep, PredictionInput, PredictionVm,
};
use aptos_executor_types::execution_output::ExecutionOutput;
use aptos_logger::warn;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use tokio::sync::oneshot;

pub(super) type Scan = Arc<OnceCell<Outcome<(GapStep, Duration, Duration)>>>;
pub(super) fn report_scan(row: &mut serde_json::Value, scan: &Scan) {
    let status = match scan.get() {
        None => "pending",
        Some(Err(reason)) => *reason,
        Some(Ok((step, scan, delay))) => {
            row["gap_scan_us"] = serde_json::json!(scan.as_micros());
            row["gap_scan_ready_us"] = serde_json::json!(delay.as_micros());
            step.status()
        },
    };
    row["gap_scan"] = serde_json::json!(status);
}

const TTL: Duration = Duration::from_secs(2);
pub(super) struct Pending {
    candidate: Candidate,
    pub(super) receipt: Option<Receipt>,
    pub(super) delivery: &'static str,
    _bytes: OwnedSemaphorePermit,
    _slot: OwnedSemaphorePermit,
}
pub(super) type Ticket = oneshot::Receiver<Outcome<Pending>>;

struct Job {
    input: PredictionInput,
    stream_generation: u64,
    round: u64,
    block_timestamp_usecs: u64,
    pos: u64,
    tree: u64,
    window: u64,
    received: Instant,
    reply: oneshot::Sender<Outcome<Pending>>,
    _permit: OwnedSemaphorePermit,
}

pub(super) struct Worker {
    pub(super) predictions: Option<Predictions>,
    scans: Option<Arc<Semaphore>>,
    queue: mpsc::SyncSender<Job>,
    stopped: Arc<AtomicBool>,
    filter: Option<DiagnosticFilter>,
}

#[derive(Default)]
struct Windows {
    generation: u64,
    current: Option<u64>,
    failed: bool,
    streak: u16,
}
impl Windows {
    fn accept(&mut self, generation: u64, id: u64) -> bool {
        if self.generation != generation {
            *self = Self {
                generation,
                ..Default::default()
            };
        }
        if self.current.is_some_and(|w| id < w) {
            return false;
        }
        if self.current != Some(id) {
            if !self.failed {
                self.streak = 0;
            }
            self.current = Some(id);
            self.failed = false;
        }
        !self.failed
    }
    fn timeout(&mut self, limit: u16) -> bool {
        if !self.failed {
            self.streak = self.streak.saturating_add(1);
            self.failed = true;
        }
        self.streak >= limit
    }
}

fn stop(stopped: &AtomicBool, id: HashValue, reason: &str) {
    if !stopped.swap(true, Ordering::AcqRel) {
        if let Some(p) = predictions() {
            p.stop();
        }
        warn!("OBSERVER_D2_STOP block={} reason={}", id.to_hex(), reason);
    }
}

impl Worker {
    pub(super) fn auditing(&self) -> bool {
        self.scans.is_some()
    }

    pub(super) fn scan(
        &self,
        cell: Scan,
        formal: Option<&ExecutionOutput>,
        scope: GapScope,
        id: HashValue,
        parent: HashValue,
        done: Instant,
    ) {
        let Some(formal) = formal else {
            let _ = cell.set(Err("missing_output"));
            return;
        };
        if formal.next_epoch_state.is_some() || formal.to_commit.is_reconfig() {
            let _ = cell.set(Err("reconfiguration"));
            return;
        }
        if formal.positions.is_some() || formal.orders.is_some() || formal.collateral.is_some() {
            let _ = cell.set(Err("native_overlay"));
            return;
        }
        let Some(permit) = self
            .scans
            .as_ref()
            .and_then(|s| s.clone().try_acquire_owned().ok())
        else {
            let _ = cell.set(Err("scan_busy"));
            return;
        };
        let formal = formal.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let start = Instant::now();
            let step = GapStep::scan(
                scope,
                id,
                parent,
                formal.first_version,
                &formal.to_commit.transaction_outputs,
            );
            let _ = cell.set(Ok((step, start.elapsed(), done.elapsed())));
        });
    }

    pub(super) fn new(
        config: &ExecutionConfig,
        executor: &Executor,
        prediction: PredictionConfig,
    ) -> Option<Self> {
        let filter = match config.shadow_probe_filter_json.as_deref() {
            None => None,
            Some(json) => match executor.shadow_filter(json) {
                Some(f) => Some(f),
                None => {
                    warn!("OBSERVER_D2_STOP reason=invalid_filter_or_no_probe");
                    return None;
                },
            },
        };
        let predictions = prediction.and_then(|(addr, probe)| {
            match Predictions::start(
                addr,
                &probe,
                config
                    .shadow_probe_filter_json
                    .as_deref()
                    .unwrap_or_default(),
                config.shadow_replay_sample_rate,
                config.shadow_replay_window,
            ) {
                Ok(p) => {
                    info!("OBSERVER_D3 listening={} session={}", addr, p.sessions().0);
                    Some(p)
                },
                Err(e) => {
                    warn!("OBSERVER_D3 disabled: {}", e);
                    None
                },
            }
        });
        let mode = config.shadow_gap_cache_mode;
        let max = config.shadow_gap_max_blocks;
        let auditing = mode != ShadowGapCacheMode::Off;
        info!("OBSERVER_D2_GAP mode={:?} max_blocks={}", mode, max);
        let concurrency = usize::from(config.shadow_replay_concurrency);
        let hold = Duration::from_millis(config.shadow_replay_hold_budget_ms.into());
        let limit = config.shadow_replay_timeout_limit;
        let (queue, rx) = mpsc::sync_channel::<Job>(8);
        let stopped = Arc::new(AtomicBool::new(false));
        let flag = stopped.clone();
        let worker = std::thread::Builder::new()
            .name("observer-predict".into())
            .spawn(move || {
                let mut vm = PredictionVm::default();
                let mut windows = Windows::default();
                let bytes = Arc::new(Semaphore::new(64 << 20));
                let slots = Arc::new(Semaphore::new(128));
                for job in rx {
                    let Job {
                        input,
                        stream_generation,
                        round,
                        block_timestamp_usecs,
                        pos,
                        tree,
                        window,
                        received,
                        reply,
                        _permit,
                    } = job;
                    let id = input.block;
                    let parent = input.parent;
                    let epoch = input.epoch;
                    let generation = input.generation;
                    let result = (|| {
                        let service = SERVICE.get().ok_or("reset")?;
                        let executor = service.executor.upgrade().ok_or("reset")?;
                        // No state view sits in the queue. Re-open the same immutable
                        // parent and verify its input version immediately before VM.
                        let gate = || {
                            if flag.load(Ordering::Acquire)
                                || reply.is_closed()
                                || received.elapsed() > WAIT
                                || executor.shadow_generation() != tree
                            {
                                return None;
                            }
                            let state = service.state.lock();
                            let entry = state.entries.get(&id)?;
                            if state.generation != generation
                                || entry.order.is_some()
                                || entry.completed
                                || entry.sample.is_none()
                                || entry.expired
                            {
                                return None;
                            }
                            Some(Instant::now())
                        };
                        gate().ok_or("missed_order_or_reset")?;
                        if !windows.accept(generation, window) {
                            return Err("window_cancelled");
                        }
                        let captured = Instant::now();
                        let view = executor
                            .shadow_parent_view(input.parent, tree)
                            .ok_or("stale_parent")?;
                        let policy = auditing.then_some(GapPolicy {
                            mode,
                            max,
                            continuous: service.rate == 1,
                            scope: GapScope {
                                epoch: input.epoch,
                                generation,
                                tree,
                                window,
                            },
                        });
                        let lookup = |key| {
                            let state = service.state.lock();
                            if state.generation != generation || state.tree != tree {
                                return Err("reset");
                            }
                            let scan = state
                                .entries
                                .get(&key)
                                .and_then(|e| e.gap_step.as_ref())
                                .ok_or("missing_step")?;
                            (*scan.get().ok_or("pending_step")?).map(|record| record.0)
                        };
                        let result =
                            vm.run_with_gap(input, view, concurrency, policy, lookup, || {
                                gate().filter(|_| captured.elapsed() < hold)
                            });
                        if executor.shadow_generation() != tree
                            || service.state.lock().generation != generation
                        {
                            vm = PredictionVm::default();
                            return Err("reset");
                        }
                        let held = match &result {
                            Ok(Some(c)) => c.done.duration_since(captured),
                            _ => captured.elapsed(),
                        };
                        if let Err(e) = result {
                            if matches!(e, "vm_error" | "output_length" | "encode_error") {
                                stop(&flag, id, e);
                            }
                            return Err(e);
                        }
                        if held >= hold {
                            vm = PredictionVm::default();
                            if windows.timeout(limit) {
                                stop(&flag, id, "snapshot_timeout");
                            }
                            return Err("snapshot_timeout");
                        }
                        let candidate = result?.ok_or("missed_order")?;
                        if received.elapsed() >= TTL {
                            return Err("expired");
                        }
                        let slot = slots
                            .clone()
                            .try_acquire_owned()
                            .map_err(|_| "pending_limit")?;
                        let memory = bytes
                            .clone()
                            .try_acquire_many_owned(candidate.bytes as u32)
                            .map_err(|_| "pending_bytes")?;
                        // Order may arrive during VM execution. Only formal completion,
                        // expiry, reset or stop invalidates publication at this point.
                        let publication = (|| {
                            let worker = service.worker.as_ref().ok_or("disabled")?;
                            let p = worker.predictions.as_ref().ok_or("disabled")?;
                            if !p.interested() {
                                return Err("no_subscriber");
                            }
                            let (data, indices) =
                                candidate.projection(worker.filter.as_ref().ok_or("no_filter")?);
                            let state = service.state.lock();
                            let entry = state.entries.get(&id).ok_or("evicted")?;
                            if entry.completed
                                || entry.expired
                                || reply.is_closed()
                                || flag.load(Ordering::Acquire)
                                || state.generation != generation
                                || executor.shadow_generation() != tree
                            {
                                return Err("late_or_reset");
                            }
                            drop(state);
                            p.publish(
                                (stream_generation, generation, tree),
                                CandidateChunk {
                                    block_id: id.to_vec(),
                                    parent_block_id: parent.to_vec(),
                                    epoch,
                                    round,
                                    window_id: window,
                                    window_pos: pos,
                                    block_timestamp_usecs: Some(block_timestamp_usecs),
                                    ..Default::default()
                                },
                                data,
                                indices,
                                received + TTL,
                            )
                        })();
                        Ok(Pending {
                            delivery: publication
                                .as_ref()
                                .map(|_| "queued")
                                .unwrap_or_else(|e| *e),
                            receipt: publication.ok(),
                            candidate,
                            _bytes: memory,
                            _slot: slot,
                        })
                    })();
                    let _ = reply.send(result);
                }
            });
        if worker.is_err() {
            warn!("OBSERVER_D2_STOP reason=worker_spawn");
            return None;
        }
        info!(
            "OBSERVER_D2_WORKER concurrency={} hold_ms={} timeout_limit={} bot_filter_known={}",
            concurrency,
            hold.as_millis(),
            limit,
            filter.is_some()
        );
        Some(Self {
            predictions,
            scans: auditing.then(|| Arc::new(Semaphore::new(8))),
            queue,
            stopped,
            filter,
        })
    }

    pub(super) fn submit(
        &self,
        s: &Sample,
        mut input: PredictionInput,
        permit: OwnedSemaphorePermit,
    ) -> Outcome<Ticket> {
        if self.stopped.load(Ordering::Acquire) {
            return Err("stopped");
        }
        let service = SERVICE.get().ok_or("reset")?;
        let state = service.state.lock();
        let entry = state.entries.get(&s.id).ok_or("reset")?;
        if entry.order.is_some() || entry.completed {
            return Err("late");
        }
        if !entry
            .sample
            .as_ref()
            .is_some_and(|a| std::ptr::eq(a.as_ref(), s))
        {
            return Err("reset");
        }
        input.generation = state.generation;
        let (window, pos) = state.position(s.round, service.width).ok_or("reset")?;
        let (reply, ticket) = oneshot::channel();
        drop(state);
        self.queue
            .try_send(Job {
                input,
                tree: s.tree,
                round: s.round,
                block_timestamp_usecs: s.timestamp,
                pos,
                stream_generation: self.predictions.as_ref().map_or(0, Predictions::generation),
                window,
                received: s.received,
                reply,
                _permit: permit,
            })
            .map_err(|_| "queue_full")?;
        Ok(ticket)
    }

    // Count the formal projection even when a prediction missed its deadline.
    pub(super) fn formal_count(&self, formal: Option<&ExecutionOutput>) -> Option<usize> {
        let filter = self.filter.as_ref()?;
        Some(formal?.to_commit.iter().filter(|(t,o,_)|{
            matches!(o.status(),aptos_types::transaction::TransactionStatus::Keep(status) if status.is_success()) &&
            t.try_as_signed_user_txn().is_some_and(|u|filter.matches(u,o))
        }).count())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn compare(
        &self,
        row: &mut serde_json::Value,
        pending: Outcome<Pending>,
        formal: Option<ExecutionOutput>,
        sample: &Sample,
        generation: u64,
        order: Option<Instant>,
        start: Instant,
        done: Instant,
    ) -> Outcome<&'static str> {
        let pending = pending?;
        let c = &pending.candidate;
        let service = SERVICE.get().ok_or("reset")?;
        let current = || {
            service.state.lock().generation == generation
                && service
                    .executor
                    .upgrade()
                    .is_some_and(|e| e.shadow_generation() == sample.tree)
        };
        if !current() {
            return Err("reset");
        }
        let p = sample
            .result
            .get()
            .ok_or("unfinished")?
            .as_ref()
            .map_err(|e| *e)?;
        let before = order.is_some_and(|o| c.start < o);
        if self.auditing() {
            merge(
                row,
                serde_json::json!({
                    "gap_anchor":c.gap.anchor.map(|h|h.to_hex()),"gap_decision":c.gap.decision,
                    "gap_blocks":c.gap.skipped,"gap_reused":c.gap.reused,
                    "gap_check_us":c.gap.check_time.as_micros(),"cache_serial":c.gap.serial,
                    "cache_age_executions":c.gap.age,
                    "reuse_kind":if c.gap.reused{"gap"}else if c.depth>1 && c.framework_prefetch.is_zero(){"adjacent"}else{"cold"}
                }),
            );
        }
        merge(
            row,
            serde_json::json!({
                "vm_start_us":delta(c.start,sample.received),"vm_done_us":delta(c.done,sample.received),
                "cache_ready_us":c.cache_ready.as_micros(),"framework_prefetch_us":c.framework_prefetch.as_micros(),
                "block_execution_us":c.block_execution.as_micros(),
                "vm_queue_us":delta(c.start,p.ready),"vm_us":delta(c.done,c.start),"cache_depth":c.depth,
                "encode_us":delta(c.ready,c.done),"bcs_ready_us":delta(c.ready,sample.received),
                "vm_before_order":before,"vm_start_lead_us":delta(start,c.start),
                "vm_lead_us":delta(done,c.done),"bcs_lead_us":delta(done,c.ready),
                "bcs_order_lead_us":order.map(|o|delta(o,c.ready)),
                "overlap_us":delta(c.done.min(done),c.start.max(start)).max(0)
            }),
        );
        if !before {
            return Err("missed_order");
        }
        if !matches!(row["result"].as_str(), Some("ready_exact" | "ready_approx")) {
            return Err("invalid_input");
        }
        let compare_start = Instant::now();
        let comparison = c.compare(&formal.ok_or("missing_formal")?, self.filter.as_ref())?;
        if !current() {
            return Err("reset");
        }
        let user_match = comparison.user_diff.is_none() && comparison.bcs_match;
        let first = comparison.user_diff;
        merge(
            row,
            serde_json::json!({
                "compare_us":compare_start.elapsed().as_micros(),"full_match":comparison.full,
                "metadata_match":comparison.metadata,"epilogue_match":comparison.epilogue,
                "module_change":comparison.module_change,"user_match":user_match,
                "first_diff":first.map(|(index,hash,field)|serde_json::json!({"index":index,"hash":hash.to_hex(),"field":field})),
                "bcs_match":comparison.bcs_match,"bot_match":comparison.bot_match,
                "bot_count":comparison.bot_count,"predicted_bot_count":comparison.predicted_count
            }),
        );
        let reason = if !user_match {
            Some("user_mismatch")
        } else if comparison.bot_match == Some(false) {
            Some("bot_mismatch")
        } else if row["exact"] == true && !comparison.full {
            Some("exact_mismatch")
        } else {
            None
        };
        if let Some(reason) = reason {
            stop(&self.stopped, sample.id, reason);
            return Err(reason);
        }
        if !comparison.module_change && !self.stopped.load(Ordering::Acquire) {
            c.allow_cache_reuse();
        }
        Ok("match")
    }
}

pub(super) async fn receive(s: &Sample) -> Outcome<Pending> {
    let prepared = s
        .result
        .get()
        .ok_or("unfinished")?
        .as_ref()
        .map_err(|e| *e)?;
    let ticket = prepared.ticket.lock().take().ok_or("no_ticket")??;
    let remaining = TTL.checked_sub(s.received.elapsed()).ok_or("expired")?;
    tokio::time::timeout(remaining, ticket)
        .await
        .map_err(|_| "expired")?
        .map_err(|_| "worker_gone")?
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn timeout_is_counted_once_per_window() {
        let mut w = Windows::default();
        assert!(w.accept(1, 1));
        assert!(!w.timeout(2));
        assert!(!w.accept(1, 1));
        assert!(w.accept(1, 2));
        assert!(w.timeout(2));
        assert!(w.accept(2, 1));
        assert!(!w.timeout(2));
    }
}
