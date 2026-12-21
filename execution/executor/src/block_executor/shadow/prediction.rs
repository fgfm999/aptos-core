// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

//! Output-only Observer execution. Cache reuse needs a positive acknowledgement
//! from comparison against the real parent, never just adjacent block IDs.
use super::*;
use aptos_execution_probe::{
    payload::convert_bcs_one,
    wire::{ExecutedTransactionData, TransactionId},
    DiagnosticFilter,
};
use aptos_types::state_store::state_key::inner::StateKeyInner;

pub struct PredictionInput {
    pub block: HashValue,
    pub parent: HashValue,
    pub epoch: u64,
    pub generation: u64,
    pub version: u64,
    pub config: BlockExecutorConfigFromOnchain,
    pub txns: Vec<SignatureVerifiedTransaction>,
    pub aux: Vec<AuxiliaryInfo>,
}

#[derive(Default)]
pub struct PredictionVm {
    engine: Engine,
    validated: Option<Arc<AtomicBool>>,
    depth: u64,
}

pub struct Candidate {
    input: Input,
    output: Output,
    encoded: Vec<ExecutedTransactionData>,
    validated: Arc<AtomicBool>,
    pub start: Instant,
    pub done: Instant,
    pub ready: Instant,
    pub depth: u64,
    pub bytes: usize,
    pub cache_ready: Duration,
    pub framework_prefetch: Duration,
    pub block_execution: Duration,
}

pub struct Comparison {
    pub full: bool,
    pub metadata: bool,
    pub epilogue: bool,
    pub user_diff: Option<(usize, HashValue, &'static str)>,
    pub bcs_match: bool,
    pub bot_match: Option<bool>,
    pub bot_count: Option<usize>,
    pub predicted_count: Option<usize>,
    pub module_change: bool,
}

fn invalidates(output: &TransactionOutput) -> bool {
    output.events().iter().any(|e| e.is_new_epoch_event())
        || output
            .write_set()
            .write_op_iter()
            .any(|(key, _)| matches!(key.inner(),StateKeyInner::AccessPath(p) if p.is_code()))
}

fn encode(
    txn: &Transaction,
    output: &TransactionOutput,
    index: usize,
) -> Option<ExecutedTransactionData> {
    if !matches!(output.status(), TransactionStatus::Keep(s) if s.is_success()) {
        return None;
    }
    txn.try_as_signed_user_txn()?;
    Some(convert_bcs_one(
        &TransactionId {
            hash: txn.committed_hash().to_vec(),
            transaction_index: index as u32,
        },
        txn,
        output,
    ))
}

fn difference(a: &TransactionOutput, b: &TransactionOutput) -> Option<&'static str> {
    if a.status() != b.status() {
        Some("status")
    } else if a.gas_used() != b.gas_used() {
        Some("gas")
    } else if a.events() != b.events() {
        Some("events")
    } else if a.write_set() != b.write_set() {
        Some("write_set")
    } else if a.auxiliary_data() != b.auxiliary_data() {
        Some("diagnostics")
    } else if !matches!((bcs::to_bytes(a),bcs::to_bytes(b)),(Ok(x),Ok(y)) if x==y) {
        Some("output_bcs")
    } else {
        None
    }
}

impl PredictionVm {
    pub fn run(
        &mut self,
        job: PredictionInput,
        view: CachedStateView,
        concurrency: usize,
        admit: impl FnOnce() -> Option<Instant>,
    ) -> Result<Option<Candidate>, &'static str> {
        if view.next_version() != job.version
            || job.txns.is_empty()
            || job.txns.len() != job.aux.len()
        {
            return Err("invalid_view");
        }
        let input = Input {
            block: job.block,
            parent: job.parent,
            epoch: job.epoch,
            version: job.version,
            config: job.config,
            provider: DefaultTxnProvider::new(job.txns, job.aux),
        };
        if !self
            .validated
            .as_ref()
            .is_some_and(|v| v.load(Ordering::Acquire))
            || !self.engine.cached.as_ref().is_some_and(|(g, e, id, _)| {
                (*g, *e, *id) == (job.generation, input.epoch, input.parent)
            })
        {
            self.engine.cached = None;
        }
        let Some((output, consecutive, start)) = self
            .engine
            .execute_if(&input, &view, job.generation, concurrency, admit)
            .map_err(|_| "vm_error")?
        else {
            return Ok(None);
        };
        drop(view);
        let done = Instant::now();
        self.depth = if consecutive { self.depth + 1 } else { 1 };
        let validated = Arc::new(AtomicBool::new(false));
        self.validated = Some(validated.clone());
        if output.outputs.len()
            != input.provider.get_txns().len() + usize::from(output.epilogue.is_some())
        {
            return Err("output_length");
        }
        let mut encoded = vec![];
        let mut index = 0;
        let mut bytes = 0usize;
        for (txn, o) in input
            .provider
            .get_txns()
            .iter()
            .map(|t| t.borrow_into_inner())
            .chain(output.epilogue.iter())
            .zip(&output.outputs)
        {
            bytes = bytes
                .saturating_add(bcs::serialized_size(o).map_err(|_| "encode_error")?)
                .saturating_add(bcs::serialized_size(txn).map_err(|_| "encode_error")?);
            if bytes > 32 << 20 {
                return Err("oversize_output");
            }
            if let Some(data) = encode(txn, o, index) {
                if !data.data_complete {
                    return Err("encode_error");
                }
                encoded.push(data);
            }
            index += usize::from(o.status().is_kept());
        }
        Ok(Some(Candidate {
            input,
            cache_ready: output.phases.cache_ready,
            framework_prefetch: output.phases.framework_prefetch,
            block_execution: output.phases.block_execution,
            output,
            validated,
            encoded,
            start,
            done,
            ready: Instant::now(),
            depth: self.depth,
            bytes: bytes * 2,
        }))
    }
}

impl Candidate {
    #[cfg(test)]
    pub(super) fn check_differences(&mut self, formal: &ExecutionOutput) {
        assert_eq!(self.encoded.len(), 1);
        assert_eq!(self.encoded[0].transaction_index, 1);
        let metadata = std::mem::replace(
            &mut self.output.outputs[0],
            TransactionOutput::new_empty_success(),
        );
        let diff = self.compare(formal, None).unwrap();
        assert!(!diff.metadata && !diff.full && diff.bcs_match && diff.user_diff.is_none());
        self.output.outputs[0] = metadata;
        self.encoded[0].execution_output_bcs.push(0);
        assert!(!self.compare(formal, None).unwrap().bcs_match);
        self.encoded[0].execution_output_bcs.pop();
        self.output.outputs[1] = TransactionOutput::new_empty_success();
        let bad = self.compare(formal, None).unwrap();
        assert!(!bad.full);
        assert_eq!(bad.user_diff.unwrap().0, 1);
    }

    /// Reassemble the formal input order by status. Repeated hashes occupy
    /// distinct positions. Probe indices advance only on committed rows.
    pub fn compare(
        &self,
        formal: &ExecutionOutput,
        filter: Option<&DiagnosticFilter>,
    ) -> Result<Comparison, &'static str> {
        let txns = self.input.provider.get_txns();
        if formal.next_epoch_state.is_some()
            || formal.first_version != self.input.version
            || formal.statuses_for_input_txns.len() != txns.len()
        {
            return Err("formal_context");
        }
        let mut keep = formal.to_commit.iter();
        let mut discard = formal.to_discard.iter();
        let mut retry = formal.to_retry.iter();
        let mut index = 0;
        let mut predicted_index = 0;
        let mut actual = vec![];
        let mut bot = vec![];
        let mut predicted = vec![];
        let mut user_diff = None;
        let mut metadata = false;
        let mut module_change = self.output.outputs.iter().any(invalidates);
        for (i, ((t, o), status)) in txns
            .iter()
            .zip(&self.output.outputs)
            .zip(&formal.statuses_for_input_txns)
            .enumerate()
        {
            let (txn, out, _) = match status {
                TransactionStatus::Keep(_) => keep.next(),
                TransactionStatus::Discard(_) => discard.next(),
                TransactionStatus::Retry => retry.next(),
            }
            .ok_or("formal_partition")?;
            module_change |= invalidates(out);
            let input = t.borrow_into_inner();
            if i == 0 {
                metadata = txn == input && difference(out, o).is_none();
            } else {
                let user = txn.try_as_signed_user_txn().ok_or("formal_user")?;
                if user_diff.is_none() {
                    let field = if txn != input {
                        Some("transaction")
                    } else {
                        difference(out, o)
                    };
                    user_diff = field.map(|f| (i, txn.committed_hash(), f));
                }
                if let Some(data) = encode(txn, out, index) {
                    if !data.data_complete {
                        return Err("formal_encode");
                    }
                    if filter.is_some_and(|f| f.matches(user, out)) {
                        bot.push(actual.len());
                    }
                    actual.push(data);
                }
                if matches!(o.status(),TransactionStatus::Keep(s) if s.is_success()) {
                    let p = input.try_as_signed_user_txn().ok_or("candidate_user")?;
                    if filter.is_some_and(|f| f.matches(p, o)) {
                        predicted.push(predicted_index);
                    }
                    predicted_index += 1;
                }
            }
            index += usize::from(status.is_kept());
        }
        let epilogue = match (keep.next(), self.output.epilogue.as_ref()) {
            (None, None) => true,
            (Some((txn, o, _)), Some(p)) => {
                txn == p && difference(o, &self.output.outputs[txns.len()]).is_none()
            },
            _ => false,
        };
        if keep.next().is_some() || discard.next().is_some() || retry.next().is_some() {
            return Err("formal_partition");
        }
        module_change |= formal.to_commit.transaction_outputs.iter().any(invalidates);
        let full = compare(&self.input, formal, &self.output).is_ok();
        let bcs_match = actual == self.encoded;
        let bot_match = filter.map(|_| {
            bot.iter()
                .map(|&i| &actual[i])
                .eq(predicted.iter().map(|&i| &self.encoded[i]))
        });
        Ok(Comparison {
            full,
            metadata,
            epilogue,
            user_diff,
            bcs_match,
            bot_match,
            bot_count: filter.map(|_| bot.len()),
            predicted_count: filter.map(|_| predicted.len()),
            module_change,
        })
    }

    pub fn allow_cache_reuse(&self) {
        self.validated.store(true, Ordering::Release);
    }
}
