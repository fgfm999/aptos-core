// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

//! Observer-only measurement. No prediction is consumed by the execution pipeline.
use super::payload_shadow;
use crate::{
    consensus_observer::network::observer_message::BlockPayload,
    transaction_deduper::TransactionDeduper, transaction_shuffler::TransactionShuffler,
};
use aptos_consensus_types::block::Block;
use aptos_crypto::HashValue;
use aptos_infallible::Mutex;
use aptos_types::transaction::{
    signature_verified_transaction::SignatureVerifiedTransaction, SignedTransaction,
};
use once_cell::sync::{Lazy, OnceCell};
use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::Instant,
};
use tokio::sync::Semaphore;

const HISTORY: usize = 512;
static STATE: Lazy<Mutex<Tracker>> = Lazy::new(|| Mutex::new(Tracker::default()));
static WORKER: Lazy<Semaphore> = Lazy::new(|| Semaphore::new(1));

#[derive(Clone)]
pub(super) struct Rules {
    epoch: u64,
    dedup: Arc<dyn TransactionDeduper>,
    shuffle: Arc<dyn TransactionShuffler>,
    filter: bool,
}

pub(super) struct Prediction {
    hashes: Vec<HashValue>,
    ready: Instant,
}

struct Sample {
    parent: Option<HashValue>,
    received: Instant,
    verified: Instant,
    limit_match: Option<bool>,
    count: usize,
    encrypted: bool,
    limit: Option<u64>,
    gas: Option<u64>,
    result: Arc<OnceCell<Prediction>>,
    skipped: Option<&'static str>,
}

#[derive(Default)]
struct Entry {
    verified: Option<(u64, u64, Instant)>,
    order: Option<Instant>,
    done: Option<Instant>,
    sample: Option<Sample>,
}

#[derive(Default)]
struct Tracker {
    rules: Option<Rules>,
    ids: VecDeque<HashValue>,
    blocks: HashMap<HashValue, Entry>,
}

impl Tracker {
    fn entry(&mut self, id: HashValue) -> &mut Entry {
        if !self.blocks.contains_key(&id) {
            if self.ids.len() >= HISTORY {
                if let Some(old) = self.ids.pop_front() {
                    self.blocks.remove(&old);
                }
            }
            self.ids.push_back(id);
        }
        self.blocks.entry(id).or_default()
    }

    // Never consult the ordered chain or a previous payload verified after this ingress.
    fn guess(&self, epoch: u64, round: u64, at: Instant) -> Option<HashValue> {
        let prev = round.checked_sub(1)?;
        let mut candidates = self.blocks.iter().filter_map(|(id, b)| {
            let (e, r, t) = b.verified?;
            (e == epoch && r == prev && t <= at).then_some(*id)
        });
        let first = candidates.next()?;
        candidates.next().is_none().then_some(first)
    }
}

pub(crate) fn epoch(
    epoch: u64,
    dedup: Arc<dyn TransactionDeduper>,
    shuffle: Arc<dyn TransactionShuffler>,
    filter: bool,
) {
    *STATE.lock() = Tracker {
        rules: Some(Rules {
            epoch,
            dedup,
            shuffle,
            filter,
        }),
        ..Default::default()
    };
}

pub(crate) fn reset() {
    payload_shadow::reset();
    let mut state = STATE.lock();
    state.blocks.clear();
    state.ids.clear();
}

fn sampled(id: HashValue) -> bool {
    id.as_ref()[0] & 15 == 0
}

pub(crate) fn order(id: HashValue, at: Instant) {
    payload_shadow::order(id, at);
    if sampled(id) {
        STATE.lock().entry(id).order.get_or_insert(at);
    }
}

impl Rules {
    pub(super) fn supports(&self, epoch: u64) -> bool {
        self.epoch == epoch && !self.filter
    }

    pub(super) fn prepare(
        &self,
        txns: Vec<SignedTransaction>,
        limit: Option<u64>,
        record: Option<&OnceCell<Prediction>>,
    ) -> Vec<SignedTransaction> {
        let mut ordered = self.shuffle.shuffle(self.dedup.dedup(txns));
        if let Some(n) = limit {
            ordered.truncate(n as usize);
        }
        if let Some(record) = record {
            let hashes = ordered
                .iter()
                .map(SignedTransaction::committed_hash)
                .collect();
            let _ = record.set(Prediction {
                hashes,
                ready: Instant::now(),
            });
        }
        ordered
    }
}

pub(crate) fn verified(payload: &BlockPayload, received: Instant, verified: Instant) {
    let id = payload.block().id();
    let epoch = payload.epoch();
    let round = payload.round();
    let p0 = sampled(id) && aptos_logger::enabled!(aptos_logger::Level::Info);
    let d2 = payload_shadow::enabled();
    let (parent, rules) = {
        let mut state = STATE.lock();
        let entry = state.entry(id);
        if entry.verified.is_some() {
            return;
        }
        entry.verified = Some((epoch, round, verified));
        if !p0 && !d2 {
            return;
        }
        (state.guess(epoch, round, received), state.rules.clone())
    };
    let result = Arc::new(OnceCell::new());
    let shared = d2
        && payload_shadow::verified(
            payload,
            received,
            verified,
            parent,
            rules.clone(),
            p0.then(|| result.clone()),
        );
    if !p0 {
        return;
    }
    let input = payload.transaction_payload();
    // Replay only the user transaction list. Never read the ordered block here.
    let txns = input.transaction_slice();
    let limit = input.transaction_limit();
    let encrypted = txns.iter().any(SignedTransaction::is_encrypted_txn);
    let mut sample = Sample {
        limit_match: None,
        parent,
        received,
        verified,
        count: txns.len(),
        encrypted,
        limit,
        gas: input.gas_limit(),
        result,
        skipped: None,
    };
    match rules.filter(|r| r.epoch == epoch) {
        None => sample.skipped = Some("no_epoch_rules"),
        Some(_) if encrypted => sample.skipped = Some("encrypted"),
        Some(r) if r.filter => sample.skipped = Some("block_filter"),
        Some(_) if shared => {},
        Some(r) => {
            if let Ok(permit) = WORKER.try_acquire() {
                let txns = txns.to_vec();
                let result = sample.result.clone();
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    r.prepare(txns, limit, Some(&result));
                });
            } else {
                sample.skipped = Some("worker_busy");
            }
        },
    }
    STATE.lock().entry(id).sample = Some(sample);
}

pub(super) fn delta(end: Instant, start: Instant) -> i64 {
    if end >= start {
        end.duration_since(start).as_micros() as i64
    } else {
        -(start.duration_since(end).as_micros() as i64)
    }
}

fn lead(start: Instant, ready: Instant, parent: Option<Instant>) -> Option<i64> {
    parent.map(|t| delta(start, ready.max(t)).max(0))
}

pub(crate) fn prepared(id: HashValue, limit: Option<u64>) {
    payload_shadow::prepared(id, limit);
    if sampled(id) {
        if let Some(sample) = STATE
            .lock()
            .blocks
            .get_mut(&id)
            .and_then(|e| e.sample.as_mut())
        {
            sample.limit_match = Some(sample.limit == limit);
        }
    }
}

fn compare_order(
    prediction: Option<&Prediction>,
    actual: impl Iterator<Item = HashValue>,
) -> Option<bool> {
    prediction.map(|p| p.hashes.iter().copied().eq(actual))
}

pub(crate) fn executed(
    block: &Block,
    start: Instant,
    done: Instant,
    actual: &[SignatureVerifiedTransaction],
    gas: Option<u64>,
    randomness: bool,
) {
    let id = block.id();
    let (sample, order, parent_done) = {
        let mut state = STATE.lock();
        let Some(entry) = state.blocks.get_mut(&id) else {
            return;
        };
        entry.done.get_or_insert(done);
        let Some(sample) = entry.sample.take() else {
            return;
        };
        (
            sample,
            entry.order,
            state.blocks.get(&block.parent_id()).and_then(|p| p.done),
        )
    };
    let prediction = sample.result.get().filter(|p| p.ready <= done);
    let order_match = compare_order(
        prediction,
        actual.iter().map(SignatureVerifiedTransaction::hash),
    );
    let parent_match = sample.parent.map(|p| p == block.parent_id());
    let before_order = order.map(|t| sample.verified < t);
    let skip = sample
        .skipped
        .or_else(|| prediction.is_none().then_some("unfinished"));
    aptos_logger::info!(
        "OBSERVER_PREDICTION {}",
        serde_json::json!({
          "epoch":block.epoch(),"round":block.round(),"block_id":id.to_hex(),
          "parent_id":block.parent_id().to_hex(),"predicted_parent":sample.parent.map(|p|p.to_hex()),
          "parent_match":parent_match,"order_match":order_match,"skip":skip,
          "raw_count":sample.count,"predicted_count":prediction.map(|p|p.hashes.len()),"actual_count":actual.len(),
          "encrypted":sample.encrypted,"randomness":randomness,
          "validator_txns":block.validator_txns().map_or(0,|v|v.len()),
          "limit_match":sample.limit_match,"gas_match":sample.gas==gas,
          "failed_authors":block.block_data().failed_authors().map_or(0,|v|v.len()),
          "verified_before_order":before_order,
          "prediction_before_order":prediction.and_then(|p|order.map(|t|p.ready<t)),
          "verified_us":delta(sample.verified,sample.received),
          "order_us":order.map(|t|delta(t,sample.received)),
          "parent_done_us":parent_done.map(|t|delta(t,sample.received)),
          "prediction_us":prediction.map(|p|delta(p.ready,sample.received)),
          "start_us":delta(start,sample.received),"done_us":delta(done,sample.received),
          "lead_us":lead(start,sample.verified,parent_done),
          "prepared_lead_us":prediction.and_then(|p|lead(start,p.ready,parent_done))
        })
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn signed_payload_preserves_truncated_order_and_verification() {
        use aptos_types::{
            account_address::AccountAddress,
            test_helpers::transaction_test_helpers::get_test_signed_txn, transaction::Transaction,
        };

        let (private, public) = aptos_keygen::KeyGen::from_os_rng().generate_ed25519_keypair();
        let txns: Vec<_> = (0..3)
            .map(|seq| {
                get_test_signed_txn(AccountAddress::ONE, seq, &private, public.clone(), None)
            })
            .collect();
        let expected = vec![txns[0].committed_hash(), txns[1].committed_hash()];
        let rules = Rules {
            epoch: 1,
            dedup: Arc::new(crate::transaction_deduper::NoOpDeduper {}),
            shuffle: Arc::new(crate::transaction_shuffler::NoOpShuffler {}),
            filter: false,
        };
        let record = OnceCell::new();
        let ordered = rules.prepare(txns, Some(2), Some(&record));
        assert_eq!(record.get().unwrap().hashes, expected);
        let verified = ordered
            .into_iter()
            .map(|txn| {
                let user = SignatureVerifiedTransaction::from(Transaction::UserTransaction(txn));
                assert!(user.is_valid());
                user.hash()
            })
            .collect::<Vec<_>>();
        assert_eq!(verified, expected);
    }

    fn id(i: u64) -> HashValue {
        let mut bytes = [0; 32];
        bytes[1..9].copy_from_slice(&i.to_le_bytes());
        HashValue::new(bytes)
    }

    #[test]
    fn prediction_requires_unique_previous_round_known_at_ingress() {
        let mut tracker = Tracker::default();
        let t = Instant::now();
        tracker.entry(id(1)).verified = Some((8, 6, t));
        assert_eq!(tracker.guess(8, 7, t), Some(id(1)));
        assert_eq!(tracker.guess(8, 8, t), None);
        assert_eq!(tracker.guess(9, 7, t), None);
        assert_eq!(tracker.guess(8, 0, t), None);
        let later = t + Duration::from_millis(2);
        tracker.entry(id(2)).verified = Some((8, 6, later));
        assert_eq!(tracker.guess(8, 7, t), Some(id(1)));
        assert_eq!(tracker.guess(8, 7, later), None);
    }

    #[test]
    fn parent_completion_and_prepare_both_gate_the_window() {
        let t = Instant::now();
        let at = |ms| t + Duration::from_millis(ms);
        assert_eq!(lead(at(40), at(2), Some(at(30))), Some(10_000));
        assert_eq!(lead(at(40), at(37), Some(at(30))), Some(3_000));
        assert_eq!(lead(at(40), at(45), Some(at(30))), Some(0));
        assert_eq!(lead(at(40), at(7), None), None);
        assert_eq!(delta(t, at(7)), -7000);
    }

    #[test]
    fn order_includes_position_length_and_duplicate_hashes() {
        let p = Prediction {
            hashes: vec![id(2), id(1), id(1)],
            ready: Instant::now(),
        };
        assert_eq!(
            compare_order(Some(&p), [id(2), id(1), id(1)].into_iter()),
            Some(true)
        );
        assert_eq!(
            compare_order(Some(&p), [id(1), id(2), id(1)].into_iter()),
            Some(false)
        );
        assert_eq!(
            compare_order(Some(&p), [id(2), id(1)].into_iter()),
            Some(false)
        );
        assert_eq!(compare_order(None, std::iter::empty()), None);
    }

    #[test]
    fn history_is_bounded_and_duplicates_do_not_evict_parents() {
        let mut t = Tracker::default();
        for i in 0..HISTORY as u64 {
            t.entry(id(i));
            t.entry(id(i));
        }
        assert_eq!(t.blocks.len(), HISTORY);
        assert!(t.blocks.contains_key(&id(0)));
        t.entry(id(HISTORY as u64));
        assert!(!t.blocks.contains_key(&id(0)));
        assert_eq!(t.ids.len(), HISTORY);
    }
}
