// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE
use super::*;
use aptos_execution_probe::compare::quantile;
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fs::{self, File},
    io::{BufWriter, Write},
    path::Path,
};
struct Pair {
    at: Instant,
    formal: Option<Block>,
    pred: Option<Block>,
    verdict: Option<p::Verdict>,
}
impl Pair {
    fn evaluate(&self) -> (&'static str, Option<usize>) {
        let (Some(f), Some(p), Some(v)) = (&self.formal, &self.pred, &self.verdict) else {
            return ("unknown", None);
        };
        if f.meta.parent_block_id != p.meta.parent_block_id {
            return ("wrong_parent", None);
        }
        let a = &f.meta.transaction_data;
        let b = &p.meta.transaction_data;
        if a != b {
            return (
                "different",
                Some(
                    a.iter()
                        .zip(b)
                        .position(|(x, y)| x != y)
                        .unwrap_or(a.len().min(b.len())),
                ),
            );
        }
        if v.candidate_id != p.meta.candidate_id || v.block_id != p.meta.block_id {
            return ("wrong_candidate", None);
        }
        if v.status != "match"
            || v.user_match != Some(true)
            || v.bcs_match != Some(true)
            || v.bot_match != Some(true)
        {
            return ("reject", None);
        }
        (if a.is_empty() { "empty" } else { "match" }, None)
    }
}
fn ms(a: Instant, b: Instant) -> f64 {
    if a >= b {
        a.duration_since(b).as_secs_f64() * 1000.
    } else {
        -ms(b, a)
    }
}
pub(super) struct Report {
    dir: PathBuf,
    csv: BufWriter<File>,
    failures: BufWriter<File>,
    anchors: BufWriter<File>,
    pub segments: u64,
    pub partial_prediction: bool,
    pub partial_formal: bool,
    session: String,
    generation: u64,
    pending: HashMap<Vec<u8>, Pair>,
    bytes: usize,
    seen: VecDeque<Vec<u8>>,
    counts: BTreeMap<String, u64>,
    leads: Vec<f64>,
    last: Instant,
}
impl Report {
    pub fn new(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir)?;
        let create = |name: &str| File::create_new(dir.join(name)).map(BufWriter::new);
        let mut csv = create("matches.csv")?;
        writeln!(csv,"segment,formal_session_id,stream_generation,block_id,parent_id,candidate_id,epoch,round,window_id,window_pos,formal_count,prediction_count,first_ms,last_ms,assembled_ms,status,first_diff,metadata_match")?;
        let mut anchors = create("formal.csv")?;
        writeln!(
            anchors,
            "segment,formal_session_id,stream_generation,block_id,bot_count"
        )?;
        Ok(Self {
            dir: dir.into(),
            csv,
            anchors,
            failures: create("failures.jsonl")?,
            segments: 0,
            session: String::new(),
            generation: 0,
            pending: Default::default(),
            bytes: 0,
            seen: Default::default(),
            counts: Default::default(),
            leads: vec![],
            partial_formal: false,
            partial_prediction: false,
            last: Instant::now(),
        })
    }
    pub fn ready(&mut self, f: &f::ProbeEvent, p: &p::PredictionEvent) -> Result<()> {
        self.segments += 1;
        self.session = f.session_id.clone();
        self.generation = f.stream_generation;
        let Some(Body::Ready(ready)) = &p.body else {
            anyhow::bail!("missing ready")
        };
        let mut log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join("segments.jsonl"))?;
        writeln!(
            log,
            "{}",
            json!({
                "segment":self.segments,"formal_session_id":self.session,
                "stream_generation":self.generation,"chain_id":f.chain_id,
                "prediction_session_id":p.session_id,"observer_generation":p.observer_generation,
                "tree_generation":p.tree_generation,"sample_rate":ready.sample_rate,
                "window":ready.window,"startup_filter":ready.transaction_filter_json,
                "subscription_filter":ready.subscription_filter_json
            })
        )?;
        eprintln!(
            "segment {} formal {} generation {} prediction {}",
            self.segments, self.session, self.generation, p.session_id
        );
        Ok(())
    }
    fn count(&mut self, k: &str) {
        *self.counts.entry(k.into()).or_default() += 1;
    }
    pub fn failure(&mut self, mut row: serde_json::Value) -> Result<()> {
        row["segment"] = json!(self.segments);
        writeln!(self.failures, "{row}")?;
        Ok(())
    }
    pub fn verdict(&mut self, v: p::Verdict, at: Instant) -> Result<()> {
        self.update(v.block_id.clone(), at, None, Some(v))
    }
    pub fn block(&mut self, b: Block, formal: bool) -> Result<()> {
        if formal {
            writeln!(
                self.anchors,
                "{},{},{},{},{}",
                self.segments,
                self.session,
                self.generation,
                hex::encode(&b.meta.block_id),
                b.meta.transaction_data.len()
            )?;
        }
        self.count(if formal { "formal" } else { "predictions" });
        self.update(b.meta.block_id.clone(), b.first, Some((b, formal)), None)
    }
    fn update(
        &mut self,
        id: Vec<u8>,
        at: Instant,
        b: Option<(Block, bool)>,
        v: Option<p::Verdict>,
    ) -> Result<()> {
        if self.seen.contains(&id) {
            self.count("duplicate");
            return self.failure(json!({"duplicate":hex::encode(id)}));
        }
        let pair = self.pending.entry(id.clone()).or_insert_with(|| Pair {
            at,
            formal: None,
            pred: None,
            verdict: None,
        });
        pair.at = pair.at.min(at);
        if let Some((block, formal)) = b {
            let dst = if formal {
                &mut pair.formal
            } else {
                &mut pair.pred
            };
            if dst.is_some() {
                self.count("duplicate");
                return self.failure(json!({"duplicate":hex::encode(id)}));
            }
            self.bytes += block.bytes;
            *dst = Some(block);
        }
        if let Some(v) = v {
            ensure!(pair.verdict.is_none(), "duplicate verdict");
            pair.verdict = Some(v);
        }
        if pair.at.elapsed() >= Duration::from_secs(2) {
            self.remove(&id, "expired")?
        } else if pair.formal.is_some() && pair.pred.is_some() && pair.verdict.is_some() {
            self.remove(&id, "complete")?
        }
        while self.bytes > 64 << 20 || self.pending.len() > 512 {
            let oldest = self
                .pending
                .iter()
                .min_by_key(|(_, p)| p.at)
                .unwrap()
                .0
                .clone();
            self.remove(&oldest, "capacity")?;
        }
        Ok(())
    }
    fn remove(&mut self, id: &[u8], reason: &str) -> Result<()> {
        let pair = self.pending.remove(id).unwrap();
        self.seen.push_back(id.to_vec());
        if self.seen.len() > 1024 {
            self.seen.pop_front();
        }
        let id = hex::encode(id);
        self.bytes -= pair
            .formal
            .iter()
            .chain(&pair.pred)
            .map(|b| b.bytes)
            .sum::<usize>();
        if pair.pred.is_none() && pair.verdict.is_none() {
            // Ordinary formal blocks outside sampling windows are not misses.
            if reason == "capacity" {
                self.count("formal_evicted");
            }
            return Ok(());
        }
        let (status, diff) = if reason == "complete" {
            pair.evaluate()
        } else {
            ("unknown", None)
        };
        self.count(status);
        if !matches!(status, "match" | "empty") {
            self.failure(json!({"block_id":id,"reason":reason,"status":status,"formal":pair.formal.is_some(),"prediction":pair.pred.is_some(),"verdict":pair.verdict.as_ref().map(|v|(&v.status,&v.reason)),"first_diff":diff}))?;
        }
        if let (Some(f), Some(p)) = (pair.formal, pair.pred) {
            let lead = ms(f.last, p.last);
            if status == "match" {
                self.leads.push(lead);
            }
            let m = p.meta;
            writeln!(
                self.csv,
                "{},{},{},{},{},{},{},{},{},{},{},{},{:.6},{:.6},{:.6},{},{},{}",
                self.segments,
                self.session,
                self.generation,
                id,
                hex::encode(m.parent_block_id),
                m.candidate_id,
                m.epoch,
                m.round,
                m.window_id,
                m.window_pos,
                f.meta.transaction_data.len(),
                m.transaction_data.len(),
                ms(f.first, p.first),
                lead,
                ms(f.assembled, p.assembled),
                status,
                diff.map(|d| d.to_string()).unwrap_or_default(),
                pair.verdict
                    .and_then(|v| v.metadata_match)
                    .map(|v| v.to_string())
                    .unwrap_or_default()
            )?;
        }
        Ok(())
    }
    pub fn tick(&mut self) -> Result<()> {
        for id in self
            .pending
            .iter()
            .filter(|(_, p)| p.at.elapsed() >= Duration::from_secs(2))
            .map(|(i, _)| i.clone())
            .collect::<Vec<_>>()
        {
            self.remove(&id, "expired")?
        }
        if self.last.elapsed() >= Duration::from_secs(5) {
            self.summary()?
        }
        Ok(())
    }
    pub fn close(&mut self, reason: &str) -> Result<()> {
        if self.partial_formal || self.partial_prediction {
            self.count("truncated");
            self.failure(json!({"truncated_formal":self.partial_formal,"truncated_prediction":self.partial_prediction}))?;
        }
        self.partial_formal = false;
        self.partial_prediction = false;
        for id in self.pending.keys().cloned().collect::<Vec<_>>() {
            self.remove(&id, reason)?
        }
        self.seen.clear();
        if reason == "disconnected" {
            self.count("connection_errors");
        }
        self.summary()
    }
    fn summary(&mut self) -> Result<()> {
        self.csv.flush()?;
        self.failures.flush()?;
        self.anchors.flush()?;
        self.leads.sort_unstable_by(f64::total_cmp);
        let n = |threshold: f64| self.leads.iter().filter(|&&v| v >= threshold).count();
        let q = |x| quantile(&self.leads, x);
        let data = json!({"segments":self.segments,"counts":self.counts,"matched_nonempty_last_ms":{"p10":q(0.1),"p50":q(0.5),"p95":q(0.95),"p99":q(0.99),"negative":self.leads.len()-n(0.),"ge5":n(5.),"ge10":n(10.),"ge15":n(15.)},"coverage":null,"requires":"OBSERVER_D2 manifest"});
        let tmp = self.dir.join("summary.tmp");
        fs::write(&tmp, serde_json::to_vec_pretty(&data)?)?;
        fs::rename(tmp, self.dir.join("summary.json"))?;
        self.last = Instant::now();
        Ok(())
    }
}
