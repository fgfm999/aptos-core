// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE
use super::*;
use p::CandidateChunk;
use prost::Message;
pub(super) struct Block {
    pub meta: CandidateChunk,
    pub first: Instant,
    pub last: Instant,
    pub assembled: Instant,
    pub bytes: usize,
    done: u64,
}
#[derive(Default)]
pub(super) struct Assembler {
    current: Option<Block>,
    previous: Option<(u64, Vec<u8>)>,
}
impl Assembler {
    pub fn expired(&self) -> bool {
        self.current
            .as_ref()
            .is_some_and(|b| b.first.elapsed() >= Duration::from_secs(2))
    }
    pub fn partial(&self) -> bool {
        self.current.is_some()
    }
    pub fn push(
        &mut self,
        mut c: CandidateChunk,
        at: Instant,
        formal: bool,
        done: u64,
    ) -> Result<Option<Block>> {
        ensure!(
            c.block_id.len() == 32 && c.parent_block_id.len() == 32 && c.candidate_id != 0,
            "invalid block identity"
        );
        let bytes = c.encoded_len();
        let data = std::mem::take(&mut c.transaction_data);
        let last = std::mem::take(&mut c.last_chunk);
        ensure!(last || !data.is_empty(), "empty non-tail");
        if self.current.is_none() {
            ensure!(c.chunk_index == 0, "missing first chunk");
            if let Some((seq, id)) = &self.previous {
                ensure!(seq.checked_add(1) == Some(c.candidate_id), "sequence gap");
                ensure!(!formal || *id == c.parent_block_id, "formal parent gap");
            }
            self.current = Some(Block {
                meta: c.clone(),
                first: at,
                last: at,
                assembled: at,
                bytes: 0,
                done,
            });
        }
        let b = self.current.as_mut().unwrap();
        let m = &mut b.meta;
        ensure!(
            m.chunk_index == c.chunk_index
                && m.candidate_id == c.candidate_id
                && m.block_id == c.block_id
                && m.parent_block_id == c.parent_block_id
                && m.epoch == c.epoch
                && m.round == c.round
                && m.window_id == c.window_id
                && m.window_pos == c.window_pos
                && b.done == done,
            "chunk discontinuity"
        );
        b.bytes += bytes;
        ensure!(
            b.bytes <= 32 << 20 && at.duration_since(b.first) < Duration::from_secs(2),
            "chunk budget or expiry"
        );
        for d in data {
            ensure!(
                d.hash.len() == 32
                    && d.data_complete
                    && d.conversion_error.is_empty()
                    && !d.transaction_bcs.is_empty()
                    && !d.execution_output_bcs.is_empty(),
                "incomplete BCS"
            );
            ensure!(
                m.transaction_data
                    .last()
                    .is_none_or(|v| v.transaction_index < d.transaction_index),
                "non-increasing index"
            );
            m.transaction_data.push(d);
        }
        m.chunk_index += 1;
        if !last {
            return Ok(None);
        }
        self.previous = Some((c.candidate_id, c.block_id));
        b.last = at;
        b.assembled = Instant::now();
        Ok(self.current.take())
    }
}
