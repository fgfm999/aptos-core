// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

// Mirrors proto/prediction_probe.proto
pub const VERSION: u32 = 1;
#[derive(Clone, PartialEq, prost::Message)]
pub struct SubscribeRequest {
    #[prost(uint32, tag = "1")]
    pub protocol_version: u32,
    #[prost(string, tag = "2")]
    pub transaction_filter_json: String,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct Ready {
    #[prost(uint32, tag = "1")]
    pub protocol_version: u32,
    #[prost(uint32, tag = "2")]
    pub bcs_schema_version: u32,
    #[prost(string, tag = "3")]
    pub transaction_filter_json: String,
    #[prost(string, tag = "4")]
    pub subscription_filter_json: String,
    #[prost(uint32, tag = "5")]
    pub sample_rate: u32,
    #[prost(uint32, tag = "6")]
    pub window: u32,
    #[prost(uint32, tag = "7")]
    pub ttl_ms: u32,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct CandidateChunk {
    #[prost(uint64, tag = "1")]
    pub candidate_id: u64,
    #[prost(bytes = "vec", tag = "2")]
    pub block_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    pub parent_block_id: Vec<u8>,
    #[prost(uint64, tag = "4")]
    pub epoch: u64,
    #[prost(uint64, tag = "5")]
    pub round: u64,
    #[prost(uint64, tag = "6")]
    pub window_id: u64,
    #[prost(uint64, tag = "7")]
    pub window_pos: u64,
    #[prost(uint32, tag = "8")]
    pub chunk_index: u32,
    #[prost(bool, tag = "9")]
    pub last_chunk: bool,
    #[prost(message, repeated, tag = "10")]
    pub transaction_data: Vec<crate::wire::ExecutedTransactionData>,
    #[prost(uint64, optional, tag = "11")]
    pub block_timestamp_usecs: Option<u64>,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct Verdict {
    #[prost(uint64, tag = "1")]
    pub candidate_id: u64,
    #[prost(bytes = "vec", tag = "2")]
    pub block_id: Vec<u8>,
    #[prost(string, tag = "3")]
    pub status: String,
    #[prost(string, tag = "4")]
    pub reason: String,
    #[prost(bool, optional, tag = "5")]
    pub user_match: Option<bool>,
    #[prost(bool, optional, tag = "6")]
    pub bcs_match: Option<bool>,
    #[prost(bool, optional, tag = "7")]
    pub bot_match: Option<bool>,
    #[prost(bool, optional, tag = "8")]
    pub metadata_match: Option<bool>,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct Boundary {
    #[prost(string, tag = "1")]
    pub reason: String,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct PredictionEvent {
    #[prost(string, tag = "1")]
    pub session_id: String,
    #[prost(string, tag = "2")]
    pub formal_session_id: String,
    #[prost(uint32, tag = "3")]
    pub chain_id: u32,
    #[prost(uint64, tag = "4")]
    pub stream_generation: u64,
    #[prost(uint64, tag = "5")]
    pub observer_generation: u64,
    #[prost(uint64, tag = "6")]
    pub tree_generation: u64,
    #[prost(uint64, tag = "7")]
    pub dropped_blocks: u64,
    #[prost(oneof = "Body", tags = "8,9,10,11")]
    pub body: Option<Body>,
}
#[derive(Clone, PartialEq, prost::Oneof)]
pub enum Body {
    #[prost(message, tag = "8")]
    Ready(Ready),
    #[prost(message, tag = "9")]
    Candidate(CandidateChunk),
    #[prost(message, tag = "10")]
    Verdict(Verdict),
    #[prost(message, tag = "11")]
    Boundary(Boundary),
}
include!("prediction_service.rs");
