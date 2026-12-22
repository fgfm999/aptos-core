// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

//! Synchronous phases on the Shadow VM caller thread. Worker time is measured
//! as wall time around the entire BlockSTM call, never summed across workers.
use std::{
    cell::Cell,
    time::{Duration, Instant},
};

#[derive(Default, Clone, Copy, Debug)]
pub struct ShadowTiming {
    pub gap_reused: bool,
    pub cache_ready: Duration,
    pub framework_prefetch: Duration,
    pub block_execution: Duration,
}

thread_local! {
    static TIMING: Cell<ShadowTiming> = Cell::new(ShadowTiming::default());
}

pub(crate) fn record_gap_reuse() {
    let mut timing = TIMING.get();
    timing.gap_reused = true;
    TIMING.set(timing);
}

pub fn take() -> ShadowTiming {
    TIMING.take()
}

pub fn measure<T>(phase: fn(&mut ShadowTiming) -> &mut Duration, f: impl FnOnce() -> T) -> T {
    if !aptos_vm_logging::is_shadow_execution() {
        return f();
    }
    let start = Instant::now();
    let result = f();
    let mut timing = TIMING.get();
    *phase(&mut timing) += start.elapsed();
    TIMING.set(timing);
    result
}
