// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

pub mod counters;
pub mod log_schema;

pub mod prelude {
    pub use crate::{
        alert, counters::CRITICAL_ERRORS, disable_speculative_logging, speculative_debug,
        speculative_error, speculative_info, speculative_log, speculative_trace, speculative_warn,
    };
}

use crate::{
    counters::{CRITICAL_ERRORS, SPECULATIVE_LOGGING_ERRORS},
    log_schema::AdapterLogSchema,
};
use aptos_logger::{prelude::*, Level};
use aptos_speculative_state_helper::{SpeculativeEvent, SpeculativeEvents};
use arc_swap::ArcSwapOption;
use once_cell::sync::Lazy;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

struct VMLogEntry {
    level: Level,
    context: AdapterLogSchema,
    message: String,
}

impl VMLogEntry {
    fn new(level: Level, context: AdapterLogSchema, message: String) -> Self {
        Self {
            level,
            context,
            message,
        }
    }
}

// Implement dispatching for a recorded VM log entry to support recording
// as speculative logging event (and eventual dispatching as needed).
impl SpeculativeEvent for VMLogEntry {
    fn dispatch(self) {
        match self.level {
            Level::Error => {
                // TODO: Consider using SpeculativeCounter to increase CRITICAL_ERRORS
                // on the critical path instead of async dispatching.
                alert!(self.context, "{}", self.message);
            },
            Level::Warn => warn!(self.context, "{}", self.message),
            Level::Info => info!(self.context, "{}", self.message),
            Level::Debug => debug!(self.context, "{}", self.message),
            Level::Trace => trace!(self.context, "{}", self.message),
        }
    }
}

static BUFFERED_LOG_EVENTS: Lazy<ArcSwapOption<SpeculativeEvents<VMLogEntry>>> =
    Lazy::new(|| ArcSwapOption::from(None));

thread_local! {
    static SHADOW: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The caller and each BlockSTM worker enter this scope separately. A reused
/// pool thread must leave the scope even on unwind.
pub fn with_shadow_execution<T>(f: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            SHADOW.set(self.0);
        }
    }
    let _restore = Restore(SHADOW.replace(true));
    f()
}

pub fn is_shadow_execution() -> bool {
    SHADOW.get()
}

static DISABLE_SPECULATION: AtomicBool = AtomicBool::new(false);

/// Disables speculation, clears the BUFFERED_LOG_EVENTS and overrides the corresponding
/// errors on accesses. Dispatches log events directly.
/// This is useful to experiment with sharded block-stm, for example, as different shards
/// interfere with each others' speculative logging. This seems like the least intrusive
/// temporary workaround.
///
/// Note: THIS SHOULD NOT BE USED (other than one case in sharded block-stm prototype).
/// TODO: more proper solution.
pub fn disable_speculative_logging() {
    DISABLE_SPECULATION.store(true, Ordering::Relaxed);
}

fn speculation_disabled() -> bool {
    DISABLE_SPECULATION.load(Ordering::Relaxed)
}

/// Initializes the storage of speculative logs for num_txns many transactions.
pub fn init_speculative_logs(num_txns: usize) {
    if is_shadow_execution() {
        return;
    }
    if !speculation_disabled() {
        // +1 for potential BlockEpilogue transaction.
        BUFFERED_LOG_EVENTS.swap(Some(Arc::new(SpeculativeEvents::new(num_txns + 1))));
    }
}

/// Adds a message at a specified logging level and given context (that includes txn index)
/// to speculative buffer. Logs directly and logs a separate (new error) if the speculative
/// events storage is not initialized or appropriately sized.
pub fn speculative_log(level: Level, context: &AdapterLogSchema, message: String) {
    if is_shadow_execution() {
        return;
    }
    let txn_idx = context.get_txn_idx();

    if !context.speculation_supported() || speculation_disabled() {
        // Speculation isn't supported in the current mode, or disabled globally.
        // log the entry directly.
        let log_event = VMLogEntry::new(level, context.clone(), message);
        log_event.dispatch();
    } else {
        // Store in speculative log events.
        match &*BUFFERED_LOG_EVENTS.load() {
            Some(log_events) => {
                let log_event = VMLogEntry::new(level, context.clone(), message);
                if let Err(e) = log_events.record(txn_idx, log_event) {
                    speculative_alert!("{:?}", e);
                };
            },
            None => {
                speculative_alert!(
                    "Speculative state not initialized to log message = {}",
                    message
                );
            },
        };
    }
}

/// Flushes the first num_to_flush logs in the currently stored logs, and swaps the speculative
/// log / event storage with None. Must be called after block execution is complete as it
/// removes the storage from Arc.
pub fn flush_speculative_logs(num_to_flush: usize) {
    if is_shadow_execution() {
        return;
    }
    match BUFFERED_LOG_EVENTS.swap(None) {
        Some(log_events_ptr) => {
            match Arc::try_unwrap(log_events_ptr) {
                Ok(log_events) => log_events.flush(num_to_flush),
                Err(_) => {
                    speculative_alert!("Speculative log storage must be uniquely owned to flush");
                },
            };
        },
        None => {
            if !speculation_disabled() {
                // Alert only if speculation is not disabled.
                speculative_alert!(
                    "Clear all logs called on uninitialized speculative log storage"
                );
            }
        },
    }
}

/// Clear speculative logs recorded for a specific transaction, useful when transaction
/// execution fails validation and aborts - setting stage for the re-execution.
pub fn clear_speculative_txn_logs(txn_idx: usize) {
    if is_shadow_execution() {
        return;
    }
    if speculation_disabled() {
        return;
    }
    match &*BUFFERED_LOG_EVENTS.load() {
        Some(log_events) => {
            if let Err(e) = log_events.clear_txn_events(txn_idx) {
                speculative_alert!("{:?}", e);
            };
        },
        None => {
            speculative_alert!("Clear all logs called on uninitialized speculative log storage");
        },
    }
}

/// Alert for vm critical errors.
#[macro_export]
macro_rules! alert {
    ($($args:tt)+) => {
	error!($($args)+);
	CRITICAL_ERRORS.inc();
    };
}

#[macro_export]
macro_rules! speculative_alert {
    ($($args:tt)+) => {
	warn!($($args)+);
	SPECULATIVE_LOGGING_ERRORS.inc();
    };
}

#[macro_export]
macro_rules! speculative_error {
    ($($args:tt)+) => {
        if enabled!(Level::Error) {
            speculative_log(Level::Error, $($args)+);
        }
    };
}

#[macro_export]
macro_rules! speculative_warn {
    ($($args:tt)+) => {
        if enabled!(Level::Warn) {
            speculative_log(Level::Warn, $($args)+);
        }
    };
}

#[macro_export]
macro_rules! speculative_info {
    ($($args:tt)+) => {
        if enabled!(Level::Info) {
            speculative_log(Level::Info, $($args)+);
        }
    };
}

#[macro_export]
macro_rules! speculative_debug {
    ($($args:tt)+) => {
        if enabled!(Level::Debug) {
            speculative_log(Level::Debug, $($args)+);
        }
    };
}

#[macro_export]
macro_rules! speculative_trace {
    ($($args:tt)+) => {
        if enabled!(Level::Trace) {
            speculative_log(Level::Trace, $($args)+);
        }
    };
}

#[cfg(test)]
mod shadow_tests {
    use super::*;

    #[test]
    fn shadow_cannot_replace_or_clear_live_buffer() {
        init_speculative_logs(3);
        let original = BUFFERED_LOG_EVENTS.load_full().unwrap();
        let errors = SPECULATIVE_LOGGING_ERRORS.get();
        std::thread::spawn(|| {
            with_shadow_execution(|| {
                init_speculative_logs(1);
                speculative_log(
                    Level::Info,
                    &AdapterLogSchema::new(aptos_types::state_store::StateViewId::Replay, 100),
                    "ignored".into(),
                );
                clear_speculative_txn_logs(100);
                flush_speculative_logs(0);
            })
        })
        .join()
        .unwrap();
        assert!(Arc::ptr_eq(
            &original,
            &BUFFERED_LOG_EVENTS.load_full().unwrap()
        ));
        drop(original);
        flush_speculative_logs(3);
        assert_eq!(SPECULATIVE_LOGGING_ERRORS.get(), errors);
    }

    #[test]
    fn shadow_scope_restores_thread_on_unwind() {
        assert!(std::panic::catch_unwind(|| with_shadow_execution(|| {
            with_shadow_execution(|| assert!(is_shadow_execution()));
            assert!(is_shadow_execution());
            panic!("test unwind");
        }))
        .is_err());
        assert!(!is_shadow_execution());
    }
}
