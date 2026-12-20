// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

#![deny(unsafe_code)]

use aptos_node::{utils::ERROR_MSG_BAD_FEATURE_FLAGS, AptosNodeArgs};
use clap::Parser;

#[cfg(unix)]
aptos_jemalloc::setup_jemalloc!();

fn main() {
    // Check that we are not including any Move test natives
    aptos_vm::natives::assert_no_test_natives(ERROR_MSG_BAD_FEATURE_FLAGS);

    #[cfg(unix)]
    if std::env::args_os().nth(1).as_deref()
        == Some(std::ffi::OsStr::new(
            aptos_executor::block_executor::shadow::WORKER_ARG,
        ))
    {
        if let Err(error) = aptos_executor::block_executor::shadow::worker(|execution| {
            let config = aptos_config::config::NodeConfig {
                execution,
                ..Default::default()
            };
            aptos_node::utils::set_aptos_vm_configurations(&config);
        }) {
            eprintln!("Shadow VM failed: {error}");
            std::process::exit(1);
        }
        return;
    }

    // Start the node
    AptosNodeArgs::parse().run()
}
