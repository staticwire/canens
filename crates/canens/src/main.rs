// SPDX-License-Identifier: AGPL-3.0-or-later

mod cli;
mod doctor;
mod probe;

use std::process::ExitCode;

use clap::Parser;

fn main() -> ExitCode {
    // The dependency graph holds two rustls providers (aws-lc-rs and ring), so
    // rustls cannot pick one on its own; choose before any TLS user starts.
    if rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .is_err()
    {
        eprintln!("error: a rustls crypto provider is already installed");
        return ExitCode::FAILURE;
    }
    run()
}

#[tokio::main]
async fn run() -> ExitCode {
    match cli::execute(cli::Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err:#}");
            if err.downcast_ref::<probe::BotCheck>().is_some() {
                ExitCode::from(probe::EXIT_BOT_CHECK)
            } else {
                ExitCode::FAILURE
            }
        }
    }
}
