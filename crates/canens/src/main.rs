// SPDX-License-Identifier: AGPL-3.0-or-later

mod cli;
mod probe;

use std::process::ExitCode;

use clap::Parser;

#[tokio::main]
async fn main() -> ExitCode {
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
