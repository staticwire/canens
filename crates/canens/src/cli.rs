// SPDX-License-Identifier: AGPL-3.0-or-later

//! Command line interface.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use canens_api::{Health, Metrics, router};
use canens_store::Store;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use canens::config::{self, DEFAULT_CONFIG_PATH, LogFormat};

const DEFAULT_HEALTH_URL: &str = "http://127.0.0.1:8080/healthz";
const HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Parser)]
#[command(name = "canens", version, about = "Self-hosted Matrix music bot")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the bot.
    Run {
        /// Path to the configuration file (a missing file is fine).
        #[arg(long, default_value = DEFAULT_CONFIG_PATH)]
        config: PathBuf,
    },
    /// Probe the HTTP health endpoint; exit 0 on HTTP 200, otherwise 1.
    Healthcheck {
        #[arg(long, default_value = DEFAULT_HEALTH_URL)]
        url: String,
    },
}

/// Executes the parsed command.
pub async fn execute(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Run { config } => run(&config).await,
        Command::Healthcheck { url } => healthcheck(&url).await,
    }
}

async fn run(config_path: &std::path::Path) -> Result<()> {
    let cfg = config::load_from_process(Some(config_path)).context("loading configuration")?;
    init_tracing(cfg.log.format, &cfg.log.level)?;

    std::fs::create_dir_all(&cfg.paths.data).context("creating data directory")?;
    let store = Store::open(&cfg.paths.data.join("canens.sqlite"))
        .await
        .context("opening database")?;

    let health = Health::default();
    let metrics = Metrics::new(env!("CARGO_PKG_VERSION"));
    let listener = tokio::net::TcpListener::bind(cfg.http.bind)
        .await
        .with_context(|| format!("binding {}", cfg.http.bind))?;
    tracing::info!(
        bind = %cfg.http.bind,
        version = env!("CARGO_PKG_VERSION"),
        "canens starting"
    );
    health.set_ready(true);

    axum::serve(listener, router(health.clone(), metrics))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("serving HTTP")?;

    health.set_ready(false);
    drop(store);
    tracing::info!("canens stopped");
    Ok(())
}

fn init_tracing(format: LogFormat, level: &str) -> Result<()> {
    let filter = EnvFilter::try_new(level).map_err(|e| anyhow!("invalid log level: {e}"))?;
    let builder = tracing_subscriber::fmt().with_env_filter(filter);
    let result = match format {
        LogFormat::Json => builder.json().try_init(),
        LogFormat::Pretty => builder.try_init(),
    };
    result.map_err(|e| anyhow!("initializing logging: {e}"))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = term => {},
    }
}

async fn healthcheck(url: &str) -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(HEALTHCHECK_TIMEOUT)
        .build()
        .context("building HTTP client")?;
    let response = client
        .get(url)
        .send()
        .await
        .map_err(|e| anyhow!("request to {url} failed: {}", e.without_url()))?;
    if response.status() != reqwest::StatusCode::OK {
        bail!("{url} returned HTTP {}", response.status().as_u16());
    }
    Ok(())
}
