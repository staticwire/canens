// SPDX-License-Identifier: AGPL-3.0-or-later

//! Command line interface.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use canens_api::{Health, Metrics, router};
use canens_store::Store;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use canens::config::{self, DEFAULT_CONFIG_PATH, LogFormat};

use crate::probe;

const DEFAULT_HEALTH_PORT: u16 = 8080;
const BIND_ENV: &str = "CANENS_HTTP__BIND";
const DATA_PROBE_FILE: &str = ".canens-write-probe";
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
        /// URL to probe. Defaults to `http://127.0.0.1:<port>/healthz`, with
        /// the port taken from `CANENS_HTTP__BIND` if set, else 8080.
        #[arg(long)]
        url: Option<String>,
    },
    /// Resolve a link and decode its first track for a few seconds without
    /// playing it anywhere; exit 0 if enough audible audio arrived, 3 if the
    /// source refused with a bot check.
    Probe {
        /// Link to check.
        url: String,
        /// Seconds of audio to decode.
        #[arg(
            long,
            default_value_t = probe::DEFAULT_SECONDS,
            value_parser = clap::value_parser!(u32).range(1..=i64::from(probe::MAX_SECONDS)),
        )]
        seconds: u32,
        /// Path to the configuration file (a missing file is fine). Only the
        /// source settings are read; no Matrix account is needed.
        #[arg(long, default_value = DEFAULT_CONFIG_PATH)]
        config: PathBuf,
    },
}

/// Executes the parsed command.
pub async fn execute(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Run { config } => run(&config).await,
        Command::Healthcheck { url } => {
            let url =
                url.unwrap_or_else(|| default_health_url(std::env::var(BIND_ENV).ok().as_deref()));
            healthcheck(&url).await
        }
        Command::Probe {
            url,
            seconds,
            config,
        } => probe::run(&config, &url, seconds).await,
    }
}

async fn run(config_path: &Path) -> Result<()> {
    let cfg = config::load_from_process(Some(config_path)).context("loading configuration")?;
    init_tracing(cfg.log.format, &cfg.log.level)?;

    ensure_writable_dir(&cfg.paths.data)?;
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

/// Creates the data directory if needed and checks that this process can
/// write to it, so a wrongly owned volume fails with a clear message.
fn ensure_writable_dir(dir: &Path) -> Result<()> {
    let probe = dir.join(DATA_PROBE_FILE);
    let result = std::fs::create_dir_all(dir).and_then(|()| std::fs::write(&probe, b""));
    if let Err(e) = result {
        bail!(
            "data directory {} is not writable by uid {}: {}",
            dir.display(),
            current_uid(),
            e.kind()
        );
    }
    std::fs::remove_file(&probe)
        .with_context(|| format!("removing {} after a write check", probe.display()))?;
    Ok(())
}

#[cfg(unix)]
fn current_uid() -> String {
    rustix::process::getuid().as_raw().to_string()
}

#[cfg(not(unix))]
fn current_uid() -> String {
    "unknown".to_owned()
}

/// Builds the default probe URL: always loopback, port from the bind address
/// if it parses, else 8080.
fn default_health_url(bind: Option<&str>) -> String {
    let port = bind
        .and_then(|b| b.trim().parse::<SocketAddr>().ok())
        .map_or(DEFAULT_HEALTH_PORT, |addr| addr.port());
    format!("http://127.0.0.1:{port}/healthz")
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
    // The probe targets this container: never use a proxy from the
    // environment and never follow a redirect elsewhere.
    let client = reqwest::Client::builder()
        .timeout(HEALTHCHECK_TIMEOUT)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_health_url_follows_bind_port() {
        assert_eq!(default_health_url(None), "http://127.0.0.1:8080/healthz");
        assert_eq!(
            default_health_url(Some("0.0.0.0:9000")),
            "http://127.0.0.1:9000/healthz"
        );
        assert_eq!(
            default_health_url(Some("[::]:9001")),
            "http://127.0.0.1:9001/healthz"
        );
        assert_eq!(
            default_health_url(Some("garbage")),
            "http://127.0.0.1:8080/healthz"
        );
    }
}
