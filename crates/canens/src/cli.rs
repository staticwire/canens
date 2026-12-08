// SPDX-License-Identifier: AGPL-3.0-or-later

//! Command line interface.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use std::sync::Arc;

use canens_api::{Health, Metrics, router};
use canens_core::UserId;
use canens_matrix::{
    InboundFilter, InvitePolicy, MatrixSettings, Outbox, SyncLoop, ensure_recovery,
};
use canens_store::Store;
use canens_voice::{CallFormat, LiveKitTransport};
use clap::{Parser, Subcommand};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tracing_subscriber::EnvFilter;

use canens::config::{self, Config, DEFAULT_CONFIG_PATH, LogFormat, MembershipFormat};
use canens::room::{MatrixChat, PlaybackSettings, RoomDeps, RoomDepsFactory, RoomMetrics, Router};
use canens::secret::Secret;
use canens::sources::{self, RegistrySource};

use crate::{doctor, probe};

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
    /// Check the setup and print one line for each check; exit 1 if any failed.
    Doctor {
        /// Path to the configuration file (a missing file is fine).
        #[arg(long, default_value = DEFAULT_CONFIG_PATH)]
        config: PathBuf,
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
        Command::Doctor { config } => doctor::run(&config).await,
        Command::Probe {
            url,
            seconds,
            config,
        } => probe::run(&config, &url, seconds).await,
    }
}

/// Longest wait for the first sync after the bot logs in.
const FIRST_SYNC_TIMEOUT: Duration = Duration::from_secs(120);
/// Commands waiting between the Matrix handler and the router.
const INBOUND_CAPACITY: usize = 64;

async fn run(config_path: &Path) -> Result<()> {
    let cfg = config::load_from_process(Some(config_path)).context("loading configuration")?;
    init_tracing(cfg.log.format, &cfg.log.level)?;

    ensure_writable_dir(&cfg.paths.data)?;
    let store = Store::open(&cfg.paths.data.join("canens.sqlite"))
        .await
        .context("opening database")?;

    let health = Health::default();
    let metrics = Metrics::new(env!("CARGO_PKG_VERSION"));
    let room_metrics = RoomMetrics::new(&metrics);
    let listener = tokio::net::TcpListener::bind(cfg.http.bind)
        .await
        .with_context(|| format!("binding {}", cfg.http.bind))?;
    tracing::info!(
        bind = %cfg.http.bind,
        version = env!("CARGO_PKG_VERSION"),
        "canens starting"
    );
    let (stop_http, http_stopped) = oneshot::channel::<()>();
    let http_health = health.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, router(http_health, metrics))
            .with_graceful_shutdown(async {
                let _ = http_stopped.await;
            })
            .await
    });
    let result = run_bot(&cfg, store, &health, room_metrics).await;
    health.set_ready(false);
    let _ = stop_http.send(());
    match server.await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::warn!(error = %e, "the HTTP server failed"),
        Err(e) => tracing::warn!(error = %e, "the HTTP server task failed"),
    }
    tracing::info!("canens stopped");
    result
}

/// Connects to Matrix and serves commands until a stop signal arrives.
async fn run_bot(
    cfg: &Config,
    store: Store,
    health: &Health,
    room_metrics: RoomMetrics,
) -> Result<()> {
    let stop = shutdown_signal();
    tokio::pin!(stop);
    let started_at_ms = now_ms();

    let secret = |s: &Option<Secret>| s.as_ref().map(|s| s.expose().to_owned());
    let settings = MatrixSettings {
        homeserver: cfg.matrix.homeserver.clone(),
        user: cfg.matrix.user.clone(),
        password: secret(&cfg.matrix.password),
        access_token: secret(&cfg.matrix.access_token),
        recovery_key: secret(&cfg.matrix.recovery_key),
        store_passphrase: secret(&cfg.matrix.store_passphrase),
        data_dir: cfg.paths.data.join("matrix"),
    };
    let client = tokio::select! {
        client = canens_matrix::connect(&settings) => client.context("connecting to Matrix")?,
        () = &mut stop => return Ok(()),
    };
    let recovery = tokio::select! {
        outcome = ensure_recovery(&client, settings.recovery_key.as_deref(), &cfg.paths.data) => {
            outcome.context("setting up encryption recovery")?
        }
        () = &mut stop => return Ok(()),
    };
    tracing::info!(?recovery, "encryption recovery is ready");

    let deps = room_deps(cfg, &client, store, room_metrics);
    let mut router = Router::new(RoomDepsFactory::new(deps));
    router.preload_settings().await;

    // Handlers go in before the first sync, so no invite or message is missed.
    let bot = client
        .user_id()
        .and_then(|id| UserId::parse(id.as_str()).ok())
        .ok_or_else(|| anyhow!("the bot account has no valid user ID"))?;
    let (tx, mut inbound) = mpsc::channel(INBOUND_CAPACITY);
    canens_matrix::spawn_inbound(
        &client,
        InboundFilter {
            bot,
            started_at_ms,
            admins: cfg.admins.clone(),
        },
        router.prefix_for(),
        tx,
    );
    canens_matrix::spawn_invite_handler(
        &client,
        InvitePolicy {
            admins: cfg.admins.clone(),
            allow_users: cfg.invites.allow_users.clone(),
            allow_servers: cfg.invites.allow_servers.clone(),
        },
    );

    let sync = SyncLoop::start(&client)
        .await
        .context("starting the sync")?;
    let first_sync = tokio::select! {
        done = sync.wait_running(FIRST_SYNC_TIMEOUT) => done,
        () = &mut stop => {
            sync.stop().await;
            return Ok(());
        }
    };
    if let Err(e) = first_sync {
        sync.stop().await;
        return Err(anyhow!(e).context("waiting for the first sync"));
    }

    // Messages that arrive while the rooms resume wait in `inbound`.
    router.resume_all().await;
    health.set_ready(true);
    tracing::info!("canens is ready");

    loop {
        tokio::select! {
            Some(incoming) = inbound.recv() => router.dispatch(incoming).await,
            exit = router.next_exit() => router.handle_exit(exit).await,
            () = &mut stop => break,
        }
    }

    health.set_ready(false);
    tracing::info!("canens stopping");
    router.shutdown().await;
    sync.stop().await;
    Ok(())
}

/// The dependencies every room actor gets, wired from the configuration.
fn room_deps(
    cfg: &Config,
    client: &canens_matrix::Client,
    store: Store,
    metrics: RoomMetrics,
) -> RoomDeps {
    let sources_cfg = cfg.sources();
    let registry = Arc::new(sources::registry(&sources_cfg));
    let format = match cfg.matrix.membership_format {
        MembershipFormat::RoomState => CallFormat::RoomState,
        MembershipFormat::Msc => CallFormat::Msc,
    };
    RoomDeps {
        chat: Arc::new(MatrixChat(Outbox::new(client.clone()))),
        voice: Arc::new(LiveKitTransport::new(client.clone(), format)),
        registry: Arc::clone(&registry),
        source: Arc::new(RegistrySource(registry)),
        store,
        driver: sources::driver_config(&sources_cfg),
        limits: cfg.limits.clone(),
        resolve: sources::resolve_limits(&sources_cfg),
        playback: PlaybackSettings {
            prefix: cfg.playback.prefix.clone(),
            default_volume: cfg.playback.default_volume,
            alone_timeout: cfg.playback.alone_timeout,
            idle_timeout: cfg.playback.idle_timeout,
            max_active_calls: cfg.playback.max_active_calls,
        },
        calls: Arc::new(Semaphore::new(cfg.playback.max_active_calls)),
        metrics,
    }
}

/// Milliseconds since the Unix epoch.
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok())
        .unwrap_or(0)
}

/// Creates the data directory if needed and checks that this process can
/// write to it, so a wrongly owned volume fails with a clear message.
pub(crate) fn ensure_writable_dir(dir: &Path) -> Result<()> {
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
