// SPDX-License-Identifier: AGPL-3.0-or-later

//! Command line interface.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use std::sync::Arc;

use canens_api::{Health, Metrics, router};
use canens_core::{Reply, RoomKey, UserId};
use canens_matrix::{
    InboundFilter, InvitePolicy, MatrixSettings, Outbox, Supervisor, SyncEvent, SyncLoop,
    ensure_recovery, render,
};
use canens_store::Store;
use canens_voice::{CallFormat, LiveKitTransport};
use clap::{Parser, Subcommand};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing_subscriber::EnvFilter;

use canens::config::{self, Config, DEFAULT_CONFIG_PATH, LogFormat, MembershipFormat};
use canens::room::{MatrixChat, PlaybackSettings, RoomDeps, RoomDepsFactory, RoomMetrics, Router};
use canens::secret::Secret;
use canens::sources::{self, RegistrySource};
use canens::youtube::YoutubeSignIn;
use canens::youtube_session::{SessionSignal, SessionWatcher, SignInAlert};

use crate::{doctor, probe};

const DEFAULT_HEALTH_PORT: u16 = 23648;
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
        /// the port taken from `CANENS_HTTP__BIND` if set, else 23648.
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
/// Longest wait for a sign-in and for a message to an admin when the bot stops. Together with
/// the other waits it stays below `stop_grace_period` of `compose.example.yaml`.
const YOUTUBE_STOP_TIMEOUT: Duration = Duration::from_secs(10);
/// Longest wait for the HTTP server when the bot stops.
const HTTP_STOP_TIMEOUT: Duration = Duration::from_secs(1);
/// Commands waiting between the Matrix handler and the router.
const INBOUND_CAPACITY: usize = 256;

async fn run(config_path: &Path) -> Result<()> {
    let cfg = config::load_from_process(Some(config_path)).context("loading configuration")?;
    init_tracing(cfg.log.format, &cfg.log.level)?;

    ensure_writable_dir_async(&cfg.paths.data).await?;
    let store = Store::open(&cfg.paths.data.join("canens.sqlite"))
        .await
        .context("opening database")?;

    let health = Health::default();
    let metrics = Metrics::new(env!("CARGO_PKG_VERSION"));
    let bot_metrics = metrics.clone();
    let youtube = YoutubeSignIn::new(
        &cfg.youtube,
        sources::youtube_cookie_file(&cfg.sources()),
        cfg.http.bind.port(),
    );
    let youtube_routes = youtube.router();
    let listener = tokio::net::TcpListener::bind(cfg.http.bind)
        .await
        .with_context(|| format!("binding {}", cfg.http.bind))?;
    // After the bind: a second bot on the port must not remove the browser of the first.
    youtube.remove_leftovers().await;
    tracing::info!(
        bind = %cfg.http.bind,
        version = env!("CARGO_PKG_VERSION"),
        "canens starting"
    );
    let (stop_http, http_stopped) = oneshot::channel::<()>();
    let http_health = health.clone();
    let (server_done, mut server_ended) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let served = axum::serve(listener, router(http_health, metrics).merge(youtube_routes))
            .with_graceful_shutdown(async {
                let _ = http_stopped.await;
            })
            .await;
        let _ = server_done.send(());
        served
    });
    let result = run_bot(
        &cfg,
        store,
        &health,
        &bot_metrics,
        youtube,
        &mut server_ended,
    )
    .await;
    health.set_ready(false);
    end_server(stop_http, server).await;
    tracing::info!("canens stopped");
    result
}

/// Asks the HTTP server to stop and waits for its end. Clients that leave a request open cannot
/// hold it.
async fn end_server(stop: oneshot::Sender<()>, mut server: JoinHandle<std::io::Result<()>>) {
    let _ = stop.send(());
    match tokio::time::timeout(HTTP_STOP_TIMEOUT, &mut server).await {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(e))) => tracing::warn!(error = %e, "the HTTP server failed"),
        Ok(Err(e)) => tracing::warn!(error = %e, "the HTTP server task failed"),
        Err(_) => {
            tracing::warn!("the HTTP server did not stop in time");
            server.abort();
        }
    }
}

/// Stops the watcher of the `YouTube` session and the sign-in.
async fn end_youtube(watcher: SessionWatcher, sign_in: &YoutubeSignIn) {
    let ended = async { tokio::join!(watcher.stop(), sign_in.stop()) };
    if tokio::time::timeout(YOUTUBE_STOP_TIMEOUT, ended)
        .await
        .is_err()
    {
        tracing::warn!("the YouTube sign-in or a message to an admin did not end in time");
    }
}

/// Connects to Matrix and serves commands until a stop signal arrives.
async fn run_bot(
    cfg: &Config,
    store: Store,
    health: &Health,
    metrics: &Metrics,
    youtube: YoutubeSignIn,
    server_ended: &mut oneshot::Receiver<()>,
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

    let session = youtube.session_signal();
    let sign_in = youtube.clone();
    let deps = room_deps(cfg, &client, store, metrics, youtube);
    let mut router = Router::new(RoomDepsFactory::new(deps));
    tokio::select! {
        _ = router.preload_settings() => {}
        () = &mut stop => return Ok(()),
    }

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

    let mut sync = SyncLoop::start(&client)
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
    let resumed = tokio::select! {
        _ = router.resume_all() => true,
        () = &mut stop => false,
    };
    if !resumed {
        router.shutdown().await;
        sync.stop().await;
        return Ok(());
    }
    health.set_ready(true);
    tracing::info!("canens is ready");
    let watcher = watch_youtube(cfg, &client, metrics, session, router.prefix_for());

    let outcome = serve(
        &mut router,
        &mut inbound,
        &mut sync,
        health,
        &mut stop,
        server_ended,
    )
    .await;
    health.set_ready(false);
    tracing::info!("canens stopping");
    // Before the end of the sync, so that the last messages can leave.
    tokio::join!(end_youtube(watcher, &sign_in), router.shutdown());
    sync.stop().await;
    outcome
}

/// Starts the watcher of the `YouTube` session, which writes to the admins of `cfg`.
fn watch_youtube(
    cfg: &Config,
    client: &canens_matrix::Client,
    metrics: &Metrics,
    session: SessionSignal,
    prefix_for: Arc<dyn Fn(&RoomKey) -> String + Send + Sync>,
) -> SessionWatcher {
    let outbox = Outbox::new(client.clone());
    SessionWatcher::start(
        cfg.sources(),
        metrics.clone(),
        session,
        cfg.admins.clone(),
        move |admin, alert, transaction_id| {
            let (outbox, prefix_for) = (outbox.clone(), Arc::clone(&prefix_for));
            async move { tell_admin(&outbox, &*prefix_for, &admin, alert, &transaction_id).await }
        },
    )
}

/// Writes `alert` to `admin` in their direct chat with the bot.
async fn tell_admin(
    outbox: &Outbox,
    prefix_for: &(dyn Fn(&RoomKey) -> String + Send + Sync),
    admin: &UserId,
    alert: SignInAlert,
    transaction_id: &str,
) -> Result<()> {
    let room = outbox
        .direct_room(admin)
        .await
        .context("opening the direct chat")?;
    let notice = render(&Reply::Notice(alert.text(&prefix_for(&room))));
    outbox
        .notice_once(&room, &notice, transaction_id)
        .await
        .context("sending the message")
}

/// Dispatches commands and watches the sync until a stop signal, a sync
/// service that is gone, or an HTTP server that ended.
async fn serve(
    router: &mut Router,
    inbound: &mut mpsc::Receiver<canens_matrix::Incoming>,
    sync: &mut SyncLoop,
    health: &Health,
    stop: &mut (impl Future<Output = ()> + Unpin),
    server_ended: &mut oneshot::Receiver<()>,
) -> Result<()> {
    let mut supervisor = Supervisor::default();
    let mut restart_at: Option<tokio::time::Instant> = None;
    let mut outcome = Ok(());
    loop {
        tokio::select! {
            Some(incoming) = inbound.recv() => router.dispatch(incoming).await,
            exit = router.next_exit() => router.handle_exit(exit).await,
            event = sync.next_event() => {
                let Some(event) = event else {
                    outcome = Err(anyhow!("the sync service ended"));
                    break;
                };
                let verdict = supervisor.on_event(&event);
                health.set_ready(verdict.ready);
                restart_at = verdict.restart_in.map(|wait| tokio::time::Instant::now() + wait);
                match &event {
                    SyncEvent::Running => tracing::info!("the sync is running"),
                    SyncEvent::Offline => tracing::warn!("the sync is offline"),
                    SyncEvent::Failed(why) => tracing::error!(
                        error = %why,
                        wait = ?verdict.restart_in,
                        "the sync stopped; it will restart"
                    ),
                }
            }
            () = async {
                match restart_at {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            } => {
                restart_at = None;
                sync.restart().await;
            }
            _ = &mut *server_ended => {
                tracing::error!("the HTTP server stopped; shutting down");
                outcome = Err(anyhow!("the HTTP server stopped"));
                break;
            }
            () = &mut *stop => break,
        }
    }
    outcome
}

/// The dependencies every room actor gets, wired from the configuration.
fn room_deps(
    cfg: &Config,
    client: &canens_matrix::Client,
    store: Store,
    metrics: &Metrics,
    youtube: YoutubeSignIn,
) -> RoomDeps {
    let sources_cfg = cfg.sources();
    let registry = Arc::new(sources::counted_registry(
        &sources_cfg,
        metrics,
        youtube.session_signal(),
    ));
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
        metrics: RoomMetrics::new(metrics),
        youtube: cfg.youtube.enabled.then_some(youtube),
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

/// [`ensure_writable_dir`] on the blocking thread pool.
pub(crate) async fn ensure_writable_dir_async(dir: &Path) -> Result<()> {
    let dir = dir.to_path_buf();
    tokio::task::spawn_blocking(move || ensure_writable_dir(&dir))
        .await
        .context("checking the data directory")?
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
/// if it parses, else 23648.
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
        assert_eq!(default_health_url(None), "http://127.0.0.1:23648/healthz");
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
            "http://127.0.0.1:23648/healthz"
        );
    }

    #[tokio::test]
    async fn unfinished_request_does_not_hold_the_stop() {
        use tokio::io::AsyncWriteExt as _;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let app = router(Health::default(), Metrics::new("1.2.3"));
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async { stopped.await.unwrap() })
                .await
        });
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\n")
            .await
            .unwrap();
        // The server takes connections in turn, so the answer shows that it has the first one.
        healthcheck(&format!("http://{addr}/healthz"))
            .await
            .unwrap();

        let ended = tokio::time::timeout(Duration::from_secs(5), end_server(stop, server)).await;

        ended.expect("the stop waits for the request");
    }

    #[tokio::test(start_paused = true)]
    async fn hanging_message_ends_the_stop_at_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let env = [
            ("CANENS_PATHS__DATA", dir.path().to_str().unwrap()),
            ("CANENS_YOUTUBE__COOKIES", COOKIES),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .into();
        let cfg = config::load_sources(Some(Path::new("/nonexistent/canens.toml")), &env).unwrap();
        let (told, mut tells) = mpsc::unbounded_channel();
        let watcher = SessionWatcher::start_with(
            cfg,
            Metrics::new("1.2.3"),
            SessionSignal::default(),
            |_, _| async { anyhow::Ok(tesserula::SessionState::SignedOut) },
            ["@alice:example.org", "@bob:example.org"]
                .map(|id| UserId::parse(id).unwrap())
                .into(),
            move |admin, _, _| {
                told.send(admin).unwrap();
                std::future::pending()
            },
        );
        let youtube = YoutubeSignIn::new(
            &config::YoutubeConfig::default(),
            dir.path().join("cookies.txt"),
            DEFAULT_HEALTH_PORT,
        );
        assert_eq!(tells.recv().await.unwrap().as_str(), "@alice:example.org");

        let started = tokio::time::Instant::now();
        end_youtube(watcher, &youtube).await;

        assert_eq!(started.elapsed().as_secs(), 10);
        assert!(
            tells.recv().await.is_none(),
            "the watcher tells the next admin"
        );
    }

    #[tokio::test]
    async fn sign_in_is_off_with_the_source() {
        let (mut cfg, youtube, deps) =
            deps_with(Path::new("/nonexistent/yt-dlp"), &Metrics::new("1.2.3")).await;
        assert!(deps.youtube.is_some());
        cfg.youtube.enabled = false;
        let client = canens_matrix::Client::builder()
            .homeserver_url(cfg.matrix.homeserver.as_str())
            .build()
            .await
            .unwrap();
        let metrics = Metrics::new("1.2.3");
        let deps = room_deps(&cfg, &client, deps.store, &metrics, youtube);
        assert!(deps.youtube.is_none());
    }

    /// Dependencies of the rooms, as `run_bot` wires them, with `program` in place of yt-dlp.
    async fn deps_with(program: &Path, metrics: &Metrics) -> (Config, YoutubeSignIn, RoomDeps) {
        let program = program.to_str().unwrap();
        let env = [
            ("CANENS_MATRIX__HOMESERVER", "https://matrix.example.org"),
            ("CANENS_MATRIX__USER", "@canens:example.org"),
            ("CANENS_MATRIX__PASSWORD", "s3cret"),
            ("CANENS_YOUTUBE__PROGRAM", program),
            ("CANENS_YOUTUBE__COOKIES", COOKIES),
            ("CANENS_PATHS__DATA", "/nonexistent"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .into();
        let cfg = config::load(Some(Path::new("/nonexistent/canens.toml")), &env).unwrap();
        let client = canens_matrix::Client::builder()
            .homeserver_url(cfg.matrix.homeserver.as_str())
            .build()
            .await
            .unwrap();
        let store = Store::open_in_memory().await.unwrap();
        let youtube = YoutubeSignIn::new(
            &cfg.youtube,
            PathBuf::from("/nonexistent/cookies.txt"),
            DEFAULT_HEALTH_PORT,
        );
        let deps = room_deps(&cfg, &client, store, metrics, youtube.clone());
        (cfg, youtube, deps)
    }

    const COOKIES: &str = ".youtube.com\tTRUE\t/\tTRUE\t0\t__Secure-3PSID\tcookie-value\n";

    #[tokio::test]
    async fn room_deps_report_to_the_given_metrics() {
        let metrics = Metrics::new("1.2.3");
        let (_, _, deps) = deps_with(Path::new("/nonexistent/yt-dlp"), &metrics).await;
        let yt = url::Url::parse("https://www.youtube.com/watch?v=jNQXAC9IVRw").unwrap();
        deps.registry.resolve(&yt, &deps.resolve).await.unwrap_err();

        assert_eq!(metrics.provider_errors("youtube", "unavailable").get(), 1);

        deps.metrics.active_calls.inc();
        assert_eq!(metrics.active_calls().get(), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn sign_in_error_of_a_room_reaches_the_session_watcher() {
        let dir = tempfile::tempdir().unwrap();
        let script =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../canens-providers/tests/fake-yt-dlp.sh");
        let program = dir.path().join("yt-dlp");
        std::os::unix::fs::symlink(script, &program).unwrap();
        let env = dir.path().join("env");
        std::fs::write(&env, "FAKE_YTDLP_MODE=unavailable\n").unwrap();
        let metrics = Metrics::new("1.2.3");
        let (cfg, youtube, deps) = deps_with(&program, &metrics).await;
        let _watcher = SessionWatcher::start_with(
            cfg.sources(),
            metrics.clone(),
            youtube.session_signal(),
            |_, _| async { anyhow::Ok(tesserula::SessionState::Alive) },
            Vec::new(),
            |_, _, _| async { Ok(()) },
        );
        let checks = metrics.youtube_session_checks("alive");
        let reached = async |count| {
            let wait = async {
                while checks.get() < count {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(10), wait).await
        };
        reached(1).await.expect("no check at the start");

        // The watcher drops sign-in errors for a minute after a check.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::time::resume();
        let yt = url::Url::parse("https://www.youtube.com/watch?v=jNQXAC9IVRw").unwrap();
        deps.registry.resolve(&yt, &deps.resolve).await.unwrap_err();
        assert_eq!(metrics.provider_errors("youtube", "not_found").get(), 1);
        tokio::time::pause();
        tokio::time::sleep(Duration::from_secs(1)).await;
        tokio::time::resume();
        assert_eq!(checks.get(), 1, "check after an unavailable video");

        std::fs::write(&env, "FAKE_YTDLP_MODE=signin\n").unwrap();
        deps.registry.resolve(&yt, &deps.resolve).await.unwrap_err();
        assert_eq!(metrics.provider_errors("youtube", "sign_in").get(), 1);
        reached(2).await.expect("no check after the sign-in error");
    }
}
