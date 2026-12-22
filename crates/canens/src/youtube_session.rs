// SPDX-License-Identifier: AGPL-3.0-or-later

//! Watches the saved `YouTube` session: checks it on a timer and on signals, and shows the state
//! in the log and the metrics.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use canens_api::Metrics;
use tesserula::{Jar, SessionState};
use tokio::sync::Notify;
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep, timeout};

use crate::config::SourcesConfig;
use crate::secret::Secret;
use crate::sources::youtube_cookie_file;
use crate::youtube::user_agent_file;

/// Time limit for one check.
const CHECK_TIMEOUT: Duration = Duration::from_secs(30);
/// Sign-in errors of the provider start no check this soon after the last one.
const SIGN_IN_ERROR_GAP: Duration = Duration::from_mins(1);
/// User agent for cookies that did not come from `!login youtube`.
const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36";

/// Asks the watcher for a check before the interval ends. Clones reach the same watcher, and
/// no call blocks.
#[derive(Debug, Clone, Default)]
pub struct SessionSignal(Arc<Signals>);

#[derive(Debug, Default)]
struct Signals {
    wake: Notify,
    saved: AtomicBool,
}

impl SessionSignal {
    /// Reports a new session in the cookie file; it is always checked.
    pub fn saved(&self) {
        self.0.saved.store(true, Ordering::Release);
        self.0.wake.notify_one();
    }

    /// Reports that the provider was asked to sign in. The watcher drops it during a check and
    /// for one minute after it.
    pub fn sign_in_error(&self) {
        self.0.wake.notify_one();
    }

    /// Waits after a check until the next one is due.
    async fn wait(&self, interval: Duration) {
        let ended = Instant::now();
        let next = sleep(interval);
        tokio::pin!(next);
        loop {
            tokio::select! {
                () = &mut next => return,
                () = self.0.wake.notified() => {
                    if self.0.saved.load(Ordering::Acquire) || ended.elapsed() >= SIGN_IN_ERROR_GAP {
                        return;
                    }
                }
            }
        }
    }
}

/// Running watcher; dropping it stops the task and the request it waits for.
#[derive(Debug)]
#[must_use]
pub struct SessionWatcher(AbortHandle);

impl SessionWatcher {
    /// Starts the watcher with requests to `YouTube`.
    pub fn start(cfg: SourcesConfig, metrics: Metrics, signal: SessionSignal) -> Self {
        Self::spawn(async move {
            match tesserula::check::client() {
                Ok(client) => {
                    let check = move |jar, user_agent: String| {
                        let client = client.clone();
                        async move { tesserula::check(&client, &jar, &user_agent).await }
                    };
                    watch(cfg, metrics, signal, check).await;
                }
                Err(e) => tracing::error!(error = %e, "cannot check the YouTube session"),
            }
        })
    }

    /// Starts the watcher with `check`, which gets the cookies and the user agent.
    pub fn start_with<F, Fut, E>(
        cfg: SourcesConfig,
        metrics: Metrics,
        signal: SessionSignal,
        check: F,
    ) -> Self
    where
        F: Fn(Jar, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<SessionState, E>> + Send + 'static,
        E: Into<anyhow::Error> + Send + 'static,
    {
        Self::spawn(watch(cfg, metrics, signal, check))
    }

    fn spawn(watch: impl Future<Output = ()> + Send + 'static) -> Self {
        let task = tokio::spawn(watch);
        let abort = task.abort_handle();
        tokio::spawn(async move {
            if let Err(e) = task.await
                && e.is_panic()
            {
                tracing::error!(error = %e, "the watcher of the YouTube session crashed");
            }
        });
        Self(abort)
    }
}

impl Drop for SessionWatcher {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn watch<F, Fut, E>(cfg: SourcesConfig, metrics: Metrics, signal: SessionSignal, check: F)
where
    F: Fn(Jar, String) -> Fut,
    Fut: Future<Output = Result<SessionState, E>>,
    E: Into<anyhow::Error>,
{
    if !cfg.youtube.enabled {
        return;
    }
    let mut signed_in = None;
    loop {
        // Cleared before the cookies are read, so a session saved after that is checked again.
        signal.0.saved.store(false, Ordering::Release);
        let result = match timeout(CHECK_TIMEOUT, look(&cfg, &check)).await {
            Ok(result) => result,
            Err(elapsed) => Err(elapsed.into()),
        };
        let (label, state) = match result {
            Ok(None) => (None, Some(false)),
            Ok(Some(SessionState::Alive)) => (Some("alive"), Some(true)),
            Ok(Some(SessionState::SignedOut)) => (Some("signed_out"), Some(false)),
            Ok(Some(SessionState::Unknown { status })) => {
                tracing::debug!(status, "unclear answer to a check of the YouTube session");
                (Some("unknown"), None)
            }
            Err(e) => {
                tracing::debug!(error = %format!("{e:#}"), "cannot check the YouTube session");
                (Some("failed"), None)
            }
        };
        if let Some(label) = label {
            metrics.youtube_session_checks(label).inc();
        }
        if let Some(state) = state {
            metrics.youtube_signed_in().set(state.into());
            if signed_in.replace(state) != Some(state) {
                if state {
                    tracing::info!("the bot is signed in to YouTube");
                } else {
                    tracing::warn!("the bot is not signed in to YouTube");
                }
            }
        }
        signal.wait(cfg.youtube.session_check_interval).await;
    }
}

/// Checks the session once; `None` means that the cookies hold no session.
async fn look<F, Fut, E>(cfg: &SourcesConfig, check: &F) -> Result<Option<SessionState>>
where
    F: Fn(Jar, String) -> Fut,
    Fut: Future<Output = Result<SessionState, E>>,
    E: Into<anyhow::Error>,
{
    let cookie_file = youtube_cookie_file(cfg);
    let configured = cfg.youtube.cookies.clone();
    let read = tokio::task::spawn_blocking(move || {
        let jar = read_cookies(&cookie_file, configured.as_ref())?;
        Ok::<_, io::Error>((jar, read_user_agent(&cookie_file)))
    });
    let (jar, user_agent) = read.await?.context("reading the cookies")?;
    if !jar.has_session() {
        return Ok(None);
    }
    check(jar, user_agent).await.map(Some).map_err(Into::into)
}

/// Reads the cookies that the provider uses.
fn read_cookies(cookie_file: &Path, configured: Option<&Secret>) -> io::Result<Jar> {
    match Jar::load(cookie_file) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            Ok(configured.map_or_else(Jar::new, |s| Jar::parse(s.expose())))
        }
        result => result,
    }
}

fn read_user_agent(cookie_file: &Path) -> String {
    match std::fs::read_to_string(user_agent_file(cookie_file)) {
        Ok(text) => text.trim().to_owned(),
        Err(e) => {
            if e.kind() != io::ErrorKind::NotFound {
                tracing::debug!(error = %e, "cannot read the user agent of the YouTube session");
            }
            DEFAULT_USER_AGENT.to_owned()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::path::PathBuf;
    use std::sync::Mutex;

    use anyhow::anyhow;
    use axum::body::Body;
    use axum::http::Request;
    use canens_api::{Health, router};
    use tempfile::TempDir;
    use tower::ServiceExt;
    use tracing_subscriber::fmt::MakeWriter;

    use super::*;
    use crate::config::load_sources;

    const START: Duration = Duration::ZERO;
    const INTERVAL: Duration = Duration::from_mins(10);
    const NO_SESSION: &str = ".youtube.com\tTRUE\t/\tTRUE\t0\tPREF\thl=en\n";

    fn cookies(value: &str) -> String {
        format!(".youtube.com\tTRUE\t/\tTRUE\t0\t__Secure-3PSID\t{value}\n")
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    /// How a check ends; checks past the end of the list find the session alive.
    enum Answer {
        State(SessionState),
        Slow(Duration),
        Error,
        Hang,
        Panic,
    }

    #[derive(Debug, Clone, PartialEq)]
    struct Call {
        at: Duration,
        cookie: String,
        user_agent: String,
    }

    /// Data directory, metrics and recorded checks of a watcher.
    struct Bench {
        dir: TempDir,
        env: Vec<(&'static str, String)>,
        metrics: Metrics,
        signal: SessionSignal,
        calls: Arc<Mutex<Vec<Call>>>,
    }

    impl Bench {
        /// Bench with `cookies.txt` in place.
        fn new() -> Self {
            let bench = Self::empty();
            std::fs::write(bench.file("cookies.txt"), cookies("file")).unwrap();
            bench
        }

        fn empty() -> Self {
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir(dir.path().join("youtube")).unwrap();
            let data = dir.path().to_str().unwrap().to_owned();
            Self {
                dir,
                env: vec![("CANENS_PATHS__DATA", data)],
                metrics: Metrics::new("1.2.3"),
                signal: SessionSignal::default(),
                calls: Arc::default(),
            }
        }

        fn file(&self, name: &str) -> PathBuf {
            self.dir.path().join("youtube").join(name)
        }

        fn start(&self, answers: impl IntoIterator<Item = Answer>) -> SessionWatcher {
            let env = self
                .env
                .iter()
                .map(|(k, v)| ((*k).to_owned(), v.clone()))
                .collect();
            let cfg = load_sources(Some(Path::new("/nonexistent/canens.toml")), &env).unwrap();
            let answers = Mutex::new(answers.into_iter().collect::<VecDeque<_>>());
            let calls = Arc::clone(&self.calls);
            let started = Instant::now();
            let check = move |jar: Jar, user_agent| {
                calls.lock().unwrap().push(Call {
                    at: started.elapsed(),
                    cookie: jar.iter().next().unwrap().value.clone(),
                    user_agent,
                });
                let answer = answers.lock().unwrap().pop_front();
                async move {
                    match answer {
                        None => Ok(SessionState::Alive),
                        Some(Answer::State(state)) => Ok(state),
                        Some(Answer::Slow(time)) => {
                            sleep(time).await;
                            Ok(SessionState::Alive)
                        }
                        Some(Answer::Error) => Err(anyhow!("connection refused")),
                        Some(Answer::Hang) => std::future::pending().await,
                        Some(Answer::Panic) => panic!("boom"),
                    }
                }
            };
            SessionWatcher::start_with(cfg, self.metrics.clone(), self.signal.clone(), check)
        }

        /// Start times of the checks, in whole seconds.
        fn times(&self) -> Vec<u64> {
            let calls = self.calls.lock().unwrap();
            calls.iter().map(|c| c.at.as_secs()).collect()
        }

        /// Lines of the `/metrics` page about the session.
        async fn series(&self) -> Vec<String> {
            let request = Request::get("/metrics").body(Body::empty()).unwrap();
            let response = router(Health::default(), self.metrics.clone())
                .oneshot(request)
                .await
                .unwrap();
            let body = axum::body::to_bytes(response.into_body(), 65536)
                .await
                .unwrap();
            let mut lines: Vec<String> = std::str::from_utf8(&body)
                .unwrap()
                .lines()
                .filter_map(|l| l.strip_prefix("canens_youtube_"))
                .map(str::to_owned)
                .collect();
            lines.sort();
            lines
        }
    }

    #[tokio::test(start_paused = true)]
    async fn interval_counts_from_the_end_of_a_check() {
        let bench = Bench::new();
        let _watcher = bench.start([Answer::Slow(secs(5))]);
        sleep(INTERVAL + secs(4)).await;
        assert_eq!(bench.times(), [0]);
        sleep(secs(2)).await;
        assert_eq!(bench.times(), [0, 605]);
        sleep(INTERVAL).await;
        assert_eq!(bench.times(), [0, 605, 1205]);
    }

    #[tokio::test(start_paused = true)]
    async fn sign_in_errors_bring_one_check_forward() {
        let bench = Bench::new();
        let _watcher = bench.start([]);
        sleep(secs(61)).await;
        for _ in 0..5 {
            bench.signal.sign_in_error();
        }
        sleep(secs(599)).await;
        assert_eq!(bench.times(), [0, 61]);
        sleep(secs(2)).await;
        assert_eq!(bench.times(), [0, 61, 661]);
    }

    #[tokio::test(start_paused = true)]
    async fn sign_in_errors_within_a_minute_are_dropped() {
        let bench = Bench::new();
        let _watcher = bench.start([Answer::Slow(secs(20))]);
        sleep(secs(10)).await;
        bench.signal.sign_in_error();
        sleep(secs(69)).await;
        bench.signal.sign_in_error();
        sleep(secs(540)).await;
        assert_eq!(bench.times(), [0]);
        sleep(secs(2)).await;
        assert_eq!(bench.times(), [0, 620]);
    }

    #[tokio::test(start_paused = true)]
    async fn saved_session_is_checked_within_a_minute() {
        let bench = Bench::new();
        let _watcher = bench.start([]);
        sleep(secs(10)).await;
        std::fs::write(bench.file("cookies.txt"), cookies("new")).unwrap();
        for _ in 0..5 {
            bench.signal.sign_in_error();
            bench.signal.saved();
        }
        sleep(secs(300)).await;
        assert_eq!(bench.times(), [0, 10]);
        assert_eq!(bench.calls.lock().unwrap()[1].cookie, "new");
    }

    #[tokio::test(start_paused = true)]
    async fn sessions_saved_during_a_check_bring_one_more() {
        let bench = Bench::new();
        let _watcher = bench.start([Answer::Slow(secs(20))]);
        sleep(secs(10)).await;
        for _ in 0..5 {
            bench.signal.saved();
        }
        sleep(secs(300)).await;
        assert_eq!(bench.times(), [0, 20]);
    }

    #[tokio::test(start_paused = true)]
    async fn cookie_file_wins_over_the_configured_cookies() {
        let mut bench = Bench::new();
        bench
            .env
            .push(("CANENS_YOUTUBE__COOKIES", cookies("configured")));
        std::fs::write(bench.file("user-agent.txt"), "agent of the login\n").unwrap();
        let _watcher = bench.start([]);
        sleep(secs(1)).await;
        std::fs::remove_file(bench.file("cookies.txt")).unwrap();
        std::fs::remove_file(bench.file("user-agent.txt")).unwrap();
        sleep(INTERVAL).await;
        let call = |at, cookie: &str, user_agent: &str| Call {
            at,
            cookie: cookie.to_owned(),
            user_agent: user_agent.to_owned(),
        };
        assert_eq!(
            *bench.calls.lock().unwrap(),
            [
                call(START, "file", "agent of the login"),
                call(INTERVAL, "configured", DEFAULT_USER_AGENT),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn unreadable_user_agent_file_gives_the_default() {
        let bench = Bench::new();
        std::fs::create_dir(bench.file("user-agent.txt")).unwrap();
        let _watcher = bench.start([]);
        sleep(secs(1)).await;
        assert_eq!(bench.times(), [0]);
        assert_eq!(
            bench.calls.lock().unwrap()[0].user_agent,
            DEFAULT_USER_AGENT
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cookies_without_a_session_make_no_request() {
        let bench = Bench::empty();
        bench.metrics.youtube_signed_in().set(1);
        let _watcher = bench.start([]);
        sleep(secs(1)).await;
        assert_eq!(bench.series().await, ["signed_in 0"]);

        // Files without a session hide the configured cookies as they do for the provider.
        let mut bench = Bench::empty();
        bench
            .env
            .push(("CANENS_YOUTUBE__COOKIES", cookies("configured")));
        std::fs::write(bench.file("cookies.txt"), NO_SESSION).unwrap();
        bench.metrics.youtube_signed_in().set(1);
        let _watcher = bench.start([]);
        sleep(secs(1)).await;
        assert_eq!(bench.series().await, ["signed_in 0"]);
        assert_eq!(bench.times(), [0; 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn results_move_the_gauge_and_the_counter() {
        let bench = Bench::new();
        let unknown = SessionState::Unknown { status: 503 };
        let _watcher = bench.start([
            Answer::State(SessionState::Alive),
            Answer::State(unknown.clone()),
            Answer::Error,
            Answer::State(SessionState::SignedOut),
            Answer::State(unknown),
        ]);
        let alive = "session_checks_total{result=\"alive\"} 1";
        let failed = "session_checks_total{result=\"failed\"} 1";
        let signed_out = "session_checks_total{result=\"signed_out\"} 1";
        let unknown = "session_checks_total{result=\"unknown\"} 1";
        let unknown_twice = "session_checks_total{result=\"unknown\"} 2";
        sleep(secs(1)).await;
        for expected in [
            &[alive, "signed_in 1"][..],
            &[alive, unknown, "signed_in 1"],
            &[alive, failed, unknown, "signed_in 1"],
            &[alive, failed, signed_out, unknown, "signed_in 0"],
            &[alive, failed, signed_out, unknown_twice, "signed_in 0"],
        ] {
            assert_eq!(bench.series().await, expected);
            sleep(INTERVAL).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unreadable_cookies_count_as_failed() {
        let bench = Bench::empty();
        std::fs::create_dir(bench.file("cookies.txt")).unwrap();
        let _watcher = bench.start([]);
        sleep(secs(1)).await;
        assert_eq!(
            bench.series().await,
            ["session_checks_total{result=\"failed\"} 1", "signed_in 0"]
        );
        assert_eq!(bench.times(), [0; 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn hanging_check_fails_after_30_seconds() {
        let bench = Bench::new();
        let _watcher = bench.start([Answer::Hang]);
        sleep(secs(29)).await;
        assert_eq!(bench.series().await, ["signed_in 0"]);
        sleep(secs(2)).await;
        assert_eq!(
            bench.series().await,
            ["session_checks_total{result=\"failed\"} 1", "signed_in 0"]
        );
        sleep(INTERVAL).await;
        assert_eq!(bench.times(), [0, 630]);
        assert_eq!(bench.metrics.youtube_signed_in().get(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn disabled_source_is_not_checked() {
        let mut bench = Bench::new();
        bench
            .env
            .push(("CANENS_YOUTUBE__ENABLED", "false".to_owned()));
        let _watcher = bench.start([]);
        sleep(secs(1)).await;
        bench.signal.saved();
        sleep(INTERVAL * 2).await;
        assert_eq!(bench.times(), [0; 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_watcher_stops_a_running_check() {
        let (log, _guard) = Log::capture();
        let bench = Bench::new();
        let watcher = bench.start([Answer::Slow(secs(20))]);
        sleep(secs(10)).await;
        assert_eq!(bench.times(), [0]);
        drop(watcher);
        sleep(INTERVAL * 2).await;
        assert_eq!(bench.series().await, ["signed_in 0"]);
        assert_eq!(bench.times(), [0]);
        assert_eq!(log.take(), [""; 0]);
    }

    /// Log lines of the current thread, without the time.
    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Log {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl MakeWriter<'_> for Log {
        type Writer = Self;
        fn make_writer(&self) -> Self {
            self.clone()
        }
    }

    impl Log {
        fn capture() -> (Self, impl Sized) {
            // With a single dispatcher, tracing turns off every log line that another test
            // reaches first.
            let second = tracing::Dispatch::new(tracing_subscriber::registry());
            let log = Self::default();
            let subscriber = tracing_subscriber::fmt()
                .with_env_filter("canens=debug")
                .with_target(false)
                .with_ansi(false)
                .without_time()
                .with_writer(log.clone())
                .finish();
            (log, (tracing::subscriber::set_default(subscriber), second))
        }

        /// The lines since the last call.
        fn take(&self) -> Vec<String> {
            let bytes = std::mem::take(&mut *self.0.lock().unwrap());
            let text = String::from_utf8(bytes).unwrap();
            text.lines().map(|l| l.trim().to_owned()).collect()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn changes_are_logged_once() {
        const ALIVE: &str = "INFO the bot is signed in to YouTube";
        const SIGNED_OUT: &str = "WARN the bot is not signed in to YouTube";
        const UNKNOWN: &str = "DEBUG unclear answer to a check of the YouTube session status=503";
        const FAILED: &str = "DEBUG cannot check the YouTube session error=connection refused";
        let (log, _guard) = Log::capture();
        let bench = Bench::new();
        let alive = || Answer::State(SessionState::Alive);
        let signed_out = || Answer::State(SessionState::SignedOut);
        let unknown = || Answer::State(SessionState::Unknown { status: 503 });
        let _watcher = bench.start([
            unknown(),
            alive(),
            alive(),
            unknown(),
            Answer::Error,
            alive(),
            signed_out(),
            Answer::Error,
            unknown(),
            signed_out(),
            alive(),
        ]);
        sleep(secs(1)).await;
        for expected in [
            &[UNKNOWN][..],
            &[ALIVE],
            &[],
            &[UNKNOWN],
            &[FAILED],
            &[],
            &[SIGNED_OUT],
            &[FAILED],
            &[UNKNOWN],
            &[],
            &[ALIVE],
        ] {
            assert_eq!(log.take(), expected);
            sleep(INTERVAL).await;
        }

        std::fs::write(bench.file("cookies.txt"), NO_SESSION).unwrap();
        sleep(INTERVAL * 2).await;
        assert_eq!(log.take(), [SIGNED_OUT]);
    }

    #[tokio::test(start_paused = true)]
    async fn crash_is_logged() {
        let (log, _guard) = Log::capture();
        let bench = Bench::new();
        let _watcher = bench.start([Answer::Panic]);
        sleep(secs(1)).await;
        let lines = log.take();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with("ERROR the watcher of the YouTube session crashed"),
            "{lines:?}"
        );
    }

    #[tokio::test]
    async fn client_builds_in_this_crate() {
        tesserula::check::client().unwrap();
    }
}
