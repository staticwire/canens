// SPDX-License-Identifier: AGPL-3.0-or-later

//! Watches the saved `YouTube` session: checks it on a timer and on signals, shows the state in
//! the log and the metrics, and tells the admins when the bot needs a sign-in.

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use canens_api::Metrics;
use canens_core::UserId;
use serde::{Deserialize, Serialize};
use tesserula::{Jar, SessionState};
use tokio::sync::{Mutex, Notify};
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
/// Time limit for the message to one admin.
const TELL_TIMEOUT: Duration = Duration::from_mins(1);
/// An admin whose message failed is left out this long; every further failure doubles it.
const FIRST_PAUSE: Duration = Duration::from_mins(1);
/// The pause of a failing admin grows up to this.
const LONGEST_PAUSE: Duration = Duration::from_hours(24);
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
    refused: AtomicBool,
}

impl SessionSignal {
    /// Reports a new session in the cookie file; it is always checked.
    pub fn saved(&self) {
        self.0.saved.store(true, Ordering::Release);
        self.0.wake.notify_one();
    }

    /// Reports that the provider was asked to sign in. The watcher drops it during a check and
    /// for one minute after it; the first one without a session is checked at once.
    pub fn sign_in_error(&self) {
        self.0.refused.store(true, Ordering::Release);
        self.0.wake.notify_one();
    }

    /// Waits until a session is saved, and leaves the report for the next check.
    async fn session_saved(&self) {
        while !self.0.saved.load(Ordering::Acquire) {
            self.0.wake.notified().await;
        }
    }

    /// Waits after a check that ended at `ended` until the next one is due. Sign-in errors bring
    /// it forward once `gap` has passed; returns whether one did.
    async fn wait(&self, ended: Instant, interval: Duration, gap: Duration) -> bool {
        let next = sleep(interval.saturating_sub(ended.elapsed()));
        tokio::pin!(next);
        loop {
            let refused = self.0.refused.swap(false, Ordering::AcqRel) && ended.elapsed() >= gap;
            if refused || self.0.saved.load(Ordering::Acquire) {
                return refused;
            }
            tokio::select! {
                () = &mut next => return false,
                () = self.0.wake.notified() => {}
            }
        }
    }
}

/// What the bot writes to its admins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignInAlert {
    /// `YouTube` ended the saved session.
    SignedOut,
    /// `YouTube` asked for a sign-in, and the bot has no session.
    SignInRequired,
}

impl SignInAlert {
    /// Text for a room with the command prefix `prefix`.
    #[must_use]
    pub fn text(self, prefix: &str) -> String {
        match self {
            Self::SignedOut => format!(
                "YouTube signed the bot out, so its tracks may not play. Send {prefix}login youtube here to sign in again."
            ),
            Self::SignInRequired => format!(
                "YouTube asks the bot to sign in, so its tracks may not play. Send {prefix}login youtube here to sign in."
            ),
        }
    }
}

/// Running watcher; dropping it stops the task and the request or message it waits for.
#[derive(Debug)]
#[must_use]
pub struct SessionWatcher {
    task: AbortHandle,
    sending: Sending,
}

/// Held while a message goes to an admin and is marked; true once the watcher stops.
type Sending = Arc<Mutex<bool>>;

impl SessionWatcher {
    /// Starts the watcher with requests to `YouTube`. `tell` writes an alert to one of `admins`
    /// under a transaction ID, which stays the same when the watcher repeats the message.
    pub fn start<T, Sent>(
        cfg: SourcesConfig,
        metrics: Metrics,
        signal: SessionSignal,
        admins: Vec<UserId>,
        tell: T,
    ) -> Self
    where
        T: Fn(UserId, SignInAlert, String) -> Sent + Send + Sync + 'static,
        Sent: Future<Output = Result<()>> + Send + 'static,
    {
        Self::spawn(|sending| async move {
            match tesserula::check::client() {
                Ok(client) => {
                    let check = move |jar, user_agent: String| {
                        let client = client.clone();
                        async move { tesserula::check(&client, &jar, &user_agent).await }
                    };
                    watch(cfg, metrics, signal, check, admins, tell, sending).await;
                }
                Err(e) => tracing::error!(error = %e, "cannot check the YouTube session"),
            }
        })
    }

    /// Starts the watcher with `check`, which gets the cookies and the user agent, in place of
    /// the requests of [`Self::start`].
    pub fn start_with<F, Fut, E, T, Sent>(
        cfg: SourcesConfig,
        metrics: Metrics,
        signal: SessionSignal,
        check: F,
        admins: Vec<UserId>,
        tell: T,
    ) -> Self
    where
        F: Fn(Jar, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<SessionState, E>> + Send + 'static,
        E: Into<anyhow::Error> + Send + 'static,
        T: Fn(UserId, SignInAlert, String) -> Sent + Send + Sync + 'static,
        Sent: Future<Output = Result<()>> + Send + 'static,
    {
        Self::spawn(|sending| watch(cfg, metrics, signal, check, admins, tell, sending))
    }

    /// Stops the watcher. A message on its way to an admin gets its end and its marker first,
    /// and no other message starts.
    pub async fn stop(self) {
        // Waiters get the lock in turn, so the next message finds the stop.
        *self.sending.lock().await = true;
    }

    fn spawn<Fut>(watch: impl FnOnce(Sending) -> Fut) -> Self
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        let sending = Sending::default();
        let task = tokio::spawn(watch(Arc::clone(&sending)));
        let abort = task.abort_handle();
        tokio::spawn(async move {
            if let Err(e) = task.await
                && e.is_panic()
            {
                tracing::error!(error = %e, "the watcher of the YouTube session crashed");
            }
        });
        Self {
            task: abort,
            sending,
        }
    }
}

impl Drop for SessionWatcher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn watch<F, Fut, E, T, Sent>(
    cfg: SourcesConfig,
    metrics: Metrics,
    signal: SessionSignal,
    check: F,
    admins: Vec<UserId>,
    tell: T,
    sending: Sending,
) where
    F: Fn(Jar, String) -> Fut,
    Fut: Future<Output = Result<SessionState, E>>,
    E: Into<anyhow::Error>,
    T: Fn(UserId, SignInAlert, String) -> Sent,
    Sent: Future<Output = Result<()>>,
{
    if !cfg.youtube.enabled {
        return;
    }
    let mut told = Told::load(sign_out_marker(&youtube_cookie_file(&cfg))).await;
    let mut signed_in = None;
    let mut asked = false;
    // The provider was asked to sign in while the cookies held no session.
    let mut refused = false;
    loop {
        // Cleared before the cookies are read, so a session saved after that is checked again.
        if signal.0.saved.swap(false, Ordering::AcqRel) {
            told.forget_sign_out().await;
        }
        let result = match timeout(CHECK_TIMEOUT, look(&cfg, &check)).await {
            Ok(result) => result,
            Err(elapsed) => Err(elapsed.into()),
        };
        let ended = Instant::now();
        let has_session = !matches!(result, Ok(None));
        let mut alert = None;
        let (label, state) = match result {
            Ok(None) => {
                refused |= asked;
                alert = refused.then_some(SignInAlert::SignInRequired);
                (None, Some(false))
            }
            Ok(Some((_, SessionState::Alive))) => {
                refused = false;
                (Some("alive"), Some(true))
            }
            Ok(Some((session, SessionState::SignedOut))) => {
                refused = false;
                told.session_ended(session);
                alert = Some(SignInAlert::SignedOut);
                (Some("signed_out"), Some(false))
            }
            Ok(Some((_, SessionState::Unknown { status }))) => {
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
        if state == Some(true) {
            told.forget_sign_out().await;
        }
        if let Some(alert) = alert {
            tell_admins(&admins, &tell, alert, &signal, &mut told, &sending).await;
        }
        // Checks without a session make no request, so the first sign-in error needs no gap.
        let gap = if has_session || refused {
            SIGN_IN_ERROR_GAP
        } else {
            Duration::ZERO
        };
        let interval = cfg.youtube.session_check_interval;
        asked = signal.wait(ended, interval, gap).await;
    }
}

/// Sends `alert` to the admins who have not got it, except those in a pause after a failure. A
/// session saved meanwhile makes the alert stale and ends the sending, and so does a stop.
async fn tell_admins<T, Sent>(
    admins: &[UserId],
    tell: &T,
    alert: SignInAlert,
    signal: &SessionSignal,
    told: &mut Told,
    sending: &Mutex<bool>,
) where
    T: Fn(UserId, SignInAlert, String) -> Sent,
    Sent: Future<Output = Result<()>>,
{
    // One after another: a direct chat that hangs while it is created holds back all others.
    for admin in admins {
        let delivery = told.delivery(alert, admin);
        if !delivery.is_due() {
            continue;
        }
        let stopping = sending.lock().await;
        if *stopping {
            return;
        }
        let transaction_id = delivery.transaction_id.clone();
        let sent = tokio::select! {
            biased;
            () = signal.session_saved() => return,
            sent = timeout(TELL_TIMEOUT, tell(admin.clone(), alert, transaction_id)) => sent,
        };
        match sent.unwrap_or_else(|elapsed| Err(elapsed.into())) {
            Ok(()) => {
                delivery.told = true;
                if alert == SignInAlert::SignedOut {
                    told.save_sign_out().await;
                }
            }
            Err(e) => {
                delivery.failed();
                tracing::warn!(
                    user = %admin,
                    error = %format!("{e:#}"),
                    "cannot tell an admin about the YouTube sign-in"
                );
            }
        }
    }
}

/// One alert on its way to one admin.
#[derive(Debug)]
struct Delivery {
    /// Same for every attempt, so that a homeserver that has the message drops the repetition.
    /// Random, because some homeservers compare it without the room.
    transaction_id: String,
    told: bool,
    /// Length of the pause after the next failure.
    pause: Duration,
    paused_until: Option<Instant>,
}

impl Delivery {
    fn new() -> Self {
        Self {
            transaction_id: format!("{:032x}", rand::random::<u128>()),
            told: false,
            pause: FIRST_PAUSE,
            paused_until: None,
        }
    }

    fn is_due(&self) -> bool {
        !self.told && self.paused_until.is_none_or(|end| end <= Instant::now())
    }

    fn failed(&mut self) {
        self.paused_until = Some(Instant::now() + self.pause);
        self.pause = LONGEST_PAUSE.min(self.pause * 2);
    }
}

/// Which admins got the alerts.
#[derive(Debug)]
struct Told {
    /// File that keeps `session` and who was told of its sign-out over a restart.
    marker: PathBuf,
    /// The session of `sign_out`, see [`session_hash`].
    session: Option<u64>,
    sign_out: BTreeMap<UserId, Delivery>,
    refusal: BTreeMap<UserId, Delivery>,
}

/// Content of the marker file.
#[derive(Default, Serialize, Deserialize)]
struct Marker {
    session: Option<u64>,
    told: Vec<UserId>,
}

impl Told {
    async fn load(marker: PathBuf) -> Self {
        let bytes = tokio::fs::read(&marker).await.unwrap_or_default();
        let Marker { session, told } = serde_json::from_slice(&bytes).unwrap_or_default();
        let known = |admin| {
            let delivery = Delivery {
                told: true,
                ..Delivery::new()
            };
            (admin, delivery)
        };
        Self {
            marker,
            session,
            sign_out: told.into_iter().map(known).collect(),
            refusal: BTreeMap::new(),
        }
    }

    fn delivery(&mut self, alert: SignInAlert, admin: &UserId) -> &mut Delivery {
        let deliveries = match alert {
            SignInAlert::SignedOut => &mut self.sign_out,
            SignInAlert::SignInRequired => &mut self.refusal,
        };
        deliveries
            .entry(admin.clone())
            .or_insert_with(Delivery::new)
    }

    /// Starts a new sign-out unless `session` is the one that `sign_out` is about.
    fn session_ended(&mut self, session: u64) {
        if self.session.replace(session) != Some(session) {
            self.sign_out.clear();
        }
    }

    async fn save_sign_out(&self) {
        let told = self.sign_out.iter().filter(|(_, delivery)| delivery.told);
        let content = Marker {
            session: self.session,
            told: told.map(|(admin, _)| admin.clone()).collect(),
        };
        if let Err(e) = write_marker(&self.marker, &content).await {
            tracing::warn!(error = %e, "cannot write the marker of the YouTube sign-out");
        }
    }

    async fn forget_sign_out(&mut self) {
        self.session = None;
        self.sign_out.clear();
        if let Err(e) = tokio::fs::remove_file(&self.marker).await
            && e.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(error = %e, "cannot remove the marker of the YouTube sign-out");
        }
    }
}

/// File beside `cookie_file` that names the session that ended and the admins who know of it.
fn sign_out_marker(cookie_file: &Path) -> PathBuf {
    cookie_file.with_file_name("sign-out-told")
}

async fn write_marker(marker: &Path, content: &Marker) -> io::Result<()> {
    // Configured cookies need no directory, so it can be missing.
    if let Some(dir) = marker.parent() {
        tokio::fs::create_dir_all(dir).await?;
    }
    tokio::fs::write(marker, serde_json::to_vec(content)?).await
}

/// Tells the cookies of one session from those of another without showing them.
fn session_hash(jar: &Jar) -> u64 {
    // Rust releases can change the hasher; the admins then get one message again.
    let mut hasher = DefaultHasher::new();
    jar.to_netscape().hash(&mut hasher);
    hasher.finish()
}

/// Checks the session once and returns its hash and state; `None` means that the cookies hold no
/// session.
async fn look<F, Fut, E>(cfg: &SourcesConfig, check: &F) -> Result<Option<(u64, SessionState)>>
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
    let session = session_hash(&jar);
    let state = check(jar, user_agent).await.map_err(Into::into)?;
    Ok(Some((session, state)))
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
pub(crate) mod tests {
    use std::collections::{HashMap, HashSet, VecDeque};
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
        SlowSignOut(Duration),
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

    /// How a message to an admin ends.
    #[derive(Clone, Copy)]
    enum Tell {
        Sent,
        Slow(Duration),
        Error,
        Hang,
        /// The homeserver has the message, and its answer is lost.
        Lost,
        /// The homeserver has the message, and its answer takes this long.
        Late(Duration),
    }

    /// Time in whole seconds, admin and text.
    type Message = (u64, String, String);

    /// Data directory, metrics, recorded checks and messages of a watcher.
    struct Bench {
        dir: TempDir,
        env: Vec<(&'static str, String)>,
        metrics: Metrics,
        signal: SessionSignal,
        calls: Arc<Mutex<Vec<Call>>>,
        admins: Vec<UserId>,
        /// Admins that are missing here get every message.
        tells: Arc<Mutex<HashMap<String, Tell>>>,
        /// Time in whole seconds and admin of every attempt to send a message.
        attempts: Arc<Mutex<Vec<(u64, String)>>>,
        /// Transaction IDs that the homeserver knows, whatever the room.
        transactions: Arc<Mutex<HashSet<String>>>,
        messages: Arc<Mutex<Vec<Message>>>,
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
                admins: Vec::new(),
                tells: Arc::default(),
                attempts: Arc::default(),
                transactions: Arc::default(),
                messages: Arc::default(),
            }
        }

        fn with_admins(mut self) -> Self {
            self.admins = [ALICE, BOB].map(|id| UserId::parse(id).unwrap()).into();
            self
        }

        fn answer_of(&self, admin: &str, tell: Tell) {
            self.tells.lock().unwrap().insert(admin.to_owned(), tell);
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
                        Some(Answer::SlowSignOut(time)) => {
                            sleep(time).await;
                            Ok(SessionState::SignedOut)
                        }
                        Some(Answer::Error) => Err(anyhow!("connection refused")),
                        Some(Answer::Hang) => std::future::pending().await,
                        Some(Answer::Panic) => panic!("boom"),
                    }
                }
            };
            let tells = Arc::clone(&self.tells);
            let messages = Arc::clone(&self.messages);
            let attempts = Arc::clone(&self.attempts);
            let transactions = Arc::clone(&self.transactions);
            let tell = move |admin: UserId, alert: SignInAlert, transaction_id: String| {
                let admin = admin.as_str().to_owned();
                let answer = tells.lock().unwrap().get(&admin).copied();
                let attempt = (started.elapsed().as_secs(), admin.clone());
                attempts.lock().unwrap().push(attempt);
                let messages = Arc::clone(&messages);
                let transactions = Arc::clone(&transactions);
                async move {
                    match answer {
                        None | Some(Tell::Sent | Tell::Lost | Tell::Late(_)) => {}
                        Some(Tell::Slow(time)) => sleep(time).await,
                        Some(Tell::Error) => return Err(anyhow!("no room")),
                        Some(Tell::Hang) => std::future::pending().await,
                    }
                    let text = alert.text(if admin == ALICE { "!" } else { "?" });
                    let at = started.elapsed().as_secs();
                    if transactions.lock().unwrap().insert(transaction_id) {
                        messages.lock().unwrap().push((at, admin, text));
                    }
                    match answer {
                        Some(Tell::Lost) => return Err(anyhow!("the answer was lost")),
                        Some(Tell::Late(time)) => sleep(time).await,
                        _ => {}
                    }
                    Ok(())
                }
            };
            SessionWatcher::start_with(
                cfg,
                self.metrics.clone(),
                self.signal.clone(),
                check,
                self.admins.clone(),
                tell,
            )
        }

        /// Starts a watcher and lets `time` pass.
        async fn run(
            &self,
            answers: impl IntoIterator<Item = Answer>,
            time: Duration,
        ) -> SessionWatcher {
            let watcher = self.start(answers);
            sleep(time).await;
            watcher
        }

        /// The messages since the last call.
        fn take_messages(&self) -> Vec<Message> {
            std::mem::take(&mut *self.messages.lock().unwrap())
        }

        /// Times of the attempts to reach `admin` since the last call.
        fn take_attempts(&self, admin: &str) -> Vec<u64> {
            let attempts = std::mem::take(&mut *self.attempts.lock().unwrap());
            let of_admin = attempts.iter().filter(|(_, to)| to == admin);
            of_admin.map(|(at, _)| *at).collect()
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
    pub(crate) struct Log(Arc<Mutex<Vec<u8>>>);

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
        pub(crate) fn capture() -> (Self, impl Sized) {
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
        pub(crate) fn take(&self) -> Vec<String> {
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

    const ALICE: &str = "@alice:example.org";
    const BOB: &str = "@bob:example.org";
    const MARKER: &str = "sign-out-told";

    fn signed_out() -> Answer {
        Answer::State(SessionState::SignedOut)
    }

    fn unknown() -> Answer {
        Answer::State(SessionState::Unknown { status: 503 })
    }

    fn signed_out_to(at: u64, admin: &'static str, prefix: &str) -> Message {
        let text = format!(
            "YouTube signed the bot out, so its tracks may not play. Send {prefix}login youtube here to sign in again."
        );
        (at, admin.to_owned(), text)
    }

    fn sign_in_required_to(at: u64, admin: &'static str, prefix: &str) -> Message {
        let text = format!(
            "YouTube asks the bot to sign in, so its tracks may not play. Send {prefix}login youtube here to sign in."
        );
        (at, admin.to_owned(), text)
    }

    #[tokio::test(start_paused = true)]
    async fn sign_out_is_told_to_every_admin_once() {
        let bench = Bench::new().with_admins();
        let _watcher = bench.start([signed_out(), signed_out(), signed_out()]);
        sleep(INTERVAL * 2 + secs(1)).await;
        assert_eq!(bench.times(), [0, 600, 1200]);
        assert_eq!(
            bench.take_messages(),
            [signed_out_to(0, ALICE, "!"), signed_out_to(0, BOB, "?")]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn told_sign_out_survives_a_restart() {
        let bench = Bench::new().with_admins();
        drop(bench.run([signed_out()], secs(1)).await);
        assert_eq!(bench.take_messages().len(), 2);
        let answers = [signed_out(), unknown(), Answer::Error, signed_out()];
        drop(bench.run(answers, INTERVAL * 3 + secs(1)).await);
        drop(bench.run([signed_out()], secs(1)).await);
        assert_eq!(bench.take_messages(), []);
        let marker = std::fs::read_to_string(bench.file(MARKER)).unwrap();
        assert!(!marker.contains("file"), "{marker}");
    }

    #[tokio::test(start_paused = true)]
    async fn sign_out_after_a_live_session_is_told_again() {
        let bench = Bench::new().with_admins();
        let alive = || Answer::State(SessionState::Alive);
        let answers = [signed_out(), alive(), signed_out(), alive()];
        drop(bench.run(answers, INTERVAL * 3 + secs(1)).await);
        assert_eq!(
            bench.take_messages(),
            [
                signed_out_to(0, ALICE, "!"),
                signed_out_to(0, BOB, "?"),
                signed_out_to(1200, ALICE, "!"),
                signed_out_to(1200, BOB, "?"),
            ]
        );
        drop(bench.run([signed_out()], secs(1)).await);
        assert_eq!(bench.take_messages().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn sign_out_after_a_saved_session_is_told_again() {
        let bench = Bench::new().with_admins();
        let watcher = bench
            .run([signed_out(), signed_out(), unknown()], secs(10))
            .await;
        bench.take_messages();
        bench.signal.saved();
        sleep(secs(1)).await;
        assert_eq!(
            bench.take_messages(),
            [signed_out_to(10, ALICE, "!"), signed_out_to(10, BOB, "?")]
        );
        bench.signal.saved();
        sleep(secs(1)).await;
        drop(watcher);
        drop(bench.run([signed_out()], secs(1)).await);
        assert_eq!(bench.take_messages().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn unclear_checks_tell_nothing() {
        let bench = Bench::new().with_admins();
        let _watcher = bench
            .run([unknown(), Answer::Error, unknown()], secs(61))
            .await;
        bench.signal.sign_in_error();
        sleep(secs(61)).await;
        bench.signal.sign_in_error();
        sleep(secs(1)).await;
        assert_eq!(bench.times(), [0, 61, 122]);
        std::fs::remove_file(bench.file("cookies.txt")).unwrap();
        sleep(INTERVAL).await;
        assert_eq!(bench.metrics.youtube_signed_in().get(), 0);
        assert_eq!(bench.take_messages(), []);
    }

    #[tokio::test(start_paused = true)]
    async fn sign_in_error_with_a_live_session_tells_nothing() {
        let bench = Bench::new().with_admins();
        let _watcher = bench.run([], secs(10)).await;
        bench.signal.sign_in_error();
        sleep(secs(51)).await;
        bench.signal.sign_in_error();
        sleep(secs(10)).await;
        assert_eq!(bench.times(), [0, 61]);
        bench.signal.sign_in_error();
        std::fs::remove_file(bench.file("cookies.txt")).unwrap();
        sleep(INTERVAL * 2).await;
        assert_eq!(bench.metrics.youtube_signed_in().get(), 0);
        assert_eq!(bench.take_messages(), []);
    }

    #[tokio::test(start_paused = true)]
    async fn sign_in_error_without_a_session_is_told_once_per_run() {
        let bench = Bench::empty().with_admins();
        let watcher = bench.run([], INTERVAL + secs(10)).await;
        assert_eq!(bench.take_messages(), []);
        bench.signal.sign_in_error();
        sleep(secs(1)).await;
        assert_eq!(
            bench.take_messages(),
            [
                sign_in_required_to(610, ALICE, "!"),
                sign_in_required_to(610, BOB, "?"),
            ]
        );
        for _ in 0..3 {
            bench.signal.sign_in_error();
            sleep(INTERVAL).await;
        }
        assert_eq!(bench.take_messages(), []);
        drop(watcher);

        // Rooms play before the watcher starts.
        bench.signal.sign_in_error();
        drop(bench.run([], secs(1)).await);
        assert_eq!(bench.take_messages().len(), 2);
        assert!(!bench.file(MARKER).exists());
        assert_eq!(bench.times(), [0; 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn failing_admin_does_not_stop_the_others() {
        let (log, _guard) = Log::capture();
        let bench = Bench::new().with_admins();
        bench.answer_of(ALICE, Tell::Error);
        let _watcher = bench.run([signed_out(), signed_out()], secs(1)).await;
        assert_eq!(bench.take_messages(), [signed_out_to(0, BOB, "?")]);
        assert_eq!(
            log.take(),
            [
                "WARN the bot is not signed in to YouTube",
                "WARN cannot tell an admin about the YouTube sign-in user=@alice:example.org error=no room",
            ]
        );
        sleep(INTERVAL).await;
        assert_eq!(bench.take_messages(), []);
        assert_eq!(
            log.take(),
            [
                "WARN cannot tell an admin about the YouTube sign-in user=@alice:example.org error=no room"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn told_admin_does_not_hold_back_the_next() {
        let bench = Bench::new().with_admins();
        bench.answer_of(BOB, Tell::Error);
        let _watcher = bench.run([signed_out(), signed_out()], secs(1)).await;
        assert_eq!(bench.take_messages(), [signed_out_to(0, ALICE, "!")]);
        bench.answer_of(BOB, Tell::Sent);
        sleep(INTERVAL).await;
        assert_eq!(bench.take_messages(), [signed_out_to(600, BOB, "?")]);
    }

    #[tokio::test(start_paused = true)]
    async fn paused_admin_does_not_hold_back_the_next() {
        let mut bench = Bench::new().with_admins();
        let interval = ("CANENS_YOUTUBE__SESSION_CHECK_INTERVAL", "1m".to_owned());
        bench.env.push(interval);
        bench.answer_of(ALICE, Tell::Error);
        bench.answer_of(BOB, Tell::Hang);
        let answers = [signed_out(), signed_out(), signed_out()];
        let _watcher = bench.run(answers, secs(61)).await;
        // Alice failed at 0 and 60 and waits until 180; Bob failed at 60 and waits until 120.
        bench.answer_of(BOB, Tell::Sent);
        sleep(secs(60)).await;
        assert_eq!(bench.take_messages(), [signed_out_to(120, BOB, "?")]);
        assert_eq!(bench.take_attempts(ALICE), [0, 60]);
    }

    #[tokio::test(start_paused = true)]
    async fn hanging_admin_is_given_up_after_60_seconds() {
        let bench = Bench::new().with_admins();
        bench.answer_of(ALICE, Tell::Hang);
        bench.answer_of(BOB, Tell::Slow(secs(59)));
        let _watcher = bench.run([signed_out(), signed_out()], secs(118)).await;
        assert_eq!(bench.take_messages(), []);
        sleep(secs(2)).await;
        assert_eq!(bench.take_messages(), [signed_out_to(119, BOB, "?")]);
        sleep(INTERVAL).await;
        assert_eq!(bench.take_messages(), []);
        assert_eq!(bench.times(), [0, 600]);
    }

    #[tokio::test(start_paused = true)]
    async fn sign_out_told_to_nobody_is_tried_again() {
        let bench = Bench::new().with_admins();
        bench.answer_of(ALICE, Tell::Error);
        bench.answer_of(BOB, Tell::Hang);
        let _watcher = bench
            .run([signed_out(), unknown(), signed_out()], secs(61))
            .await;
        assert!(!bench.file(MARKER).exists());
        bench.answer_of(ALICE, Tell::Sent);
        sleep(INTERVAL).await;
        assert_eq!(bench.take_messages(), []);
        sleep(INTERVAL).await;
        assert_eq!(bench.take_messages(), [signed_out_to(1200, ALICE, "!")]);
        assert!(bench.file(MARKER).exists());
    }

    #[tokio::test(start_paused = true)]
    async fn sign_in_error_told_to_nobody_is_tried_again() {
        let bench = Bench::empty().with_admins();
        bench.answer_of(ALICE, Tell::Error);
        bench.answer_of(BOB, Tell::Error);
        let _watcher = bench.run([], secs(10)).await;
        bench.signal.sign_in_error();
        sleep(secs(1)).await;
        bench.answer_of(BOB, Tell::Sent);
        sleep(secs(598)).await;
        assert_eq!(bench.take_messages(), []);
        sleep(INTERVAL).await;
        assert_eq!(bench.take_messages(), [sign_in_required_to(610, BOB, "?")]);
    }

    #[tokio::test(start_paused = true)]
    async fn untold_sign_in_error_waits_a_minute() {
        let bench = Bench::empty().with_admins();
        bench.answer_of(ALICE, Tell::Error);
        bench.answer_of(BOB, Tell::Error);
        let _watcher = bench.run([], secs(10)).await;
        bench.signal.sign_in_error();
        sleep(secs(1)).await;
        bench.answer_of(ALICE, Tell::Sent);
        bench.signal.sign_in_error();
        sleep(secs(61)).await;
        assert_eq!(bench.take_messages(), []);
        bench.signal.sign_in_error();
        sleep(secs(1)).await;
        assert_eq!(bench.take_messages(), [sign_in_required_to(72, ALICE, "!")]);
    }

    #[tokio::test(start_paused = true)]
    async fn session_ends_an_untold_sign_in_error() {
        for state in [SessionState::Alive, SessionState::SignedOut] {
            let bench = Bench::empty().with_admins();
            bench.answer_of(ALICE, Tell::Error);
            bench.answer_of(BOB, Tell::Error);
            let _watcher = bench.run([Answer::State(state.clone())], secs(10)).await;
            bench.signal.sign_in_error();
            sleep(secs(1)).await;
            std::fs::write(bench.file("cookies.txt"), cookies("new")).unwrap();
            bench.signal.saved();
            sleep(secs(1)).await;
            assert_eq!(bench.times(), [11], "{state:?}");
            bench.answer_of(ALICE, Tell::Sent);
            std::fs::remove_file(bench.file("cookies.txt")).unwrap();
            sleep(INTERVAL * 2).await;
            assert_eq!(bench.take_messages(), [], "{state:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn without_admins_nothing_is_marked_as_told() {
        let mut bench = Bench::new();
        drop(bench.run([signed_out(), signed_out()], INTERVAL).await);
        assert!(!bench.file(MARKER).exists());
        bench = bench.with_admins();
        drop(bench.run([signed_out()], secs(1)).await);
        assert_eq!(bench.take_messages().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn sign_out_is_told_once_without_a_usable_marker() {
        let (log, _guard) = Log::capture();
        let bench = Bench::new().with_admins();
        std::fs::create_dir(bench.file(MARKER)).unwrap();
        let _watcher = bench
            .run([signed_out(), signed_out()], INTERVAL + secs(1))
            .await;
        assert_eq!(bench.take_messages().len(), 2);
        let lines = log.take();
        assert_eq!(lines.len(), 3, "{lines:?}");
        for line in &lines[1..] {
            assert!(
                line.starts_with("WARN cannot write the marker of the YouTube sign-out"),
                "{lines:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn sign_out_of_configured_cookies_is_marked() {
        let mut bench = Bench::empty().with_admins();
        bench
            .env
            .push(("CANENS_YOUTUBE__COOKIES", cookies("configured")));
        std::fs::remove_dir(bench.dir.path().join("youtube")).unwrap();
        drop(bench.run([signed_out()], secs(1)).await);
        assert!(bench.file(MARKER).exists());
    }

    #[tokio::test(start_paused = true)]
    async fn session_saved_during_a_message_is_checked_at_once() {
        let bench = Bench::new().with_admins();
        bench.answer_of(BOB, Tell::Hang);
        let _watcher = bench.run([signed_out()], secs(10)).await;
        assert!(bench.file(MARKER).exists());
        bench.signal.saved();
        sleep(secs(1)).await;
        assert_eq!(bench.times(), [0, 10]);
        assert!(!bench.file(MARKER).exists());
        sleep(secs(300)).await;
        assert_eq!(bench.times(), [0, 10]);
    }

    #[tokio::test(start_paused = true)]
    async fn session_saved_during_a_check_makes_its_sign_out_stale() {
        let bench = Bench::new().with_admins();
        let _watcher = bench.run([Answer::SlowSignOut(secs(20))], secs(10)).await;
        bench.signal.saved();
        sleep(secs(20)).await;
        assert_eq!(bench.times(), [0, 20]);
        assert_eq!(bench.take_messages(), []);
    }

    #[tokio::test(start_paused = true)]
    async fn sign_in_error_during_a_message_is_not_lost() {
        let bench = Bench::new().with_admins();
        bench.answer_of(ALICE, Tell::Hang);
        bench.answer_of(BOB, Tell::Slow(secs(30)));
        let _watcher = bench.run([signed_out()], secs(80)).await;
        bench.signal.sign_in_error();
        sleep(secs(11)).await;
        assert_eq!(bench.times(), [0, 90]);
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_watcher_stops_a_hanging_message() {
        let bench = Bench::new().with_admins();
        bench.answer_of(ALICE, Tell::Slow(secs(20)));
        let watcher = bench.run([signed_out()], secs(10)).await;
        drop(watcher);
        sleep(INTERVAL).await;
        assert_eq!(bench.take_messages(), []);
        assert!(!bench.file(MARKER).exists());
        assert_eq!(bench.times(), [0]);
    }

    #[tokio::test(start_paused = true)]
    async fn stop_during_a_message_keeps_its_marker() {
        let bench = Bench::new().with_admins();
        bench.answer_of(ALICE, Tell::Late(secs(3)));
        let watcher = bench.run([signed_out()], secs(1)).await;
        let stopped = Instant::now();
        watcher.stop().await;
        assert_eq!(stopped.elapsed().as_secs(), 2);
        sleep(INTERVAL).await;
        assert_eq!(bench.take_messages(), [signed_out_to(0, ALICE, "!")]);
        assert_eq!(bench.take_attempts(BOB), [0; 0]);

        drop(bench.run([signed_out()], secs(1)).await);
        assert_eq!(bench.take_messages(), [signed_out_to(0, BOB, "?")]);
    }

    #[tokio::test(start_paused = true)]
    async fn stop_during_a_message_starts_no_other() {
        let bench = Bench::new().with_admins();
        bench.answer_of(ALICE, Tell::Late(secs(3)));
        let mut watcher = bench.run([signed_out()], secs(1)).await;
        // The abort at the end of the stop would hide a message that starts after it.
        let idle = tokio::spawn(async {}).abort_handle();
        let task = std::mem::replace(&mut watcher.task, idle);
        watcher.stop().await;
        sleep(INTERVAL / 2).await;
        assert!(!task.is_finished());
        task.abort();
        assert_eq!(bench.take_attempts(BOB), [0; 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn stop_does_not_wait_for_a_check() {
        let bench = Bench::new();
        let watcher = bench.run([Answer::Hang], secs(1)).await;
        let stopped = Instant::now();
        watcher.stop().await;
        assert_eq!(stopped.elapsed().as_secs(), 0);
        sleep(INTERVAL).await;
        assert_eq!(bench.series().await, ["signed_in 0"]);
        assert_eq!(bench.times(), [0]);
    }

    #[tokio::test(start_paused = true)]
    async fn admin_whose_message_failed_is_told_at_a_later_check() {
        let bench = Bench::new().with_admins();
        bench.answer_of(ALICE, Tell::Error);
        let answers = [signed_out(), unknown(), signed_out(), signed_out()];
        let watcher = bench.run(answers, secs(1)).await;
        assert_eq!(bench.take_messages(), [signed_out_to(0, BOB, "?")]);
        bench.answer_of(ALICE, Tell::Sent);
        sleep(INTERVAL * 3).await;
        assert_eq!(bench.take_messages(), [signed_out_to(1200, ALICE, "!")]);
        drop(watcher);
        drop(bench.run([signed_out()], secs(1)).await);
        assert_eq!(bench.take_messages(), []);
    }

    #[tokio::test(start_paused = true)]
    async fn sign_in_error_reaches_the_admin_whose_message_failed() {
        let bench = Bench::empty().with_admins();
        bench.answer_of(ALICE, Tell::Error);
        let _watcher = bench.run([], secs(10)).await;
        bench.signal.sign_in_error();
        sleep(secs(1)).await;
        assert_eq!(bench.take_messages(), [sign_in_required_to(10, BOB, "?")]);
        bench.answer_of(ALICE, Tell::Sent);
        sleep(INTERVAL * 2).await;
        assert_eq!(
            bench.take_messages(),
            [sign_in_required_to(610, ALICE, "!")]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn restart_reaches_the_admin_who_was_not_told() {
        let bench = Bench::new().with_admins();
        bench.answer_of(ALICE, Tell::Error);
        drop(bench.run([signed_out()], secs(1)).await);
        assert_eq!(bench.take_messages(), [signed_out_to(0, BOB, "?")]);
        bench.answer_of(ALICE, Tell::Sent);
        drop(bench.run([signed_out()], secs(1)).await);
        assert_eq!(bench.take_messages(), [signed_out_to(0, ALICE, "!")]);
        drop(bench.run([signed_out()], secs(1)).await);
        assert_eq!(bench.take_messages(), []);
    }

    #[tokio::test(start_paused = true)]
    async fn admin_listed_twice_gets_one_message() {
        let mut bench = Bench::new().with_admins();
        bench.admins.push(bench.admins[0].clone());
        let _watcher = bench.run([signed_out(), signed_out()], secs(10)).await;
        assert_eq!(
            bench.take_messages(),
            [signed_out_to(0, ALICE, "!"), signed_out_to(0, BOB, "?")]
        );
        // Failed messages are not repeated by the second entry either.
        bench.answer_of(ALICE, Tell::Error);
        bench.signal.saved();
        sleep(secs(1)).await;
        assert_eq!(bench.take_attempts(ALICE), [0, 10]);
    }

    #[tokio::test(start_paused = true)]
    async fn failing_admin_is_tried_at_growing_pauses() {
        let mut bench = Bench::new().with_admins();
        let interval = ("CANENS_YOUTUBE__SESSION_CHECK_INTERVAL", "1m".to_owned());
        bench.env.push(interval);
        bench.answer_of(ALICE, Tell::Error);
        let answers = std::iter::repeat_with(signed_out).take(10_000);
        let _watcher = bench.run(answers, secs(300_000)).await;
        // The pause doubles from one minute and stops growing at one day.
        assert_eq!(
            bench.take_attempts(ALICE),
            [
                0, 60, 180, 420, 900, 1860, 3780, 7620, 15300, 30660, 61380, 122_820, 209_220,
                295_620,
            ]
        );
        assert_eq!(bench.take_messages(), [signed_out_to(0, BOB, "?")]);

        // Neither admin waits for the pause of the last sign-out.
        bench.signal.saved();
        sleep(secs(61)).await;
        assert_eq!(bench.take_messages(), [signed_out_to(300_000, BOB, "?")]);
        assert_eq!(bench.take_attempts(ALICE), [300_000, 300_060]);
    }

    #[tokio::test(start_paused = true)]
    async fn sign_out_of_replaced_cookies_is_told() {
        let bench = Bench::new().with_admins();
        let watcher = bench
            .run([signed_out(), signed_out(), signed_out()], secs(1))
            .await;
        assert_eq!(bench.take_messages().len(), 2);
        std::fs::write(bench.file("cookies.txt"), cookies("new")).unwrap();
        sleep(INTERVAL * 2).await;
        assert_eq!(
            bench.take_messages(),
            [signed_out_to(600, ALICE, "!"), signed_out_to(600, BOB, "?")]
        );
        drop(watcher);
        std::fs::write(bench.file("cookies.txt"), cookies("newer")).unwrap();
        drop(bench.run([signed_out()], secs(1)).await);
        assert_eq!(
            bench.take_messages(),
            [signed_out_to(0, ALICE, "!"), signed_out_to(0, BOB, "?")]
        );
        drop(bench.run([signed_out()], secs(1)).await);
        assert_eq!(bench.take_messages(), []);
    }

    #[tokio::test(start_paused = true)]
    async fn marker_of_something_else_counts_as_absent() {
        for marker in [&b""[..], b"\xff\xfe", b"told\n", b"{}", ALICE.as_bytes()] {
            let bench = Bench::new().with_admins();
            std::fs::write(bench.file(MARKER), marker).unwrap();
            drop(bench.run([signed_out()], secs(1)).await);
            assert_eq!(bench.take_messages().len(), 2, "{marker:?}");
            drop(bench.run([signed_out()], secs(1)).await);
            assert_eq!(bench.take_messages(), [], "{marker:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn message_with_a_lost_answer_is_not_repeated() {
        for tell in [Tell::Lost, Tell::Late(secs(61))] {
            let mut bench = Bench::new().with_admins();
            bench.admins.pop();
            bench.answer_of(ALICE, tell);
            let _watcher = bench
                .run([signed_out(), signed_out()], INTERVAL + secs(1))
                .await;
            assert_eq!(bench.take_attempts(ALICE), [0, 600]);
            assert_eq!(bench.take_messages(), [signed_out_to(0, ALICE, "!")]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn transaction_ids_differ_between_admins_alerts_and_runs() {
        let bench = Bench::empty().with_admins();
        for _ in 0..2 {
            let _watcher = bench.run([signed_out()], secs(1)).await;
            bench.signal.sign_in_error();
            sleep(secs(1)).await;
            std::fs::write(bench.file("cookies.txt"), cookies("new")).unwrap();
            bench.signal.saved();
            sleep(secs(1)).await;
            std::fs::remove_file(bench.file("cookies.txt")).unwrap();
        }
        assert_eq!(bench.transactions.lock().unwrap().len(), 8);
        assert_eq!(bench.take_messages().len(), 8);
    }

    #[tokio::test(start_paused = true)]
    async fn sign_in_error_after_a_session_in_between_is_not_told_again() {
        let bench = Bench::empty().with_admins();
        let _watcher = bench.run([], secs(1)).await;
        bench.signal.sign_in_error();
        sleep(secs(1)).await;
        assert_eq!(bench.take_messages().len(), 2);
        std::fs::write(bench.file("cookies.txt"), cookies("new")).unwrap();
        bench.signal.saved();
        sleep(secs(1)).await;
        assert_eq!(bench.metrics.youtube_signed_in().get(), 1);
        std::fs::remove_file(bench.file("cookies.txt")).unwrap();
        sleep(INTERVAL).await;
        bench.signal.sign_in_error();
        sleep(INTERVAL).await;
        assert_eq!(bench.metrics.youtube_signed_in().get(), 0);
        assert_eq!(bench.take_messages(), []);
    }

    #[tokio::test(start_paused = true)]
    async fn unclear_check_keeps_an_untold_sign_in_error() {
        for unclear in [unknown(), Answer::Error] {
            let bench = Bench::empty().with_admins();
            bench.answer_of(ALICE, Tell::Error);
            bench.answer_of(BOB, Tell::Error);
            let _watcher = bench.run([unclear], secs(10)).await;
            bench.signal.sign_in_error();
            sleep(secs(1)).await;
            std::fs::write(bench.file("cookies.txt"), cookies("new")).unwrap();
            sleep(INTERVAL).await;
            assert_eq!(bench.times(), [610]);
            std::fs::remove_file(bench.file("cookies.txt")).unwrap();
            bench.answer_of(ALICE, Tell::Sent);
            sleep(INTERVAL).await;
            assert_eq!(
                bench.take_messages(),
                [sign_in_required_to(1210, ALICE, "!")]
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn sign_in_errors_after_a_failed_check_wait_a_minute() {
        let bench = Bench::new();
        let _watcher = bench.run([Answer::Error], secs(10)).await;
        for _ in 0..3 {
            bench.signal.sign_in_error();
            sleep(secs(10)).await;
        }
        assert_eq!(bench.times(), [0]);
        sleep(secs(21)).await;
        bench.signal.sign_in_error();
        sleep(secs(1)).await;
        assert_eq!(bench.times(), [0, 61]);
    }

    #[tokio::test]
    async fn client_builds_in_this_crate() {
        tesserula::check::client().unwrap();
    }
}
