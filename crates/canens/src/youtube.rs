// SPDX-License-Identifier: AGPL-3.0-or-later

//! `YouTube` sign-in through the HTTP server of the bot: a Chromium window shown on a page
//! under `/youtube/`, whose cookies go to the file the `YouTube` provider reads.

use std::collections::HashMap;
use std::fs::DirEntry;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use axum::Router;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use canens_core::{Reply, RoomKey};
use canens_matrix::write_secret_file;
use tesserula::browser::SignInError;
use tesserula::cdp::CdpError;
use tesserula::{SignIn, SignInConfig, SignInPage, SignedIn};
use tokio::sync::{Mutex, watch};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tower::ServiceExt;

use crate::config::YoutubeConfig;
use crate::room::Chat;
use crate::youtube_session::SessionSignal;

const PREFIX: &str = "/youtube";
/// Longest start of the browser. Its X server and its first answer have 30 seconds each.
const START_TIMEOUT: Duration = Duration::from_secs(90);
/// Longest time the browser waits for the user to sign in.
const SIGN_IN_TIMEOUT: Duration = Duration::from_mins(15);

/// Running sign-in: the address of its page, the routes that serve it and the rooms that got
/// the address, each with its command prefix.
#[derive(Debug)]
struct Running {
    url: String,
    routes: Router,
    rooms: HashMap<RoomKey, String>,
}

/// Starts sign-ins and serves the page of the one that runs. One runs at a time.
#[derive(Debug, Clone)]
pub struct YoutubeSignIn {
    chromium: PathBuf,
    sandbox: bool,
    cookie_file: PathBuf,
    /// Address of the HTTP server as seen from the host, such as `http://127.0.0.1:23648`.
    base: String,
    /// Every request to the page takes it, so nothing holds it while a browser starts.
    running: Arc<Mutex<Option<Running>>>,
    /// Tasks that wait for the end of a sign-in. Held while a browser starts.
    tasks: Arc<Mutex<JoinSet<()>>>,
    /// Turns true when the bot stops.
    stopping: watch::Sender<bool>,
    session: SessionSignal,
}

impl YoutubeSignIn {
    #[must_use]
    pub fn new(youtube: &YoutubeConfig, cookie_file: PathBuf, port: u16) -> Self {
        Self {
            chromium: youtube.chromium.clone(),
            sandbox: youtube.chromium_sandbox,
            cookie_file,
            base: format!("http://127.0.0.1:{port}"),
            running: Arc::default(),
            tasks: Arc::default(),
            stopping: watch::Sender::new(false),
            session: SessionSignal::default(),
        }
    }

    /// Signal that a saved session raises.
    #[must_use]
    pub fn session_signal(&self) -> SessionSignal {
        self.session.clone()
    }

    /// Routes under `/youtube/`; they answer 404 while no sign-in runs.
    pub fn router(&self) -> Router {
        Router::new()
            // `nest_service` hides its tail from `Path`; a `{*rest}` route would hand the page a
            // second path parameter.
            .nest_service(PREFIX, any(forward).with_state(self.clone()))
    }

    /// Starts Chromium and returns the address of the sign-in page, such as
    /// `http://127.0.0.1:23648/youtube/3f9c.../`. While a sign-in runs, returns the address of that one.
    /// `chat` tells every `room` that got the address how the sign-in ended, and names the
    /// command with the `prefix` of that room. The error is safe to show to users.
    pub async fn start(
        &self,
        room: RoomKey,
        prefix: String,
        chat: Arc<dyn Chat>,
    ) -> Result<String, String> {
        let started = tokio::select! {
            biased;
            () = self.stopped() => return Err("the bot is stopping".to_owned()),
            started = self.join_or_open(room, prefix, chat) => started,
        };
        started.map_err(|e| {
            tracing::warn!(
                error = %format!("{e:#}"),
                cookie_file = %self.cookie_file.display(),
                "cannot start the YouTube sign-in"
            );
            start_failure(&e)
        })
    }

    async fn join_or_open(
        &self,
        room: RoomKey,
        prefix: String,
        chat: Arc<dyn Chat>,
    ) -> Result<String> {
        let mut tasks = self.tasks.lock().await;
        if let Some(current) = self.running.lock().await.as_mut() {
            current.rooms.insert(room, prefix);
            return Ok(current.url.clone());
        }
        let (mut opened, sign_in) = self.open().await?;
        opened.rooms.insert(room, prefix);
        let url = opened.url.clone();
        // No `.await` after this one: a stop in between would leave a page without its task.
        let mut running = self.running.lock().await;
        *running = Some(opened);
        let this = self.clone();
        let end = sign_in.finish_until(async move {
            tokio::select! {
                () = sleep(SIGN_IN_TIMEOUT) => {}
                () = this.stopped() => {}
            }
        });
        self.watch_end(&mut tasks, url.clone(), end, chat);
        Ok(url)
    }

    /// Completes when the bot stops.
    async fn stopped(&self) {
        // `self` holds the sender, so the channel stays open.
        let _ = self.stopping.subscribe().wait_for(|stop| *stop).await;
    }

    /// Ends a start and a waiting sign-in, and refuses every later one. Returns when a finished
    /// sign-in has saved its session and every waiting room is told.
    pub async fn stop(&self) {
        self.stopping.send_replace(true);
        let mut tasks = self.tasks.lock().await;
        while tasks.join_next().await.is_some() {}
    }

    /// Removes the browser profiles and X cookies that a killed bot left beside the cookie file.
    /// They hold a session of the account. No sign-in may run.
    pub async fn remove_leftovers(&self) {
        let Some(dir) = self.cookie_file.parent().map(Path::to_owned) else {
            return;
        };
        if let Err(e) = tokio::task::spawn_blocking(move || remove_leftovers(&dir)).await {
            tracing::warn!(error = %e, "the removal of old browser profiles failed");
        }
    }

    /// Starts Chromium and builds its page.
    async fn open(&self) -> Result<(Running, SignIn)> {
        let dir = self
            .cookie_file
            .parent()
            .context("the cookie file has no parent directory")?;
        tokio::fs::create_dir_all(dir)
            .await
            .context("creating the directory of the cookie file")?;
        self.remove_leftovers().await;
        let mut config = SignInConfig::new(&self.chromium, dir);
        config.sandbox = self.sandbox;
        let Ok(started) = timeout(START_TIMEOUT, SignIn::start(config)).await else {
            bail!(
                "starting Chromium: the browser did not start within {} seconds",
                START_TIMEOUT.as_secs()
            );
        };
        let sign_in = started.context("starting Chromium")?;
        let page = SignInPage::new().context("creating the sign-in page")?;
        let running = Running {
            url: format!("{}{PREFIX}{}", self.base, page.path()),
            routes: page.router(&sign_in),
            rooms: HashMap::new(),
        };
        Ok((running, sign_in))
    }

    /// Runs [`Self::finish`] for the sign-in at `url` as one of `tasks`.
    fn watch_end(
        &self,
        tasks: &mut JoinSet<()>,
        url: String,
        end: impl Future<Output = Result<Option<SignedIn>, SignInError>> + Send + 'static,
        chat: Arc<dyn Chat>,
    ) {
        // Tasks that ended stay in the set until somebody takes them.
        while tasks.try_join_next().is_some() {}
        let this = self.clone();
        let finished = tokio::spawn(async move { this.finish(end, &*chat).await });
        let running = Arc::clone(&self.running);
        tasks.spawn(async move {
            if let Err(e) = finished.await
                && e.is_panic()
            {
                tracing::error!(error = %e, "the YouTube sign-in crashed");
                // The next login must not get the address of a browser that is gone.
                running.lock().await.take_if(|r| r.url == url);
            }
        });
    }

    /// Waits for the `end` of the browser, saves the session, if there is one, and tells the
    /// waiting rooms how the sign-in ended.
    async fn finish(
        &self,
        end: impl Future<Output = Result<Option<SignedIn>, SignInError>>,
        chat: &dyn Chat,
    ) {
        let result = end.await;
        let ended = self.running.lock().await.take();
        let (text, retry) = match result {
            Ok(Some(signed_in)) => match self.save(signed_in).await {
                Ok(()) => (
                    "Signed in to YouTube; the session is saved.".to_owned(),
                    false,
                ),
                Err(why) => (
                    format!(
                        "The YouTube sign-in worked, but the session could not be saved: {why}"
                    ),
                    false,
                ),
            },
            Ok(None) if *self.stopping.borrow() => (
                "The YouTube sign-in ended because the bot is stopping.".to_owned(),
                true,
            ),
            Ok(None) => {
                tracing::warn!("the YouTube sign-in timed out");
                let minutes = SIGN_IN_TIMEOUT.as_secs() / 60;
                (
                    format!("The YouTube sign-in timed out after {minutes} minutes."),
                    true,
                )
            }
            Err(e) => {
                tracing::warn!(error = %e, "the YouTube sign-in failed");
                (
                    format!("The YouTube sign-in failed: {}.", browser_failure(&e)),
                    true,
                )
            }
        };
        for (room, prefix) in ended.into_iter().flat_map(|r| r.rooms) {
            let text = if retry {
                format!("{text} Use {prefix}login youtube to try again.")
            } else {
                text.clone()
            };
            chat.notice(&room, Reply::Notice(text)).await;
        }
    }

    /// Writes the cookies and the user agent. The error is safe to show to users.
    async fn save(&self, signed_in: SignedIn) -> Result<(), String> {
        let file = self.cookie_file.clone();
        let count = signed_in.jar.len();
        let saved = tokio::task::spawn_blocking(move || {
            signed_in.jar.save(&file)?;
            if let Err(e) = save_user_agent(&file, &signed_in.user_agent) {
                tracing::warn!(error = %e, "cannot write the user agent of the YouTube session");
            }
            Ok::<_, io::Error>(())
        });
        match saved.await {
            Ok(Ok(())) => {
                tracing::info!(cookies = count, "saved the YouTube session");
                self.session.saved();
                Ok(())
            }
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "cannot write the YouTube cookies");
                // The full text of the error holds the path of the file.
                Err(e.kind().to_string())
            }
            Err(e) => {
                tracing::warn!(error = %e, "the cookie writer failed");
                Err("the cookie writer failed".to_owned())
            }
        }
    }
}

/// Steps and cause of a failed start, safe to show to users.
fn start_failure(error: &anyhow::Error) -> String {
    let mut text = Vec::new();
    for cause in error.chain() {
        if let Some(e) = cause.downcast_ref::<SignInError>() {
            text.push(browser_failure(e));
            break;
        }
        if let Some(e) = cause.downcast_ref::<io::Error>() {
            text.push(e.kind().to_string());
            break;
        }
        text.push(cause.to_string());
    }
    text.join(": ")
}

/// Text of `error` without what can hold a path of the server: the text of an I/O error and the
/// message of the browser.
fn browser_failure(error: &SignInError) -> String {
    match error {
        SignInError::Io(e) | SignInError::Cdp(CdpError::Pipe(e)) => e.kind().to_string(),
        SignInError::Cdp(CdpError::Command { method, .. }) => {
            format!("browser protocol failed: {method}")
        }
        e => e.to_string(),
    }
}

/// Removes what a killed bot left in `dir`; an entry that stays costs a warning.
fn remove_leftovers(dir: &Path) {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) => {
            if e.kind() != io::ErrorKind::NotFound {
                tracing::warn!(error = %e, dir = %dir.display(), "cannot look for old browser profiles");
            }
            return;
        }
    };
    for entry in entries {
        let removed = entry.and_then(|entry| {
            remove_leftover(&entry).map_err(|e| {
                let name = entry.file_name();
                io::Error::new(e.kind(), format!("{}: {e}", name.display()))
            })
        });
        if let Err(e) = removed {
            tracing::warn!(error = %e, "cannot remove what a killed bot left");
        }
    }
}

/// Removes `entry` if tesserula made it for a browser. Symbolic links stay.
fn remove_leftover(entry: &DirEntry) -> io::Result<()> {
    let name = entry.file_name();
    let name = name.to_string_lossy();
    let kind = entry.file_type()?;
    if name.starts_with("profile-") && kind.is_dir() {
        std::fs::remove_dir_all(entry.path())
    } else if name.starts_with("xauth-") && kind.is_file() {
        std::fs::remove_file(entry.path())
    } else {
        Ok(())
    }
}

/// File beside `cookie_file` with the user agent of the browser that signed in.
pub(crate) fn user_agent_file(cookie_file: &Path) -> PathBuf {
    cookie_file.with_file_name("user-agent.txt")
}

/// Replaces `user-agent.txt` beside `cookie_file` in one rename, with mode 0600.
fn save_user_agent(cookie_file: &Path, user_agent: &str) -> io::Result<()> {
    let tmp = cookie_file.with_file_name("user-agent.txt.tmp");
    match std::fs::remove_file(&tmp) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    write_secret_file(&tmp, user_agent)?;
    std::fs::rename(&tmp, user_agent_file(cookie_file))
}

async fn forward(State(s): State<YoutubeSignIn>, request: Request) -> Response {
    let routes = s.running.lock().await.as_ref().map(|r| r.routes.clone());
    match routes {
        Some(routes) => match routes.oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        },
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use std::future::ready;

    use async_trait::async_trait;
    use axum::body::Body;
    use canens_api::Metrics;
    use canens_audio::{DriverConfig, FfmpegConfig, Timeouts};
    use canens_core::{Actor, Command, Limits, LoginService, RoomRules, UserId};
    use canens_net::NetPolicy;
    use canens_providers::{Registry, ResolveLimits};
    use canens_store::Store;
    use canens_voice::fake::FakeTransport;
    use tesserula::{Jar, SessionState};

    use super::*;
    use crate::config::{PlaybackConfig, load_sources};
    use crate::room::{
        PlaybackSettings, Resume, RoomDeps, RoomMetrics, RoomMsg, RulesWriteError, spawn_room,
    };
    use crate::sources::{RegistrySource, youtube_cookie_file};
    use crate::youtube_session::SessionWatcher;
    use crate::youtube_session::tests::Log;

    #[tokio::test]
    async fn page_is_not_found_while_no_sign_in_runs() {
        let sign_in = YoutubeSignIn::new(
            &YoutubeConfig::default(),
            PathBuf::from("/nonexistent/cookies.txt"),
            23648,
        );
        let request = axum::http::Request::builder()
            .uri("/youtube/0123/")
            .body(Body::empty())
            .unwrap();
        let response = sign_in.router().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn page_gets_only_its_own_path_parameter() {
        let sign_in = YoutubeSignIn::new(
            &YoutubeConfig::default(),
            PathBuf::from("/nonexistent/cookies.txt"),
            23648,
        );
        let page = Router::new().route(
            "/{token}/",
            axum::routing::get(
                |axum::extract::Path(token): axum::extract::Path<String>| async move { token },
            ),
        );
        *sign_in.running.lock().await = Some(Running {
            url: String::new(),
            routes: page,
            rooms: HashMap::new(),
        });
        let request = axum::http::Request::builder()
            .uri("/youtube/0123/")
            .body(Body::empty())
            .unwrap();
        let response = sign_in.router().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 64)
            .await
            .unwrap();
        assert_eq!(&body[..], b"0123");
    }

    const PAGE: &str = "http://127.0.0.1:23648/youtube/3f9c0123/";

    /// Records the notices of every room and the replies to commands.
    #[derive(Debug, Default)]
    struct RecordingChat {
        notices: std::sync::Mutex<Vec<(RoomKey, String)>>,
        replies: std::sync::Mutex<Vec<Reply>>,
    }

    impl RecordingChat {
        fn notices(&self) -> Vec<(RoomKey, String)> {
            let mut notices = self.notices.lock().unwrap().clone();
            notices.sort();
            notices
        }

        /// The text of the only notice.
        fn text(&self) -> String {
            let notices = self.notices();
            assert_eq!(notices.len(), 1, "{notices:?}");
            notices[0].1.clone()
        }
    }

    #[async_trait]
    impl Chat for RecordingChat {
        async fn reply(&self, _room: &RoomKey, _to_event: &str, reply: Reply) -> Option<String> {
            self.replies.lock().unwrap().push(reply);
            None
        }

        async fn edit(&self, _room: &RoomKey, event: &str, reply: Reply) {
            panic!("unexpected edit of {event} into {reply:?}");
        }

        async fn notice(&self, room: &RoomKey, reply: Reply) {
            let Reply::Notice(text) = reply else {
                panic!("unexpected notice {reply:?}");
            };
            self.notices.lock().unwrap().push((room.clone(), text));
        }

        async fn react(&self, _room: &RoomKey, event: &str, key: &str) -> Option<String> {
            panic!("unexpected reaction {key} on {event}");
        }

        async fn redact(&self, _room: &RoomKey, event: &str) {
            panic!("unexpected redaction of {event}");
        }

        async fn is_private(&self, _room: &RoomKey) -> bool {
            true
        }

        async fn set_rules(
            &self,
            _room: &RoomKey,
            _rules: &RoomRules,
        ) -> Result<(), RulesWriteError> {
            Ok(())
        }
    }

    fn room(name: &str) -> RoomKey {
        RoomKey::parse(&format!("!{name}:example.org")).unwrap()
    }

    /// Sign-in with a running browser and no waiting room.
    async fn running(cookie_file: PathBuf) -> (YoutubeSignIn, Arc<RecordingChat>) {
        let sign_in = YoutubeSignIn::new(&YoutubeConfig::default(), cookie_file, 23648);
        *sign_in.running.lock().await = Some(Running {
            url: PAGE.to_owned(),
            routes: Router::new(),
            rooms: HashMap::new(),
        });
        (sign_in, Arc::default())
    }

    async fn ask(sign_in: &YoutubeSignIn, chat: &Arc<RecordingChat>, name: &str) {
        ask_with(sign_in, chat, name, "!").await;
    }

    async fn ask_with(
        sign_in: &YoutubeSignIn,
        chat: &Arc<RecordingChat>,
        name: &str,
        prefix: &str,
    ) {
        let chat = Arc::clone(chat) as Arc<dyn Chat>;
        assert_eq!(
            sign_in
                .start(room(name), prefix.to_owned(), chat)
                .await
                .unwrap(),
            PAGE
        );
    }

    fn signed_in() -> SignedIn {
        let line = ".youtube.com\tTRUE\t/\tTRUE\t1900000000\t__Secure-3PSID\tcookie-value\n";
        SignedIn {
            jar: Jar::parse(line),
            user_agent: "Mozilla/5.0 (X11; Linux x86_64) Chrome/140.0.0.0".to_owned(),
        }
    }

    fn mode(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[tokio::test]
    async fn saved_session_is_told_after_both_files_are_written() {
        let dir = tempfile::tempdir().unwrap();
        let cookies = dir.path().join("cookies.txt");
        let user_agent = dir.path().join("user-agent.txt");
        std::fs::write(&user_agent, "old").unwrap();
        let (sign_in, chat) = running(cookies.clone()).await;
        ask(&sign_in, &chat, "admin").await;

        sign_in.finish(ready(Ok(Some(signed_in()))), &*chat).await;

        assert_eq!(
            chat.notices(),
            [(
                room("admin"),
                "Signed in to YouTube; the session is saved.".to_owned()
            )]
        );
        assert_eq!(Jar::load(&cookies).unwrap(), signed_in().jar);
        assert_eq!(
            std::fs::read_to_string(&user_agent).unwrap(),
            signed_in().user_agent
        );
        assert_eq!((mode(&cookies), mode(&user_agent)), (0o600, 0o600));
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
        assert!(sign_in.running.lock().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_saved_session_is_checked_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let configured = ".youtube.com\tTRUE\t/\tTRUE\t0\t__Secure-3PSID\tconfigured\n";
        let env = [
            ("CANENS_PATHS__DATA", dir.path().to_str().unwrap()),
            ("CANENS_YOUTUBE__COOKIES", configured),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .into();
        let cfg = load_sources(Some(Path::new("/nonexistent/canens.toml")), &env).unwrap();
        let (sign_in, chat) = running(youtube_cookie_file(&cfg)).await;
        let metrics = Metrics::new("1.2.3");
        let _watcher = SessionWatcher::start_with(
            cfg,
            metrics.clone(),
            sign_in.session_signal(),
            |jar, user_agent| async move {
                let saved = (signed_in().jar, signed_in().user_agent);
                anyhow::Ok(if (jar, user_agent) == saved {
                    SessionState::Alive
                } else {
                    SessionState::SignedOut
                })
            },
            Vec::new(),
            |_, _, _| async { Ok(()) },
        );
        // Checks of the configured cookies and of the saved session.
        let checks = async || {
            tokio::time::sleep(Duration::from_secs(1)).await;
            ["signed_out", "alive"].map(|result| metrics.youtube_session_checks(result).get())
        };
        assert_eq!(checks().await, [1, 0]);

        sign_in.finish(ready(Ok(None)), &*chat).await;
        assert_eq!(checks().await, [1, 0], "check after a timeout");

        // The directory of the cookie file is missing.
        sign_in.finish(ready(Ok(Some(signed_in()))), &*chat).await;
        assert_eq!(checks().await, [1, 0], "check after a failed write");

        std::fs::create_dir(dir.path().join("youtube")).unwrap();
        sign_in.finish(ready(Ok(Some(signed_in()))), &*chat).await;
        assert_eq!(checks().await, [1, 1]);
        assert_eq!(metrics.youtube_signed_in().get(), 1);
    }

    #[tokio::test]
    async fn timeout_and_browser_errors_are_told() {
        let dir = tempfile::tempdir().unwrap();
        for (result, text) in [
            (
                Ok(None),
                "The YouTube sign-in timed out after 15 minutes. Use !login youtube to try again.",
            ),
            (
                Err(SignInError::Exited),
                "The YouTube sign-in failed: the browser exited during the sign-in. \
                 Use !login youtube to try again.",
            ),
        ] {
            let (sign_in, chat) = running(dir.path().join("cookies.txt")).await;
            ask(&sign_in, &chat, "admin").await;
            sign_in.finish(ready(result), &*chat).await;
            assert_eq!(chat.text(), text);
            assert!(sign_in.running.lock().await.is_none());
        }
    }

    #[tokio::test]
    async fn unsaved_session_is_told_without_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let (sign_in, chat) = running(dir.path().join("missing/cookies.txt")).await;
        ask(&sign_in, &chat, "admin").await;

        sign_in.finish(ready(Ok(Some(signed_in()))), &*chat).await;

        assert_eq!(
            chat.text(),
            "The YouTube sign-in worked, but the session could not be saved: entity not found"
        );
        assert!(sign_in.running.lock().await.is_none());
    }

    #[tokio::test]
    async fn unsaved_cookies_keep_the_old_user_agent() {
        let dir = tempfile::tempdir().unwrap();
        let cookies = dir.path().join("cookies.txt");
        let user_agent = dir.path().join("user-agent.txt");
        // Files cannot replace a directory.
        std::fs::create_dir(&cookies).unwrap();
        std::fs::write(&user_agent, "old").unwrap();
        let (sign_in, chat) = running(cookies).await;
        ask(&sign_in, &chat, "admin").await;

        sign_in.finish(ready(Ok(Some(signed_in()))), &*chat).await;

        let text = chat.text();
        assert!(text.contains("could not be saved"), "{text}");
        assert_eq!(std::fs::read_to_string(&user_agent).unwrap(), "old");
    }

    #[tokio::test]
    async fn leftover_temporary_file_is_replaced() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("user-agent.txt.tmp"), "half").unwrap();
        let (sign_in, chat) = running(dir.path().join("cookies.txt")).await;
        ask(&sign_in, &chat, "admin").await;

        sign_in.finish(ready(Ok(Some(signed_in()))), &*chat).await;

        assert_eq!(
            std::fs::read_to_string(dir.path().join("user-agent.txt")).ok(),
            Some(signed_in().user_agent)
        );
    }

    #[tokio::test]
    async fn unwritable_user_agent_keeps_the_session() {
        let dir = tempfile::tempdir().unwrap();
        let cookies = dir.path().join("cookies.txt");
        // Files cannot replace a directory.
        std::fs::create_dir(dir.path().join("user-agent.txt")).unwrap();
        let (sign_in, chat) = running(cookies.clone()).await;
        ask(&sign_in, &chat, "admin").await;

        sign_in.finish(ready(Ok(Some(signed_in()))), &*chat).await;

        assert_eq!(chat.text(), "Signed in to YouTube; the session is saved.");
        assert_eq!(Jar::load(&cookies).unwrap(), signed_in().jar);
    }

    #[tokio::test]
    async fn every_waiting_room_is_told_once_with_its_prefix() {
        let (sign_in, chat) = running(PathBuf::from("/nonexistent/cookies.txt")).await;
        ask(&sign_in, &chat, "a").await;
        let end = async {
            // The browser still runs, so these rooms join its sign-in.
            ask_with(&sign_in, &chat, "b", "?").await;
            ask_with(&sign_in, &chat, "a", "%").await;
            Ok(None)
        };
        sign_in.finish(end, &*chat).await;
        let text = |prefix| {
            format!(
                "The YouTube sign-in timed out after 15 minutes. \
                 Use {prefix}login youtube to try again."
            )
        };
        assert_eq!(
            chat.notices(),
            [(room("a"), text("%")), (room("b"), text("?"))]
        );
    }

    #[tokio::test]
    async fn failed_start_leaves_no_room_waiting() {
        let dir = tempfile::tempdir().unwrap();
        // Directories cannot be created under a file, so the start stops before Chromium.
        let file = dir.path().join("file");
        std::fs::write(&file, "").unwrap();
        let sign_in = YoutubeSignIn::new(
            &YoutubeConfig::default(),
            file.join("youtube/cookies.txt"),
            23648,
        );
        let chat = Arc::new(RecordingChat::default());
        let started = sign_in
            .start(
                room("admin"),
                "!".to_owned(),
                Arc::clone(&chat) as Arc<dyn Chat>,
            )
            .await;
        assert!(started.is_err());
        assert!(sign_in.running.lock().await.is_none());
        sign_in.finish(ready(Ok(None)), &*chat).await;
        assert_eq!(chat.notices(), []);
    }

    #[tokio::test]
    async fn login_command_registers_its_room() {
        let (sign_in, chat) = running(PathBuf::from("/nonexistent/cookies.txt")).await;
        let registry = Arc::new(Registry::new(Vec::new()));
        let limits = Limits::default();
        let playback = PlaybackConfig::default();
        let deps = RoomDeps {
            chat: Arc::clone(&chat) as Arc<dyn Chat>,
            voice: Arc::new(FakeTransport::default()),
            registry: Arc::clone(&registry),
            source: Arc::new(RegistrySource(registry)),
            store: Store::open_in_memory().await.unwrap(),
            driver: DriverConfig::new(FfmpegConfig {
                program: PathBuf::from("/nonexistent/ffmpeg"),
                timeouts: Timeouts {
                    first_byte: Duration::from_secs(10),
                    stall: Duration::from_secs(10),
                    kill_grace: Duration::from_secs(1),
                },
                net: NetPolicy::default(),
            }),
            resolve: ResolveLimits {
                max_tracks: limits.max_from_playlist,
                max_track_duration: limits.max_track_duration,
            },
            limits,
            playback: PlaybackSettings {
                prefix: playback.prefix,
                default_volume: playback.default_volume,
                alone_timeout: playback.alone_timeout,
                idle_timeout: playback.idle_timeout,
                max_active_calls: playback.max_active_calls,
            },
            calls: Arc::new(tokio::sync::Semaphore::new(1)),
            metrics: RoomMetrics::detached(),
            youtube: Some(sign_in.clone()),
        };
        let (handle, task) = spawn_room(room("admin"), None, deps, Resume::No);
        for (event_id, command) in [
            (
                "e1",
                Command::Settings(Some("prefix".to_owned()), Some("?".to_owned())),
            ),
            ("e2", Command::Login(Some(LoginService::Youtube))),
            ("e3", Command::Volume(None)),
        ] {
            let message = RoomMsg::Command {
                event_id: event_id.to_owned(),
                actor: Actor {
                    user: UserId::parse("@admin:example.org").unwrap(),
                    power_level: 0,
                    is_bot_admin: true,
                },
                rules: RoomRules::default(),
                command,
                private: true,
                received: tokio::time::Instant::now(),
            };
            handle.tx.send(message).await.unwrap();
        }
        handle.tx.send(RoomMsg::Shutdown).await.unwrap();
        task.await.unwrap();
        // The actor answered every command while the browser was still running.
        assert_eq!(
            *chat.replies.lock().unwrap(),
            [
                Reply::Done,
                Reply::SignIn {
                    service: "YouTube".to_owned(),
                    url: PAGE.to_owned(),
                },
                Reply::Volume(100),
            ]
        );
        assert_eq!(chat.notices(), []);

        sign_in.finish(ready(Ok(None)), &*chat).await;
        let notices = chat.notices();
        assert_eq!(notices.len(), 1, "{notices:?}");
        assert_eq!(notices[0].0, room("admin"));
        let text = &notices[0].1;
        assert!(
            text.ends_with(" Use ?login youtube to try again."),
            "{text}"
        );
    }

    const SESSION: &str = r#"{"name":"__Secure-3PSID","value":"v","domain":".youtube.com","path":"/","expires":1900000000,"httpOnly":true,"secure":true,"session":false}"#;
    const STOPPED: &str = "The YouTube sign-in ended because the bot is stopping. \
                           Use !login youtube to try again.";
    /// Longest wait in real time for the fake browser.
    const WAIT: Duration = Duration::from_secs(30);

    /// Sign-in whose browser is `tests/fake-chromium.sh`, started in `dir` with the lines of
    /// `env`; its cookies go to `dir/youtube`.
    fn with_browser(dir: &Path, env: &str) -> YoutubeSignIn {
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fake-chromium.sh");
        let chromium = dir.join("chromium");
        std::os::unix::fs::symlink(script, &chromium).unwrap();
        std::fs::write(dir.join("env"), env).unwrap();
        let youtube = YoutubeConfig {
            chromium,
            ..YoutubeConfig::default()
        };
        YoutubeSignIn::new(&youtube, dir.join("youtube/cookies.txt"), 23648)
    }

    async fn eventually(what: &str, reached: impl Fn() -> bool) {
        let wait = async {
            while !reached() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let ended = tokio::time::timeout(WAIT, wait).await;
        assert!(ended.is_ok(), "{what}");
    }

    /// Starts a sign-in for the room `name` in a task of its own.
    fn log_in(
        sign_in: &YoutubeSignIn,
        chat: &Arc<RecordingChat>,
        name: &str,
    ) -> tokio::task::JoinHandle<Result<String, String>> {
        let (sign_in, chat) = (sign_in.clone(), Arc::clone(chat) as Arc<dyn Chat>);
        let room = room(name);
        tokio::spawn(async move { sign_in.start(room, "!".to_owned(), chat).await })
    }

    /// Starts a sign-in whose browser goes silent, and waits until it did.
    async fn log_in_silent(
        dir: &Path,
    ) -> (YoutubeSignIn, impl Future<Output = Result<String, String>>) {
        let sign_in = with_browser(dir, "FAKE_CHROMIUM_SILENT=Target.getTargets\n");
        let started = log_in(&sign_in, &Arc::default(), "admin");
        eventually("the browser did not start", || {
            dir.join("Target.getTargets").exists()
        })
        .await;
        (sign_in, async { started.await.unwrap() })
    }

    /// Stops `sign_in`. The limit is far below [`SIGN_IN_TIMEOUT`], which also ends a sign-in.
    async fn stop(sign_in: &YoutubeSignIn) {
        let ended = tokio::time::timeout(WAIT, sign_in.stop()).await;
        ended.expect("the stop waits for the sign-in");
    }

    /// Process IDs of the browsers that ran in `dir`.
    fn browsers(dir: &Path) -> Vec<String> {
        let started = std::fs::read_to_string(dir.join("started")).unwrap();
        started.lines().map(str::to_owned).collect()
    }

    async fn browsers_are_gone(dir: &Path) {
        let browsers = browsers(dir);
        eventually("the browser still runs", || {
            browsers
                .iter()
                .all(|pid| !Path::new("/proc").join(pid).exists())
        })
        .await;
    }

    /// Browser profiles beside the cookie file of `dir`.
    fn profiles(dir: &Path) -> Vec<PathBuf> {
        let entries = std::fs::read_dir(dir.join("youtube")).unwrap();
        let paths = entries.map(|entry| entry.unwrap().path());
        paths.filter(|path| path.join("Cookies").exists()).collect()
    }

    #[tokio::test]
    async fn silent_browser_ends_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let (sign_in, started) = log_in_silent(dir.path()).await;

        // The browser says nothing more, so only timers are left to run.
        tokio::time::pause();
        let ended = tokio::time::timeout(Duration::from_secs(90), started).await;
        tokio::time::resume();
        assert_eq!(
            ended
                .expect("the start waits for a silent browser")
                .unwrap_err(),
            "starting Chromium: the browser did not start within 90 seconds"
        );
        browsers_are_gone(dir.path()).await;

        std::fs::write(dir.path().join("env"), "").unwrap();
        let next = log_in(&sign_in, &Arc::default(), "admin");
        let next = tokio::time::timeout(WAIT, next).await;
        next.expect("the next login is held").unwrap().unwrap();
        assert_eq!(browsers(dir.path()).len(), 2);
    }

    #[tokio::test]
    async fn request_during_the_start_does_not_hold_the_server() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let dir = tempfile::tempdir().unwrap();
        let (sign_in, _started) = log_in_silent(dir.path()).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        client
            .write_all(b"GET /youtube/0123/ HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            axum::serve(listener, sign_in.router())
                .with_graceful_shutdown(async { stopped.await.unwrap() })
                .await
        });
        let mut answer = String::new();
        tokio::time::timeout(WAIT, client.read_to_string(&mut answer))
            .await
            .expect("the request waits for the browser")
            .unwrap();
        assert!(answer.starts_with("HTTP/1.1 404 "), "{answer}");
        stop.send(()).unwrap();
        let ended = tokio::time::timeout(WAIT, server).await;
        ended.expect("the server does not stop").unwrap().unwrap();
    }

    #[tokio::test]
    async fn logins_at_the_same_time_share_one_browser() {
        let dir = tempfile::tempdir().unwrap();
        let sign_in = with_browser(dir.path(), "");
        let chat = Arc::default();
        let (a, b) = tokio::join!(log_in(&sign_in, &chat, "a"), log_in(&sign_in, &chat, "b"));
        assert_eq!(a.unwrap().unwrap(), b.unwrap().unwrap());
        assert_eq!(browsers(dir.path()).len(), 1);

        stop(&sign_in).await;
        let stopped = STOPPED.to_owned();
        assert_eq!(
            chat.notices(),
            [(room("a"), stopped.clone()), (room("b"), stopped)]
        );
    }

    #[tokio::test]
    async fn stop_while_the_browser_closes_saves_the_session() {
        let dir = tempfile::tempdir().unwrap();
        let sign_in = with_browser(dir.path(), &format!("FAKE_CHROMIUM_COOKIES='{SESSION}'\n"));
        let chat = Arc::default();
        log_in(&sign_in, &chat, "admin").await.unwrap().unwrap();
        // Skips the waits before the browser is told to close, and lets it answer in between.
        for _ in 0..60 {
            if dir.path().join("Browser.close").exists() {
                break;
            }
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::time::resume();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(dir.path().join("Browser.close").exists());
        assert_eq!(chat.notices(), []);

        stop(&sign_in).await;

        assert_eq!(chat.text(), "Signed in to YouTube; the session is saved.");
        assert!(
            Jar::load(&dir.path().join("youtube/cookies.txt"))
                .unwrap()
                .has_session()
        );
        browsers_are_gone(dir.path()).await;
    }

    #[tokio::test]
    async fn stop_ends_a_waiting_sign_in_and_refuses_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let sign_in = with_browser(dir.path(), "");
        let chat = Arc::default();
        log_in(&sign_in, &chat, "admin").await.unwrap().unwrap();

        stop(&sign_in).await;

        assert_eq!(chat.text(), STOPPED);
        assert_eq!(profiles(dir.path()), [] as [PathBuf; 0]);
        browsers_are_gone(dir.path()).await;
        let next = log_in(&sign_in, &chat, "admin").await.unwrap();
        assert_eq!(next.unwrap_err(), "the bot is stopping");
        assert_eq!(browsers(dir.path()).len(), 1);
    }

    #[tokio::test]
    async fn login_during_the_stop_does_not_join_the_sign_in() {
        let (sign_in, chat) = running(PathBuf::from("/nonexistent/cookies.txt")).await;
        stop(&sign_in).await;
        let next = log_in(&sign_in, &chat, "admin").await.unwrap();
        assert_eq!(next.unwrap_err(), "the bot is stopping");
    }

    #[tokio::test]
    async fn stop_ends_a_start() {
        let dir = tempfile::tempdir().unwrap();
        let (sign_in, started) = log_in_silent(dir.path()).await;

        let stopped = async { tokio::join!(sign_in.stop(), started) };
        let ended = tokio::time::timeout(WAIT, stopped).await;

        let ((), started) = ended.expect("the start goes on");
        assert_eq!(started.unwrap_err(), "the bot is stopping");
        browsers_are_gone(dir.path()).await;
    }

    #[tokio::test]
    async fn crash_is_logged_and_frees_the_sign_in() {
        let (log, _guard) = Log::capture();
        let (sign_in, chat) = running(PathBuf::from("/nonexistent/cookies.txt")).await;
        let mut tasks = sign_in.tasks.lock().await;
        sign_in.watch_end(&mut tasks, PAGE.to_owned(), async { panic!("boom") }, chat);
        drop(tasks);

        stop(&sign_in).await;

        let lines = log.take();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with("ERROR the YouTube sign-in crashed"),
            "{lines:?}"
        );
        assert!(sign_in.running.lock().await.is_none());
    }

    #[tokio::test]
    async fn leftovers_of_a_killed_bot_are_removed() {
        let dir = tempfile::tempdir().unwrap();
        let youtube = dir.path().join("youtube");
        let elsewhere = dir.path().join("elsewhere");
        for profile in [youtube.join("profile-old"), elsewhere.clone()] {
            std::fs::create_dir_all(&profile).unwrap();
            std::fs::write(profile.join("Cookies"), "session").unwrap();
        }
        for file in ["xauth-old", "cookies.txt", "profile-notes.txt"] {
            std::fs::write(youtube.join(file), "").unwrap();
        }
        std::fs::create_dir(youtube.join("backup")).unwrap();
        for (link, target) in [
            ("profile-link", elsewhere.clone()),
            ("xauth-link", elsewhere.join("Cookies")),
        ] {
            std::os::unix::fs::symlink(target, youtube.join(link)).unwrap();
        }
        let sign_in = with_browser(dir.path(), "");

        log_in(&sign_in, &Arc::default(), "admin")
            .await
            .unwrap()
            .unwrap();

        for gone in ["profile-old", "xauth-old"] {
            assert!(!youtube.join(gone).exists(), "{gone} is left");
        }
        for kept in [
            "cookies.txt",
            "profile-notes.txt",
            "backup",
            "profile-link/Cookies",
            "xauth-link",
        ] {
            assert!(youtube.join(kept).exists(), "{kept} is gone");
        }
        // The browser that runs has a name that the next start of the bot removes.
        let mut running = profiles(dir.path());
        running.retain(|path| !path.is_symlink());
        assert_eq!(running.len(), 1, "{running:?}");
        let name = running[0].file_name().unwrap().to_str().unwrap();
        assert!(name.starts_with("profile-"), "{name}");
    }

    #[tokio::test]
    async fn leftover_that_stays_does_not_keep_the_others() {
        use std::os::unix::fs::PermissionsExt as _;

        let (log, _guard) = Log::capture();
        let dir = tempfile::tempdir().unwrap();
        let youtube = dir.path().join("youtube");
        let locked = youtube.join("profile-locked");
        // The order of a directory is unknown, so entries come before and after the locked one.
        for n in 0..12 {
            std::fs::create_dir_all(youtube.join(format!("profile-{n}"))).unwrap();
            if n == 6 {
                std::fs::create_dir(&locked).unwrap();
                std::fs::write(locked.join("Cookies"), "session").unwrap();
            }
        }
        let mode = |mode| {
            std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        mode(0o500);
        if std::fs::write(locked.join("probe"), "").is_ok() {
            // Running with privileges that ignore file modes (root).
            return;
        }

        remove_leftovers(&youtube);

        assert_eq!(profiles(dir.path()), [locked.as_path()]);
        assert_eq!(std::fs::read_dir(youtube).unwrap().count(), 1);
        let lines = log.take();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with("WARN cannot remove what a killed bot left"),
            "{lines:?}"
        );
        assert!(lines[0].contains("profile-locked"), "{lines:?}");
        let sign_in = with_browser(dir.path(), "");
        let started = log_in(&sign_in, &Arc::default(), "admin").await.unwrap();
        mode(0o700);
        started.unwrap();
    }

    #[tokio::test]
    async fn failed_start_is_logged_with_its_chain() {
        let (log, _guard) = Log::capture();
        let dir = tempfile::tempdir().unwrap();
        let youtube = YoutubeConfig {
            chromium: dir.path().join("missing"),
            ..YoutubeConfig::default()
        };
        let sign_in = YoutubeSignIn::new(&youtube, dir.path().join("cookies.txt"), 23648);
        let started = log_in(&sign_in, &Arc::default(), "admin").await.unwrap();
        assert_eq!(started.unwrap_err(), "starting Chromium: entity not found");
        let lines = log.take();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with("WARN cannot start the YouTube sign-in"),
            "{lines:?}"
        );
        assert!(
            lines[0]
                .contains("starting Chromium: cannot start the browser: No such file or directory"),
            "{lines:?}"
        );
    }

    #[tokio::test]
    async fn browser_errors_are_told_without_a_path() {
        let path = "/data/youtube/profile-1";
        let io = || io::Error::new(io::ErrorKind::BrokenPipe, path);
        for (error, text) in [
            (SignInError::Io(io()), "broken pipe"),
            (SignInError::Cdp(CdpError::Pipe(io())), "broken pipe"),
            (
                SignInError::Cdp(CdpError::Command {
                    method: "Storage.getCookies".to_owned(),
                    message: format!("cannot read {path}"),
                }),
                "browser protocol failed: Storage.getCookies",
            ),
        ] {
            let (sign_in, chat) = running(PathBuf::from("/nonexistent/cookies.txt")).await;
            ask(&sign_in, &chat, "admin").await;
            sign_in.finish(ready(Err(error)), &*chat).await;
            assert_eq!(
                chat.text(),
                format!("The YouTube sign-in failed: {text}. Use !login youtube to try again.")
            );
        }
    }
}
