// SPDX-License-Identifier: AGPL-3.0-or-later

//! `YouTube` sign-in through the HTTP server of the bot: a Chromium window shown on a page
//! under `/youtube/`, whose cookies go to the file the `YouTube` provider reads.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::Router;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use canens_core::{Reply, RoomKey};
use canens_matrix::write_secret_file;
use tesserula::browser::SignInError;
use tesserula::{SignIn, SignInConfig, SignInPage, SignedIn};
use tokio::sync::Mutex;
use tower::ServiceExt;

use crate::config::YoutubeConfig;
use crate::room::Chat;
use crate::youtube_session::SessionSignal;

const PREFIX: &str = "/youtube";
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
    running: Arc<Mutex<Option<Running>>>,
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
    /// command with the `prefix` of that room.
    pub async fn start(
        &self,
        room: RoomKey,
        prefix: String,
        chat: Arc<dyn Chat>,
    ) -> Result<String> {
        let mut running = self.running.lock().await;
        let current = match running.as_mut() {
            Some(current) => current,
            None => running.insert(self.open(chat).await?),
        };
        current.rooms.insert(room, prefix);
        Ok(current.url.clone())
    }

    async fn open(&self, chat: Arc<dyn Chat>) -> Result<Running> {
        let dir = self
            .cookie_file
            .parent()
            .context("the cookie file has no parent directory")?;
        tokio::fs::create_dir_all(dir)
            .await
            .with_context(|| format!("creating {}", dir.display()))?;
        let mut config = SignInConfig::new(&self.chromium, dir);
        config.sandbox = self.sandbox;
        let sign_in = SignIn::start(config).await.context("starting Chromium")?;
        let page = SignInPage::new()?;
        let running = Running {
            url: format!("{}{PREFIX}{}", self.base, page.path()),
            routes: page.router(&sign_in),
            rooms: HashMap::new(),
        };
        let this = self.clone();
        tokio::spawn(async move {
            let end = sign_in.finish_until(tokio::time::sleep(SIGN_IN_TIMEOUT));
            this.finish(end, &*chat).await;
        });
        Ok(running)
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
                (format!("The YouTube sign-in failed: {e}."), true)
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
        async fn reply(&self, _room: &RoomKey, _to_event: &str, reply: Reply) {
            self.replies.lock().unwrap().push(reply);
        }

        async fn notice(&self, room: &RoomKey, reply: Reply) {
            let Reply::Notice(text) = reply else {
                panic!("unexpected notice {reply:?}");
            };
            self.notices.lock().unwrap().push((room.clone(), text));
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
}
