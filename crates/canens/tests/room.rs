// SPDX-License-Identifier: AGPL-3.0-or-later

//! Room actors driven through their message channel, with a recording chat,
//! a fake voice transport, a test provider and a local audio server.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use canens::config::YoutubeConfig;
use canens::room::{
    Chat, NOTHING_PLAYABLE, PlaybackSettings, Resume, RoomDeps, RoomDepsFactory, RoomHandle,
    RoomMetrics, RoomMsg, Router, RulesWriteError, SAVE_EVERY, spawn_room,
};
use canens::youtube::YoutubeSignIn;
use canens_audio::{AudioSink, DriverConfig, FfmpegConfig, StreamSource, Timeouts};
use canens_core::stream::{StreamInput, StreamSpec};
use canens_core::{
    Actor, Command, DropReason, Limits, LoginService, PERMS_EVENT_TYPE, Repeat, Reply, RoomKey,
    RoomRules, SeekTo, Source, TrackRef, UserId,
};
use canens_providers::{
    Item, Provider, ProviderError, ProviderHealth, Registry, ResolveLimits, Resolved,
};
use canens_store::Store;
use canens_voice::fake::{FakeControl, FakeTransport};
use canens_voice::{VoiceError, VoiceEvent, VoiceSession, VoiceTransport};
use tokio::sync::{broadcast, watch};
use url::Url;

/// Longest wait for anything a test expects.
const WAIT: Duration = Duration::from_secs(20);
/// Host of the links the test provider understands.
const HOST: &str = "tracks.test";

fn link(path: &str) -> String {
    format!("http://{HOST}{path}")
}

/// A track named `live...` is a live stream.
fn track(name: &str) -> TrackRef {
    TrackRef {
        source: Source::Http,
        locator: name.to_owned(),
        title: Some(name.to_owned()),
        artist: None,
        duration: Some(Duration::from_secs(180)),
        is_live: name.starts_with("live"),
        original_url: Some(link(&format!("/t/{name}"))),
    }
}

/// Resolves `/t/<name>` to one track, `/slow/<name>` to one track once the
/// gate opens, `/empty` to nothing and `/unresolved` to metadata only.
/// `/never/<name>` stays unanswered.
#[derive(Debug)]
struct TestProvider {
    gate: watch::Receiver<bool>,
}

#[async_trait]
impl Provider for TestProvider {
    fn id(&self) -> &'static str {
        "http"
    }

    fn matches(&self, input: &Url) -> bool {
        input.host_str() == Some(HOST)
    }

    async fn resolve(
        &self,
        input: &Url,
        _limits: &ResolveLimits,
    ) -> Result<Resolved, ProviderError> {
        let path = input.path();
        let items = if let Some(name) = path.strip_prefix("/t/") {
            vec![Item::Ready(track(name))]
        } else if let Some(name) = path.strip_prefix("/slow/") {
            let mut gate = self.gate.clone();
            gate.wait_for(|open| *open).await.unwrap();
            vec![Item::Ready(track(name))]
        } else if path.starts_with("/never/") {
            std::future::pending().await
        } else if path == "/unresolved" {
            vec![Item::Unresolved {
                title: "somewhere".to_owned(),
                artist: None,
                duration: None,
            }]
        } else {
            Vec::new()
        };
        let title = (path == "/list").then(|| "mix\u{202e}\nlist".to_owned());
        let items = if path == "/list" {
            vec![Item::Ready(track("l1"))]
        } else {
            items
        };
        Ok(Resolved {
            title,
            items,
            skipped_too_long: 0,
            truncated: 0,
        })
    }

    async fn stream(&self, _track: &TrackRef) -> Result<StreamSpec, ProviderError> {
        Err(ProviderError::Unsupported)
    }

    async fn health(&self) -> ProviderHealth {
        ProviderHealth::Healthy
    }
}

/// Plays every track from the local server's endless stream, a track named
/// `...short` from the one that ends and `...long` from the one with more audio.
/// A track named `late...` loads once the gate opens. No track opens while
/// `broken` is set.
#[derive(Debug)]
struct TestSource {
    server: support::TestServer,
    gate: watch::Receiver<bool>,
    broken: Arc<AtomicBool>,
}

#[async_trait]
impl StreamSource for TestSource {
    async fn stream(&self, track: &TrackRef) -> Result<StreamSpec, String> {
        if self.broken.load(Ordering::SeqCst) {
            return Err("test fault".to_owned());
        }
        if track.locator.starts_with("late") {
            let mut gate = self.gate.clone();
            gate.wait_for(|open| *open).await.unwrap();
        }
        let path = if track.locator.ends_with("short") {
            "/tone.wav"
        } else if track.locator.ends_with("long") {
            "/long"
        } else {
            "/endless"
        };
        Ok(StreamSpec {
            input: StreamInput::Fetched {
                url: self.server.url(path),
                icy: false,
            },
            live: track.is_live,
            seekable: !track.is_live,
        })
    }
}

/// Never answers, so a track stays loading and no audio pipeline runs.
#[derive(Debug)]
struct HangSource;

#[async_trait]
impl StreamSource for HangSource {
    async fn stream(&self, _track: &TrackRef) -> Result<StreamSpec, String> {
        std::future::pending().await
    }
}

/// Something the actor said.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Said {
    Reply(String, Reply),
    /// New text of an earlier message.
    Edit(String, Reply),
    Notice(Reply),
    Rules(RoomRules),
}

/// Records everything the actor says.
#[derive(Debug, Default)]
struct RecordingChat {
    log: Mutex<Vec<Said>>,
    /// Number of replies so far; each one gets the next number as its ID.
    replies: AtomicUsize,
    forbid_rules: AtomicBool,
    /// Whether somebody else can read the room by now.
    shared: AtomicBool,
    /// While set, replies to events named `hold...` do not return.
    hold: AtomicBool,
}

impl RecordingChat {
    fn log(&self) -> Vec<Said> {
        self.log.lock().unwrap().clone()
    }

    async fn wait_for<T>(&self, mut find: impl FnMut(&[Said]) -> Option<T>) -> T {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            if let Some(found) = find(&self.log()) {
                return found;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out; chat log: {:#?}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The reply to `event`, once it arrives.
    async fn reply_to(&self, event: &str) -> Reply {
        self.wait_for(|log| {
            log.iter().find_map(|s| match s {
                Said::Reply(to, r) if to == event => Some(r.clone()),
                _ => None,
            })
        })
        .await
    }

    fn has_reply(&self, event: &str) -> bool {
        self.log()
            .iter()
            .any(|s| matches!(s, Said::Reply(to, _) if to == event))
    }

    /// Titles of the tracks announced so far.
    fn announced(&self) -> Vec<String> {
        self.log()
            .into_iter()
            .filter_map(|s| match s {
                Said::Notice(Reply::Started(track)) => Some(track.title),
                _ => None,
            })
            .collect()
    }

    /// Waits for the announcement of the track titled `title`.
    async fn now_playing(&self, title: &str) {
        self.wait_for(|log| {
            log.iter().find_map(|s| match s {
                Said::Notice(Reply::Started(track)) if track.title == title => Some(()),
                _ => None,
            })
        })
        .await;
    }

    /// Waits until the bot says that the queue is finished.
    async fn finished(&self) {
        self.wait_for(|log| {
            log.iter().find_map(|s| match s {
                Said::Notice(Reply::Notice(text)) if text == "The queue is finished." => Some(()),
                _ => None,
            })
        })
        .await;
    }

    fn last_rules(&self) -> RoomRules {
        self.log()
            .iter()
            .rev()
            .find_map(|s| match s {
                Said::Rules(r) => Some(r.clone()),
                _ => None,
            })
            .expect("no rules were written")
    }
}

#[async_trait]
impl Chat for RecordingChat {
    async fn reply(&self, _room: &RoomKey, to_event: &str, reply: Reply) -> Option<String> {
        // Test fault: a reply to an event named `panic...` crashes the actor.
        assert!(!to_event.starts_with("panic"), "test fault");
        while to_event.starts_with("hold") && self.hold.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.log
            .lock()
            .unwrap()
            .push(Said::Reply(to_event.to_owned(), reply));
        let n = self.replies.fetch_add(1, Ordering::SeqCst) + 1;
        Some(format!("$reply{n}"))
    }

    async fn edit(&self, _room: &RoomKey, event: &str, reply: Reply) {
        self.log
            .lock()
            .unwrap()
            .push(Said::Edit(event.to_owned(), reply));
    }

    async fn notice(&self, _room: &RoomKey, reply: Reply) {
        self.log.lock().unwrap().push(Said::Notice(reply));
    }

    async fn is_private(&self, _room: &RoomKey) -> bool {
        !self.shared.load(Ordering::SeqCst)
    }

    async fn set_rules(&self, _room: &RoomKey, rules: &RoomRules) -> Result<(), RulesWriteError> {
        if self.forbid_rules.load(Ordering::SeqCst) {
            return Err(RulesWriteError::Forbidden);
        }
        self.log.lock().unwrap().push(Said::Rules(rules.clone()));
        Ok(())
    }
}

/// The fake transport, counting joins and leaves.
#[derive(Debug, Default)]
struct CountingTransport {
    inner: FakeTransport,
    joins: AtomicUsize,
    leaves: Arc<AtomicUsize>,
}

struct CountingSession {
    inner: Box<dyn VoiceSession>,
    leaves: Arc<AtomicUsize>,
}

#[async_trait]
impl VoiceTransport for CountingTransport {
    async fn join(&self, room: &RoomKey) -> Result<Box<dyn VoiceSession>, VoiceError> {
        let inner = self.inner.join(room).await?;
        self.joins.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(CountingSession {
            inner,
            leaves: Arc::clone(&self.leaves),
        }))
    }

    async fn members_in_call(&self, room: &RoomKey) -> Option<usize> {
        self.inner.members_in_call(room).await
    }
}

#[async_trait]
impl VoiceSession for CountingSession {
    fn audio_sink(&self) -> Box<dyn AudioSink> {
        self.inner.audio_sink()
    }

    fn participants(&self) -> usize {
        self.inner.participants()
    }

    fn events(&self) -> broadcast::Receiver<VoiceEvent> {
        self.inner.events()
    }

    async fn leave(self: Box<Self>) -> Result<(), VoiceError> {
        self.leaves.fetch_add(1, Ordering::SeqCst);
        self.inner.leave().await
    }
}

/// A room actor with its fakes.
struct TestRoom {
    key: RoomKey,
    chat: Arc<RecordingChat>,
    voice: Arc<CountingTransport>,
    store: Store,
    handle: RoomHandle,
    gate: watch::Sender<bool>,
    broken: Arc<AtomicBool>,
}

fn user(name: &str) -> UserId {
    UserId::parse(&format!("@{name}:example.org")).unwrap()
}

fn member(name: &str) -> Actor {
    Actor {
        user: user(name),
        power_level: 0,
        is_bot_admin: false,
    }
}

fn moderator(name: &str) -> Actor {
    Actor {
        power_level: 50,
        ..member(name)
    }
}

fn driver_config() -> DriverConfig {
    DriverConfig::new(FfmpegConfig {
        program: support::ffmpeg(),
        timeouts: Timeouts {
            first_byte: Duration::from_secs(10),
            stall: Duration::from_secs(120),
            kill_grace: Duration::from_secs(1),
        },
        net: support::lax_policy(),
    })
}

impl TestRoom {
    async fn start() -> Self {
        Self::with_limits(Limits::default()).await
    }

    async fn with_limits(limits: Limits) -> Self {
        let calls = Arc::new(tokio::sync::Semaphore::new(8));
        let key = RoomKey::parse("!room:example.org").unwrap();
        Self::build(
            limits,
            key,
            calls,
            Arc::new(CountingTransport::default()),
            false,
        )
        .await
    }

    /// A room that signs in with the browser `chromium`; the session goes to `youtube`.
    async fn with_sign_in(chromium: PathBuf, youtube: &Path) -> Self {
        let config = YoutubeConfig {
            chromium,
            ..YoutubeConfig::default()
        };
        Self::build_with(
            Limits::default(),
            RoomKey::parse("!room:example.org").unwrap(),
            Arc::new(tokio::sync::Semaphore::new(8)),
            Arc::new(CountingTransport::default()),
            true,
            Some(YoutubeSignIn::new(
                &config,
                youtube.join("cookies.txt"),
                23648,
            )),
        )
        .await
    }

    /// A room whose tracks never finish loading (for timer tests that must
    /// not depend on real audio).
    async fn hanging() -> Self {
        let calls = Arc::new(tokio::sync::Semaphore::new(8));
        let key = RoomKey::parse("!room:example.org").unwrap();
        Self::build(
            Limits::default(),
            key,
            calls,
            Arc::new(CountingTransport::default()),
            true,
        )
        .await
    }

    /// Another room that shares this one's call limit and transport.
    async fn neighbour(&self, calls: &Arc<tokio::sync::Semaphore>) -> Self {
        let key = RoomKey::parse("!other:example.org").unwrap();
        Self::build(
            Limits::default(),
            key,
            Arc::clone(calls),
            Arc::clone(&self.voice),
            true,
        )
        .await
    }

    async fn build(
        limits: Limits,
        key: RoomKey,
        calls: Arc<tokio::sync::Semaphore>,
        voice: Arc<CountingTransport>,
        hang: bool,
    ) -> Self {
        Self::build_with(limits, key, calls, voice, hang, None).await
    }

    async fn build_with(
        limits: Limits,
        key: RoomKey,
        calls: Arc<tokio::sync::Semaphore>,
        voice: Arc<CountingTransport>,
        hang: bool,
        youtube: Option<YoutubeSignIn>,
    ) -> Self {
        let server = support::serve().await;
        let (gate, gate_rx) = watch::channel(false);
        let broken = Arc::new(AtomicBool::new(false));
        let chat = Arc::new(RecordingChat::default());
        let store = Store::open_in_memory().await.unwrap();
        let deps = RoomDeps {
            chat: Arc::clone(&chat) as Arc<dyn Chat>,
            voice: Arc::clone(&voice) as Arc<dyn VoiceTransport>,
            registry: Arc::new(Registry::new(vec![Arc::new(TestProvider {
                gate: gate_rx.clone(),
            })])),
            source: if hang {
                Arc::new(HangSource)
            } else {
                Arc::new(TestSource {
                    server,
                    gate: gate_rx,
                    broken: Arc::clone(&broken),
                })
            },
            store: store.clone(),
            driver: driver_config(),
            resolve: ResolveLimits {
                max_tracks: limits.max_from_playlist,
                max_track_duration: limits.max_track_duration,
            },
            limits,
            playback: PlaybackSettings {
                prefix: "!".to_owned(),
                default_volume: 100,
                alone_timeout: Duration::from_secs(120),
                idle_timeout: Duration::from_secs(600),
                // Agrees with the semaphore the room is built with.
                max_active_calls: calls.available_permits(),
            },
            calls,
            metrics: RoomMetrics::detached(),
            youtube,
        };
        let (handle, _task) = spawn_room(key.clone(), None, deps, Resume::No);
        Self {
            key,
            chat,
            voice,
            store,
            handle,
            gate,
            broken,
        }
    }

    async fn send_with(&self, event: &str, actor: &Actor, rules: RoomRules, command: Command) {
        self.handle
            .tx
            .send(RoomMsg::Command {
                event_id: event.to_owned(),
                actor: actor.clone(),
                rules,
                command,
                private: false,
            })
            .await
            .unwrap();
    }

    async fn send(&self, event: &str, actor: &Actor, command: Command) {
        self.send_with(event, actor, RoomRules::default(), command)
            .await;
    }

    /// Sends `!login youtube` as a bot admin in a private room and waits for the reply.
    async fn log_in(&self, event: &str) -> Reply {
        let message = RoomMsg::Command {
            event_id: event.to_owned(),
            actor: Actor {
                is_bot_admin: true,
                ..member("admin")
            },
            rules: RoomRules::default(),
            command: Command::Login(Some(LoginService::Youtube)),
            private: true,
        };
        self.handle.tx.send(message).await.unwrap();
        self.chat.reply_to(event).await
    }

    /// Sends a command with no room rules and waits for its reply.
    async fn ask(&self, event: &str, actor: &Actor, command: Command) -> Reply {
        self.send(event, actor, command).await;
        self.chat.reply_to(event).await
    }

    /// Queues `name` as `actor` and waits until it is added.
    async fn play(&self, event: &str, actor: &Actor, name: &str) {
        let reply = self
            .ask(event, actor, Command::Play(link(&format!("/t/{name}"))))
            .await;
        assert!(matches!(reply, Reply::Added { count: 1, .. }), "{reply:?}");
    }

    /// Waits until the track titled `title` reports a position and returns it.
    /// The room has handled the start of the track by then.
    async fn playing(&self, event: &str, title: &str) -> Duration {
        self.plays_on(event, title, Duration::ZERO).await
    }

    /// Waits until the track titled `title` is past `from`, which its position
    /// never falls behind, and returns the position.
    async fn plays_on(&self, event: &str, title: &str, from: Duration) -> Duration {
        for n in 0..1000 {
            if let Reply::NowPlaying { track, at, .. } = self
                .ask(
                    &format!("{event}-{n}"),
                    &member("observer"),
                    Command::NowPlaying,
                )
                .await
                && track.title == title
            {
                assert!(at >= from, "{title} is at {at:?}, before {from:?}");
                if at > from {
                    return at;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("no position of {title} past {from:?} was reported");
    }

    /// Title and position of the current track, and whether it is paused.
    async fn now(&self, event: &str) -> (String, Duration, bool) {
        match self
            .ask(event, &member("observer"), Command::NowPlaying)
            .await
        {
            Reply::NowPlaying {
                track, at, paused, ..
            } => (track.title, at, paused),
            other => panic!("unexpected reply {other:?}"),
        }
    }

    fn session(&self) -> FakeControl {
        self.voice.inner.session(&self.key).expect("no call joined")
    }

    async fn current_title(&self, event: &str) -> Option<String> {
        match self
            .ask(event, &member("observer"), Command::Queue(None))
            .await
        {
            Reply::Queue(page) => page.current.map(|(t, _)| t.title),
            other => panic!("unexpected reply {other:?}"),
        }
    }
}

fn failed_with(reply: &Reply, needle: &str) -> bool {
    matches!(reply, Reply::Failed(why) if why.contains(needle))
}

#[tokio::test(flavor = "multi_thread")]
async fn play_joins_and_plays() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.play("e1", &alice, "a").await;
    assert_eq!(room.voice.joins.load(Ordering::SeqCst), 1);
    room.playing("p1", "a").await;
    let session = room.session();
    let deadline = tokio::time::Instant::now() + WAIT;
    while session.frames() == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no frames reached the call"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn track_named_by_its_reply_is_not_announced() {
    for command in [Command::Play, Command::PlayNext, Command::PlayNow] {
        let room = TestRoom::start().await;
        let reply = room
            .ask("e1", &moderator("mod"), command(link("/t/a")))
            .await;
        assert!(matches!(reply, Reply::Added { count: 1, .. }), "{reply:?}");
        room.playing("p1", "a").await;
        assert_eq!(room.chat.announced(), [""; 0]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_track_does_not_bring_the_announcement_back() {
    let room = TestRoom::with_limits(Limits {
        max_per_user: Some(1),
        ..Limits::default()
    })
    .await;
    let alice = member("alice");
    room.play("e1", &alice, "late").await;
    let reply = room.ask("e2", &alice, Command::Play(link("/t/b"))).await;
    assert!(matches!(reply, Reply::Added { count: 0, .. }), "{reply:?}");
    room.gate.send_replace(true);
    room.playing("p1", "late").await;
    assert_eq!(room.chat.announced(), [""; 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn playnow_announces_only_the_track_it_put_off() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a").await;
    room.playing("p1", "a").await;
    let reply = room
        .ask("e2", &moderator, Command::PlayNow(link("/t/b")))
        .await;
    assert!(matches!(reply, Reply::Added { count: 1, .. }), "{reply:?}");
    room.playing("p2", "b").await;
    assert_eq!(room.chat.announced(), [""; 0]);
    assert_eq!(
        room.ask("e3", &moderator, Command::Skip(None)).await,
        Reply::Done
    );
    room.chat.now_playing("a").await;
    assert_eq!(room.chat.announced(), ["a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn first_track_of_a_named_playlist_is_announced() {
    let room = TestRoom::start().await;
    room.ask("e1", &member("alice"), Command::Play(link("/list")))
        .await;
    room.chat.now_playing("l1").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn next_track_is_announced_when_the_first_ends() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.play("e1", &alice, "late-short").await;
    room.play("e2", &alice, "b").await;
    room.gate.send_replace(true);
    room.chat.now_playing("b").await;
    assert_eq!(room.chat.announced(), ["b"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn repeat_of_a_track_is_announced() {
    let room = TestRoom::start().await;
    room.play("e1", &member("alice"), "late-short").await;
    let mode = Command::Repeat(Repeat::Track);
    assert_eq!(room.ask("e2", &moderator("mod"), mode).await, Reply::Done);
    room.gate.send_replace(true);
    room.chat.now_playing("late-short").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn track_started_again_after_leaving_is_announced() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "late").await;
    assert_eq!(
        room.ask("e2", &moderator, Command::Leave).await,
        Reply::Done
    );
    room.gate.send_replace(true);
    assert_eq!(room.ask("e3", &moderator, Command::Join).await, Reply::Done);
    room.chat.now_playing("late").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn track_brought_back_by_previous_is_announced() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "late-a").await;
    room.play("e2", &moderator, "late-b").await;
    for (event, command) in [("e3", Command::Skip(None)), ("e4", Command::Previous)] {
        assert_eq!(room.ask(event, &moderator, command).await, Reply::Done);
    }
    room.gate.send_replace(true);
    room.chat.now_playing("late-a").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn resolves_in_command_order_without_blocking() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.send("e1", &alice, Command::Play(link("/slow/a")))
        .await;
    room.send("e2", &alice, Command::Play(link("/t/b"))).await;
    // The actor answers while the first link is still resolving.
    let np = room.ask("e3", &alice, Command::NowPlaying).await;
    assert!(failed_with(&np, "nothing is playing"), "{np:?}");
    assert!(!room.chat.has_reply("e1"));
    assert!(!room.chat.has_reply("e2"));

    room.gate.send_replace(true);
    room.chat.reply_to("e2").await;
    let order: Vec<String> = room
        .chat
        .log()
        .iter()
        .filter_map(|s| match s {
            Said::Reply(to, Reply::Added { .. }) => Some(to.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(order, ["e1", "e2"]);
    match room.ask("e4", &alice, Command::Queue(None)).await {
        Reply::Queue(page) => {
            assert_eq!(page.current.unwrap().0.title, "a");
            assert_eq!(page.entries.len(), 1);
            assert_eq!(page.entries[0].1.title, "b");
        }
        other => panic!("unexpected reply {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn member_cannot_skip_others_track() {
    let room = TestRoom::start().await;
    room.play("e1", &member("alice"), "a").await;
    let reply = room.ask("e2", &member("bob"), Command::Skip(None)).await;
    assert!(failed_with(&reply, "playback.control"), "{reply:?}");
    assert_eq!(room.current_title("e3").await.as_deref(), Some("a"));
}

#[tokio::test(flavor = "multi_thread")]
async fn moderator_can() {
    let room = TestRoom::start().await;
    room.play("e1", &member("alice"), "a").await;
    let reply = room.ask("e2", &moderator("mod"), Command::Skip(None)).await;
    assert_eq!(reply, Reply::Done);
    assert_eq!(room.current_title("e3").await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn login_answers_nobody_who_may_not_run_it() {
    let room = TestRoom::start().await;
    let youtube = Command::Login(Some(LoginService::Youtube));
    room.send("e1", &moderator("mod"), youtube).await;
    room.ask("e2", &moderator("mod"), Command::Help(None)).await;
    assert!(!room.chat.has_reply("e1"));
}

#[tokio::test(flavor = "multi_thread")]
async fn login_in_a_shared_room_points_to_a_direct_chat() {
    let room = TestRoom::start().await;
    let admin = Actor {
        is_bot_admin: true,
        ..member("admin")
    };
    let reply = room
        .ask("e1", &admin, Command::Login(Some(LoginService::Youtube)))
        .await;
    assert_eq!(
        reply,
        Reply::Notice("Send this command to me in an encrypted direct chat.".to_owned())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn login_without_a_sign_in_says_that_it_is_off() {
    let room = TestRoom::start().await;
    assert_eq!(
        room.log_in("e1").await,
        Reply::Failed("the YouTube sign-in is off".to_owned())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_sign_in_is_told_without_a_path() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("chromium");
    let file = dir.path().join("file");
    std::fs::write(&file, "").unwrap();
    for (youtube, text) in [
        // The end-to-end test waits for this text.
        (
            dir.path().join("youtube"),
            "cannot start the YouTube sign-in: starting Chromium: entity not found",
        ),
        // Directories cannot be created under a file.
        (
            file.join("youtube"),
            "cannot start the YouTube sign-in: creating the directory of the cookie file: not a directory",
        ),
    ] {
        let room = TestRoom::with_sign_in(missing.clone(), &youtube).await;
        assert_eq!(room.log_in("e1").await, Reply::Failed(text.to_owned()));
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn address_of_the_sign_in_goes_only_to_a_room_that_is_still_private() {
    let dir = tempfile::tempdir().unwrap();
    let chromium = dir.path().join("chromium");
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fake-chromium.sh");
    std::os::unix::fs::symlink(script, &chromium).unwrap();
    let room = TestRoom::with_sign_in(chromium, &dir.path().join("youtube")).await;
    // Somebody was invited after the command arrived.
    room.chat.shared.store(true, Ordering::SeqCst);
    assert_eq!(
        room.log_in("e1").await,
        Reply::Notice("Send this command to me in an encrypted direct chat.".to_owned())
    );
    assert!(dir.path().join("started").exists());

    room.chat.shared.store(false, Ordering::SeqCst);
    let reply = room.log_in("e2").await;
    assert!(matches!(reply, Reply::SignIn { .. }), "{reply:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn skip_bypasses_repeat_track() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.play("e1", &alice, "a").await;
    room.play("e2", &alice, "b").await;
    room.playing("p1", "a").await;
    let reply = room
        .ask("e3", &moderator("mod"), Command::Repeat(Repeat::Track))
        .await;
    assert_eq!(reply, Reply::Done);
    assert_eq!(
        room.ask("e4", &alice, Command::Skip(None)).await,
        Reply::Done
    );
    room.chat.now_playing("b").await;
    assert_eq!(room.current_title("e5").await.as_deref(), Some("b"));
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_clears_and_leaves() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.play("e1", &alice, "a").await;
    room.play("e2", &alice, "b").await;
    room.playing("p1", "a").await;
    assert_eq!(
        room.ask("e3", &moderator("mod"), Command::Stop).await,
        Reply::Done
    );
    assert_eq!(room.voice.leaves.load(Ordering::SeqCst), 1);
    match room.ask("e4", &alice, Command::Queue(None)).await {
        Reply::Queue(page) => {
            assert!(page.current.is_none());
            assert_eq!(page.total, 0);
        }
        other => panic!("unexpected reply {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_resolve_is_not_found() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    for (event, path) in [("e1", "/empty"), ("e2", "/unresolved")] {
        let reply = room.ask(event, &alice, Command::Play(link(path))).await;
        assert_eq!(reply, Reply::Failed(NOTHING_PLAYABLE.to_owned()));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn perm_forbidden_returns_json() {
    let room = TestRoom::start().await;
    room.chat.forbid_rules.store(true, Ordering::SeqCst);
    let args = ["allow", "playback.volume", "everyone"].map(str::to_owned);
    let reply = room
        .ask("e1", &moderator("mod"), Command::Perm(args.to_vec()))
        .await;
    match reply {
        Reply::RulesJson { event_type, json } => {
            assert_eq!(event_type, PERMS_EVENT_TYPE);
            let rules: RoomRules = serde_json::from_str(&json).unwrap();
            assert_eq!(rules.rules.len(), 1);
            assert!(json.contains("playback.volume"));
        }
        other => panic!("unexpected reply {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn perm_allow_then_member_can_set_volume() {
    let room = TestRoom::start().await;
    let bob = member("bob");
    let reply = room.ask("e1", &bob, Command::Volume(Some(50))).await;
    assert!(failed_with(&reply, "playback.volume"), "{reply:?}");

    let args = ["allow", "playback.volume", "@bob:example.org"].map(str::to_owned);
    let reply = room
        .ask("e2", &moderator("mod"), Command::Perm(args.to_vec()))
        .await;
    assert_eq!(reply, Reply::Done);

    let rules = room.chat.last_rules();
    room.send_with("e3", &bob, rules, Command::Volume(Some(50)))
        .await;
    assert_eq!(room.chat.reply_to("e3").await, Reply::Done);
    assert_eq!(
        room.ask("e4", &bob, Command::Volume(None)).await,
        Reply::Volume(50)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn load_respects_per_user_limit() {
    let room = TestRoom::with_limits(Limits {
        max_per_user: Some(2),
        ..Limits::default()
    })
    .await;
    let alice = member("alice");
    let tracks: Vec<TrackRef> = ["a", "b", "c", "d", "e"].map(track).to_vec();
    room.store
        .save_playlist(&alice.user, "mix", &tracks)
        .await
        .unwrap();
    match room
        .ask("e1", &alice, Command::Load("mix".to_owned()))
        .await
    {
        Reply::Added {
            playlist,
            count,
            dropped,
            reason,
            ..
        } => {
            assert_eq!(playlist.as_deref(), Some("mix"));
            assert_eq!(count, 2);
            assert_eq!(dropped, 3);
            assert_eq!(reason, Some(DropReason::PerUserLimit));
        }
        other => panic!("unexpected reply {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_prefix_change_is_published() {
    let room = TestRoom::start().await;
    let mut settings = room.handle.settings.clone();
    let reply = room
        .ask(
            "e1",
            &moderator("mod"),
            Command::Settings(Some("prefix".to_owned()), Some("?".to_owned())),
        )
        .await;
    assert_eq!(reply, Reply::Done);
    tokio::time::timeout(WAIT, settings.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(settings.borrow().prefix.as_deref(), Some("?"));
    let reply = room
        .ask(
            "e2",
            &member("bob"),
            Command::Settings(Some("prefix".to_owned()), None),
        )
        .await;
    assert_eq!(
        reply,
        Reply::Settings(vec![("prefix".to_owned(), "?".to_owned())])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn provider_playlist_title_is_sanitized() {
    let room = TestRoom::start().await;
    let reply = room
        .ask("e1", &member("alice"), Command::Play(link("/list")))
        .await;
    match reply {
        Reply::Added {
            playlist: Some(name),
            ..
        } => {
            assert!(name.starts_with("mix"), "{name:?}");
            assert!(!name.chars().any(char::is_control), "{name:?}");
            assert!(!name.contains('\u{202e}'), "{name:?}");
        }
        other => panic!("unexpected reply {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn play_without_join_permission_does_not_join() {
    let room = TestRoom::start().await;
    let args = ["deny", "session.join", "everyone"].map(str::to_owned);
    let reply = room
        .ask("e1", &moderator("mod"), Command::Perm(args.to_vec()))
        .await;
    assert_eq!(reply, Reply::Done);

    let rules = room.chat.last_rules();
    room.send_with("e2", &member("alice"), rules, Command::Play(link("/t/one")))
        .await;
    let reply = room.chat.reply_to("e2").await;
    assert!(failed_with(&reply, "session.join"), "{reply:?}");
    assert_eq!(room.voice.joins.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn not_a_link_is_refused_before_joining() {
    let room = TestRoom::start().await;
    let reply = room
        .ask("e1", &member("alice"), Command::Play("some words".into()))
        .await;
    assert!(failed_with(&reply, "send a link"), "{reply:?}");
    assert_eq!(room.voice.joins.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn too_many_waiting_links_are_refused() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    for i in 0..40 {
        room.send(&format!("e{i}"), &alice, Command::Play(link("/slow/a")))
            .await;
    }
    room.chat
        .wait_for(|log| {
            log.iter().find_map(|s| match s {
                Said::Reply(_, Reply::Failed(why)) if why.contains("too many links") => Some(()),
                _ => None,
            })
        })
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn resolve_result_after_stop_is_dropped() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.send("e1", &alice, Command::Play(link("/slow/a")))
        .await;
    assert_eq!(
        room.ask("e2", &moderator("mod"), Command::Stop).await,
        Reply::Done
    );
    room.gate.send_replace(true);
    // Resolved in order, so e3's answer follows the stale one of e1.
    room.play("e3", &alice, "b").await;
    assert!(!room.chat.has_reply("e1"));
    match room.ask("e4", &alice, Command::Queue(None)).await {
        Reply::Queue(page) => {
            assert_eq!(page.current.unwrap().0.title, "b");
            assert_eq!(page.entries.len(), 0);
        }
        other => panic!("unexpected reply {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn member_can_show_perm_rules() {
    let room = TestRoom::start().await;
    let reply = room
        .ask("e1", &member("alice"), Command::Perm(vec![]))
        .await;
    assert!(matches!(reply, Reply::Rules(_)), "{reply:?}");
    let args = ["clear".to_owned()].to_vec();
    let reply = room.ask("e2", &member("alice"), Command::Perm(args)).await;
    assert!(failed_with(&reply, "settings"), "{reply:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn skip_under_repeat_queue_keeps_the_track_in_the_loop() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.play("e1", &alice, "a").await;
    room.play("e2", &alice, "b").await;
    room.playing("p1", "a").await;
    let mode = Command::Repeat(Repeat::Queue);
    assert_eq!(room.ask("e3", &moderator("mod"), mode).await, Reply::Done);
    assert_eq!(
        room.ask("e4", &alice, Command::Skip(None)).await,
        Reply::Done
    );
    match room.ask("e5", &alice, Command::Queue(None)).await {
        Reply::Queue(page) => {
            assert_eq!(page.current.unwrap().0.title, "b");
            assert_eq!(page.entries.len(), 1);
            assert_eq!(page.entries[0].1.title, "a");
        }
        other => panic!("unexpected reply {other:?}"),
    }
}

/// Waits (in virtual time too) until `cond` holds.
async fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
    for _ in 0..2000 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

fn leaves(room: &TestRoom) -> usize {
    room.voice.leaves.load(Ordering::SeqCst)
}

fn joins(room: &TestRoom) -> usize {
    room.voice.joins.load(Ordering::SeqCst)
}

/// Returns once the actor has handled everything sent before.
async fn barrier(room: &TestRoom, event: &str) {
    room.ask(event, &member("observer"), Command::NowPlaying)
        .await;
}

async fn queue_total(room: &TestRoom, event: &str) -> usize {
    match room
        .ask(event, &member("observer"), Command::Queue(None))
        .await
    {
        Reply::Queue(page) => page.total,
        other => panic!("unexpected reply {other:?}"),
    }
}

#[tokio::test]
async fn alone_timeout_leaves_and_keeps_queue() {
    let room = TestRoom::hanging().await;
    room.play("e1", &member("alice"), "a").await;
    assert!(room.chat.log().iter().any(|s| matches!(
        s,
        Said::Notice(Reply::Notice(text)) if text == "Join the call to listen."
    )));
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(119)).await;
    tokio::task::yield_now().await;
    assert_eq!(leaves(&room), 0);
    tokio::time::advance(Duration::from_secs(2)).await;
    eventually("the leave", || leaves(&room) == 1).await;
    assert_eq!(room.current_title("e2").await.as_deref(), Some("a"));
}

#[tokio::test]
async fn participant_return_cancels_alone_timer() {
    let room = TestRoom::hanging().await;
    room.play("e1", &member("alice"), "a").await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(100)).await;
    room.session().set_participants(1);
    barrier(&room, "b1").await;
    tokio::time::advance(Duration::from_secs(200)).await;
    tokio::task::yield_now().await;
    assert_eq!(leaves(&room), 0);
    // Alone again: a fresh two minutes start.
    room.session().set_participants(0);
    barrier(&room, "b2").await;
    tokio::time::advance(Duration::from_secs(119)).await;
    tokio::task::yield_now().await;
    assert_eq!(leaves(&room), 0);
    tokio::time::advance(Duration::from_secs(2)).await;
    eventually("the leave", || leaves(&room) == 1).await;
}

#[tokio::test]
async fn idle_timeout_leaves() {
    let room = TestRoom::hanging().await;
    assert_eq!(
        room.ask("e1", &member("alice"), Command::Join).await,
        Reply::Done
    );
    room.session().set_participants(1);
    barrier(&room, "b1").await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(599)).await;
    tokio::task::yield_now().await;
    assert_eq!(leaves(&room), 0);
    tokio::time::advance(Duration::from_secs(2)).await;
    eventually("the leave", || leaves(&room) == 1).await;
}

#[tokio::test]
async fn max_active_calls_refuses_ninth() {
    let calls = Arc::new(tokio::sync::Semaphore::new(1));
    let key = RoomKey::parse("!room:example.org").unwrap();
    let voice = Arc::new(CountingTransport::default());
    let first = TestRoom::build(Limits::default(), key, Arc::clone(&calls), voice, true).await;
    let second = first.neighbour(&calls).await;
    let alice = member("alice");
    assert_eq!(first.ask("e1", &alice, Command::Join).await, Reply::Done);
    let refused = second.ask("e1", &alice, Command::Join).await;
    assert!(
        failed_with(&refused, "already playing in 1 calls; try again later"),
        "{refused:?}"
    );
    assert_eq!(calls.available_permits(), 0);
    assert_eq!(
        first.ask("e2", &moderator("mod"), Command::Leave).await,
        Reply::Done
    );
    assert_eq!(calls.available_permits(), 1);
    assert_eq!(second.ask("e2", &alice, Command::Join).await, Reply::Done);
    assert_eq!(calls.available_permits(), 0);
}

#[tokio::test]
async fn join_forbidden_keeps_queue() {
    let room = TestRoom::hanging().await;
    let alice = member("alice");
    room.play("e1", &alice, "a").await;
    assert_eq!(
        room.ask("e2", &moderator("mod"), Command::Leave).await,
        Reply::Done
    );
    room.voice.inner.fail_next_join(VoiceError::Forbidden);
    let reply = room.ask("e3", &alice, Command::Join).await;
    assert_eq!(
        reply,
        Reply::Failed(
            "Give the bot a power level that allows `org.matrix.msc3401.call.member` \
             state events."
                .to_owned()
        )
    );
    assert_eq!(room.current_title("e4").await.as_deref(), Some("a"));
    assert_eq!(room.ask("e5", &alice, Command::Join).await, Reply::Done);
}

#[tokio::test(flavor = "multi_thread")]
async fn call_ended_pauses_at_position() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.play("e1", &alice, "a").await;
    let at = room.playing("p1", "a").await;
    room.session().set_participants(1);
    room.session().end("test");
    eventually("the leave", || leaves(&room) == 1).await;
    assert_eq!(room.current_title("e2").await.as_deref(), Some("a"));
    match room.ask("e3", &alice, Command::NowPlaying).await {
        Reply::NowPlaying { paused, .. } => assert!(paused),
        other => panic!("unexpected reply {other:?}"),
    }
    assert_eq!(room.ask("e4", &alice, Command::Resume).await, Reply::Done);
    assert_eq!(joins(&room), 2);
    match room.ask("e5", &alice, Command::NowPlaying).await {
        Reply::NowPlaying {
            at: now, paused, ..
        } => {
            assert!(!paused);
            assert!(
                now.abs_diff(at) <= Duration::from_secs(1),
                "{now:?} vs {at:?}"
            );
        }
        other => panic!("unexpected reply {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stalled_sink_leaves_call() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.play("e1", &alice, "a").await;
    room.play("e2", &alice, "b").await;
    let session = room.session();
    eventually("the first frame", || session.frames() > 0).await;
    room.session().set_participants(1);
    room.session().stall(true);
    let deadline = tokio::time::Instant::now() + WAIT;
    while leaves(&room) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the bot did not leave"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    room.chat
        .wait_for(|log| {
            log.iter().find_map(|s| match s {
                Said::Notice(Reply::Notice(t)) if t.contains("Lost the connection") => Some(()),
                _ => None,
            })
        })
        .await;
    // No jump to the next track: the queue is as it was.
    assert_eq!(room.current_title("e3").await.as_deref(), Some("a"));
    assert_eq!(queue_total(&room, "e4").await, 1);
}

// ---- coming back to a call ----

/// Makes the bot leave the call and returns the position it holds.
async fn leave_at(room: &TestRoom, event: &str) -> Duration {
    assert_eq!(
        room.ask(event, &moderator("mod"), Command::Leave).await,
        Reply::Done
    );
    let (_, at, paused) = room.now(&format!("{event}-at")).await;
    assert!(paused);
    at
}

#[tokio::test(flavor = "multi_thread")]
async fn track_skipped_to_outside_a_call_plays_after_join() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a").await;
    room.play("e2", &moderator, "b").await;
    room.playing("p1", "a").await;
    leave_at(&room, "e3").await;
    assert_eq!(
        room.ask("e4", &moderator, Command::Skip(None)).await,
        Reply::Done
    );
    let (title, at, _) = room.now("n1").await;
    assert_eq!((title.as_str(), at), ("b", Duration::ZERO));
    assert_eq!(room.ask("e5", &moderator, Command::Join).await, Reply::Done);
    room.playing("p2", "b").await;
    assert!(room.session().frames() > 0);
    assert_eq!(room.chat.announced(), ["b"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn track_brought_back_outside_a_call_plays_after_join() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a").await;
    room.play("e2", &moderator, "b").await;
    assert_eq!(
        room.ask("e3", &moderator, Command::Skip(None)).await,
        Reply::Done
    );
    room.playing("p1", "b").await;
    leave_at(&room, "e4").await;
    assert_eq!(
        room.ask("e5", &moderator, Command::Previous).await,
        Reply::Done
    );
    let (title, at, _) = room.now("n1").await;
    assert_eq!((title.as_str(), at), ("a", Duration::ZERO));
    assert_eq!(room.ask("e6", &moderator, Command::Join).await, Reply::Done);
    room.playing("p2", "a").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn seek_outside_a_call_holds_until_join() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a-long").await;
    room.playing("p1", "a-long").await;
    leave_at(&room, "e2").await;
    let target = Duration::from_secs(10);
    let seek = Command::Seek(SeekTo::Absolute(target));
    assert_eq!(room.ask("e3", &moderator, seek).await, Reply::Done);
    saved_in(&room, "the target outside the call", |s| {
        s.position == target && !s.was_playing
    })
    .await;
    assert_eq!(room.ask("e4", &moderator, Command::Join).await, Reply::Done);
    room.plays_on("p2", "a-long", target).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn live_stream_skipped_to_outside_a_call_plays_after_join() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a").await;
    room.play("e2", &moderator, "live").await;
    room.playing("p1", "a").await;
    leave_at(&room, "e3").await;
    assert_eq!(
        room.ask("e4", &moderator, Command::Skip(None)).await,
        Reply::Done
    );
    assert_eq!(room.ask("e5", &moderator, Command::Join).await, Reply::Done);
    room.playing("p2", "live").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn play_after_leaving_goes_on_with_the_old_track() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a-long").await;
    room.playing("p1", "a-long").await;
    let at = leave_at(&room, "e2").await;
    let reply = room
        .ask("e3", &moderator, Command::Play(link("/t/b")))
        .await;
    assert!(
        matches!(
            reply,
            Reply::Added {
                position: Some(1),
                ..
            }
        ),
        "{reply:?}"
    );
    room.plays_on("p2", "a-long", at).await;
    assert_eq!(queue_total(&room, "e4").await, 1);
}

/// Skips to `b-short` outside a call and sends `command`, whose link waits at
/// the gate, as `e5`. Returns with the skipped-to track loaded and silent.
async fn come_back_with(room: &TestRoom, command: Command) {
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a").await;
    room.play("e2", &moderator, "b-short").await;
    room.playing("p1", "a").await;
    leave_at(room, "e3").await;
    assert_eq!(
        room.ask("e4", &moderator, Command::Skip(None)).await,
        Reply::Done
    );
    room.send("e5", &moderator, command).await;
    // Nothing tells that the driver holds the first frame. This track is
    // served whole, so the frame is there long before.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(room.session().frames(), 0);
    assert!(!room.chat.has_reply("e5"));
}

#[tokio::test(flavor = "multi_thread")]
async fn playnow_after_leaving_does_not_sound_the_old_track() {
    let room = TestRoom::start().await;
    come_back_with(&room, Command::PlayNow(link("/slow/c"))).await;
    room.gate.send_replace(true);
    let reply = room.chat.reply_to("e5").await;
    assert!(matches!(reply, Reply::Added { count: 1, .. }), "{reply:?}");
    room.playing("p2", "c").await;
    // The reply names c, and the track it replaced never played.
    assert_eq!(room.chat.announced(), [""; 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn old_track_is_announced_once_it_goes_on() {
    let room = TestRoom::start().await;
    come_back_with(&room, Command::Play(link("/slow/c"))).await;
    assert_eq!(room.chat.announced(), [""; 0]);
    room.gate.send_replace(true);
    room.playing("p2", "b-short").await;
    assert_eq!(room.chat.announced(), ["b-short"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_track_is_not_announced_outside_the_call() {
    let room = TestRoom::start().await;
    come_back_with(&room, Command::PlayNow(link("/slow/c"))).await;
    let moderator = moderator("mod");
    for (event, command) in [
        ("e6", Command::Volume(Some(50))),
        ("e7", Command::Leave),
        ("e8", Command::Volume(Some(60))),
    ] {
        assert_eq!(room.ask(event, &moderator, command).await, Reply::Done);
        assert_eq!(room.chat.announced(), [""; 0], "after {event}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_track_is_announced_when_the_next_join_plays_it() {
    let room = TestRoom::start().await;
    come_back_with(&room, Command::PlayNow(link("/slow/c"))).await;
    for (event, command) in [("e6", Command::Leave), ("e7", Command::Join)] {
        assert_eq!(
            room.ask(event, &moderator("mod"), command).await,
            Reply::Done
        );
    }
    room.playing("p2", "b-short").await;
    assert_eq!(room.chat.announced(), ["b-short"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_track_that_cannot_open_again_is_not_announced() {
    let room = TestRoom::start().await;
    come_back_with(&room, Command::PlayNow(link("/slow/c"))).await;
    room.broken.store(true, Ordering::SeqCst);
    for (event, command) in [("e6", Command::Leave), ("e7", Command::Join)] {
        assert_eq!(
            room.ask(event, &moderator("mod"), command).await,
            Reply::Done
        );
    }
    room.chat.finished().await;
    assert_eq!(room.chat.announced(), [""; 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_track_is_not_announced_after_a_seek_past_its_audio() {
    let room = TestRoom::start().await;
    come_back_with(&room, Command::PlayNow(link("/slow/c"))).await;
    let to = Command::Seek(SeekTo::Absolute(Duration::from_secs(100)));
    assert_eq!(room.ask("e6", &moderator("mod"), to).await, Reply::Done);
    room.chat.finished().await;
    assert_eq!(room.chat.announced(), [""; 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_track_is_announced_once_after_a_seek() {
    let room = TestRoom::start().await;
    come_back_with(&room, Command::PlayNow(link("/slow/c"))).await;
    let to = Duration::from_millis(100);
    let seek = Command::Seek(SeekTo::Absolute(to));
    assert_eq!(room.ask("e6", &moderator("mod"), seek).await, Reply::Done);
    room.plays_on("p2", "b-short", to).await;
    assert_eq!(room.chat.announced(), ["b-short"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn old_track_started_again_is_announced_once() {
    let room = TestRoom::start().await;
    come_back_with(&room, Command::PlayNow(link("/slow/c"))).await;
    for (event, command) in [
        ("e6", Command::Leave),
        ("e7", Command::Previous),
        ("e8", Command::Skip(None)),
        ("e9", Command::Join),
    ] {
        assert_eq!(
            room.ask(event, &moderator("mod"), command).await,
            Reply::Done
        );
    }
    room.playing("p2", "b-short").await;
    assert_eq!(room.chat.announced(), ["b-short"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_link_after_leaving_goes_on_with_the_old_track() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a-long").await;
    room.playing("p1", "a-long").await;
    let at = leave_at(&room, "e2").await;
    let reply = room
        .ask("e3", &moderator, Command::Play(link("/empty")))
        .await;
    assert!(failed_with(&reply, NOTHING_PLAYABLE), "{reply:?}");
    room.plays_on("p2", "a-long", at).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_link_after_leaving_starts_a_live_stream_over() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "live").await;
    room.playing("p1", "live").await;
    assert_eq!(
        room.ask("e2", &moderator, Command::Leave).await,
        Reply::Done
    );
    assert_eq!(
        room.now("n1").await,
        ("live".to_owned(), Duration::ZERO, false)
    );
    let reply = room
        .ask("e3", &moderator, Command::Play(link("/empty")))
        .await;
    assert!(failed_with(&reply, NOTHING_PLAYABLE), "{reply:?}");
    room.playing("p2", "live").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_link_after_a_lost_call_goes_on_with_the_old_track() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a-long").await;
    room.playing("p1", "a-long").await;
    let slow = || Command::Play(link("/slow/b"));
    let receivers = room.gate.receiver_count();
    room.send("s", &moderator, slow()).await;
    // Waiting at the gate, so this link takes no place among the others.
    eventually("the first slow link", || {
        room.gate.receiver_count() > receivers
    })
    .await;
    for i in 0..32 {
        room.send(&format!("s{i}"), &moderator, slow()).await;
    }
    barrier(&room, "b1").await;
    room.session().end("test");
    eventually("the leave", || leaves(&room) == 1).await;
    let (_, at, _) = room.now("n1").await;
    let reply = room
        .ask("e2", &moderator, Command::Play(link("/t/c")))
        .await;
    assert!(failed_with(&reply, "too many links"), "{reply:?}");
    room.plays_on("p2", "a-long", at).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn playnow_resolved_outside_a_call_plays_after_join() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a").await;
    room.playing("p1", "a").await;
    room.send("e2", &moderator, Command::PlayNow(link("/slow/b")))
        .await;
    barrier(&room, "b1").await;
    room.session().end("test");
    eventually("the leave", || leaves(&room) == 1).await;
    room.gate.send_replace(true);
    let reply = room.chat.reply_to("e2").await;
    assert!(matches!(reply, Reply::Added { count: 1, .. }), "{reply:?}");
    let (title, at, _) = room.now("n1").await;
    assert_eq!((title.as_str(), at), ("b", Duration::ZERO));
    assert_eq!(room.ask("e3", &moderator, Command::Join).await, Reply::Done);
    room.playing("p2", "b").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pause_in_the_call_holds_after_play() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.play("e1", &alice, "a").await;
    room.playing("p1", "a").await;
    assert_eq!(room.ask("e2", &alice, Command::Pause).await, Reply::Done);
    let paused = room.now("n1").await;
    assert!(paused.2);
    room.play("e3", &alice, "b").await;
    assert_eq!(room.now("n2").await, paused);
}

#[tokio::test(flavor = "multi_thread")]
async fn pause_while_a_link_is_resolved_holds() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a").await;
    room.playing("p1", "a").await;
    leave_at(&room, "e2").await;
    room.send("e3", &moderator, Command::Play(link("/slow/b")))
        .await;
    for (event, command) in [("e4", Command::Resume), ("e5", Command::Pause)] {
        assert_eq!(room.ask(event, &moderator, command).await, Reply::Done);
    }
    room.gate.send_replace(true);
    let reply = room.chat.reply_to("e3").await;
    assert!(matches!(reply, Reply::Added { count: 1, .. }), "{reply:?}");
    let (_, _, paused) = room.now("n1").await;
    assert!(paused);
}

#[tokio::test(flavor = "multi_thread")]
async fn dropped_link_does_not_end_a_pause() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a").await;
    room.playing("p1", "a").await;
    leave_at(&room, "e2").await;
    room.send("e3", &moderator, Command::Play(link("/slow/b")))
        .await;
    leave_at(&room, "e4").await;
    for (event, command) in [("e5", Command::Join), ("e6", Command::Pause)] {
        assert_eq!(room.ask(event, &moderator, command).await, Reply::Done);
    }
    room.gate.send_replace(true);
    // Resolved in order, so e7's answer follows the stale one of e3.
    room.play("e7", &moderator, "c").await;
    assert!(!room.chat.has_reply("e3"));
    let (_, _, paused) = room.now("n1").await;
    assert!(paused);
}

#[tokio::test(flavor = "multi_thread")]
async fn result_of_an_earlier_link_resumes_nothing() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.play("e1", &moderator, "a").await;
    room.playing("p1", "a").await;
    room.send("e2", &moderator, Command::Play(link("/slow/b")))
        .await;
    barrier(&room, "b1").await;
    room.session().end("test");
    eventually("the leave", || leaves(&room) == 1).await;
    room.send("e3", &moderator, Command::PlayNow(link("/never/c")))
        .await;
    barrier(&room, "b2").await;
    room.gate.send_replace(true);
    let reply = room.chat.reply_to("e2").await;
    assert!(matches!(reply, Reply::Added { count: 1, .. }), "{reply:?}");
    let (title, _, paused) = room.now("n1").await;
    assert_eq!((title.as_str(), paused), ("a", true));
}

#[tokio::test(flavor = "multi_thread")]
async fn link_resolved_after_its_call_ended_only_queues() {
    let room = TestRoom::start().await;
    let moderator = moderator("mod");
    room.send("e1", &moderator, Command::Play(link("/slow/a")))
        .await;
    barrier(&room, "b1").await;
    room.session().end("test");
    eventually("the leave", || leaves(&room) == 1).await;
    room.gate.send_replace(true);
    let reply = room.chat.reply_to("e1").await;
    assert!(
        matches!(
            reply,
            Reply::Added {
                position: Some(1),
                ..
            }
        ),
        "{reply:?}"
    );
}

// ---- persistence, resume and supervision ----

const ROOM_A: &str = "!a:example.org";
const ROOM_B: &str = "!b:example.org";

fn key(id: &str) -> RoomKey {
    RoomKey::parse(id).unwrap()
}

/// Everything a router needs, sharing one store and one chat. Tracks never
/// finish loading, so no audio runs.
struct Rig {
    chat: Arc<RecordingChat>,
    voice: Arc<CountingTransport>,
    store: Store,
    metrics: RoomMetrics,
    factory: RoomDepsFactory,
}

impl Rig {
    async fn new() -> Self {
        let (_gate, gate_rx) = watch::channel(false);
        let chat = Arc::new(RecordingChat::default());
        let voice = Arc::new(CountingTransport::default());
        let store = Store::open_in_memory().await.unwrap();
        let metrics = RoomMetrics::detached();
        let limits = Limits::default();
        let deps = RoomDeps {
            chat: Arc::clone(&chat) as Arc<dyn Chat>,
            voice: Arc::clone(&voice) as Arc<dyn VoiceTransport>,
            registry: Arc::new(Registry::new(vec![Arc::new(TestProvider {
                gate: gate_rx,
            })])),
            source: Arc::new(HangSource),
            store: store.clone(),
            driver: driver_config(),
            resolve: ResolveLimits {
                max_tracks: limits.max_from_playlist,
                max_track_duration: limits.max_track_duration,
            },
            limits,
            playback: PlaybackSettings {
                prefix: "!".to_owned(),
                default_volume: 100,
                alone_timeout: Duration::from_secs(120),
                idle_timeout: Duration::from_secs(600),
                max_active_calls: 8,
            },
            calls: Arc::new(tokio::sync::Semaphore::new(8)),
            metrics: metrics.clone(),
            youtube: None,
        };
        Self {
            chat,
            voice,
            store,
            metrics,
            factory: RoomDepsFactory::new(deps),
        }
    }

    fn router(&self) -> Router {
        Router::new(self.factory.clone())
    }

    fn incoming(room: &str, event: &str, command: Command) -> canens_matrix::Incoming {
        canens_matrix::Incoming {
            room: key(room),
            event_id: event.to_owned(),
            actor: moderator("alice"),
            rules: RoomRules::default(),
            private: false,
            command: Ok(command),
        }
    }

    async fn ask(&self, router: &mut Router, room: &str, event: &str, command: Command) -> Reply {
        router.dispatch(Self::incoming(room, event, command)).await;
        self.chat.reply_to(event).await
    }

    async fn play(&self, router: &mut Router, room: &str, event: &str, name: &str) {
        let reply = self
            .ask(
                router,
                room,
                event,
                Command::Play(link(&format!("/t/{name}"))),
            )
            .await;
        assert!(matches!(reply, Reply::Added { .. }), "{reply:?}");
    }

    async fn queue_titles(&self, router: &mut Router, room: &str, event: &str) -> Vec<String> {
        match self.ask(router, room, event, Command::Queue(None)).await {
            Reply::Queue(page) => page
                .current
                .into_iter()
                .map(|(t, _)| t.title)
                .chain(page.entries.into_iter().map(|(_, t)| t.title))
                .collect(),
            other => panic!("unexpected reply {other:?}"),
        }
    }

    /// Saves a room as if the bot had stopped while playing `names`.
    async fn seed(&self, room: &str, names: &[&str], position: Duration) {
        let mut queue = canens_core::Queue::with_history_cap(10);
        let tracks = names.iter().map(|n| track(n)).collect();
        queue.push_back(
            tracks,
            &user("alice"),
            time::OffsetDateTime::now_utc(),
            &Limits::default().effective(&canens_core::RoomSettings::default()),
        );
        queue.advance();
        let state = canens_store::RoomState {
            queue,
            position,
            volume: 70,
            settings: canens_core::RoomSettings::default(),
            was_playing: true,
        };
        self.store.save_room(&key(room), &state).await.unwrap();
    }

    /// Waits until the room's saved state satisfies `ok`.
    async fn saved_until(&self, room: &str, ok: impl Fn(&canens_store::RoomState) -> bool) {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let state = self.store.load_room(&key(room)).await.unwrap();
            if state.as_ref().is_some_and(&ok) {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "saved state: {state:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn notices(&self, text: &str) -> usize {
        self.chat
            .log()
            .iter()
            .filter(|s| matches!(s, Said::Notice(Reply::Notice(t)) if t == text))
            .count()
    }
}

/// Waits for `router` to deal with one ended actor.
async fn supervised(router: &mut Router) {
    let exit = tokio::time::timeout(WAIT, router.next_exit())
        .await
        .expect("no actor ended");
    router.handle_exit(exit).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_survives_restart() {
    let rig = Rig::new().await;
    let mut first = rig.router();
    rig.play(&mut first, ROOM_A, "e1", "one").await;
    rig.play(&mut first, ROOM_A, "e2", "two").await;
    let reply = rig
        .ask(&mut first, ROOM_A, "e3", Command::Volume(Some(80)))
        .await;
    assert_eq!(reply, Reply::Done);
    // Saved after the commands, before any shutdown.
    rig.saved_until(ROOM_A, |s| {
        s.queue.len_upcoming() == 1 && s.volume == 80 && s.was_playing
    })
    .await;
    first.shutdown().await;
    // Shutdown leaves the call but keeps `was_playing`.
    assert_eq!(rig.voice.leaves.load(Ordering::SeqCst), 1);
    let saved = rig.store.load_room(&key(ROOM_A)).await.unwrap().unwrap();
    assert!(saved.was_playing);
    assert_eq!(
        rig.store.rooms_to_resume().await.unwrap(),
        vec![key(ROOM_A)]
    );

    let mut second = rig.router();
    let titles = rig.queue_titles(&mut second, ROOM_A, "e4").await;
    assert_eq!(titles, ["one", "two"]);
    assert_eq!(
        rig.ask(&mut second, ROOM_A, "e5", Command::Volume(None))
            .await,
        Reply::Volume(80)
    );
    second.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn resume_joins_populated_call() {
    let rig = Rig::new().await;
    rig.seed(ROOM_A, &["one", "two"], Duration::from_secs(42))
        .await;
    rig.voice.inner.set_members(&key(ROOM_A), Some(2));
    let mut router = rig.router();
    assert_eq!(router.resume_all().await, 1);
    eventually("joins the call", || joins_of(&rig) == 1).await;
    rig.chat
        .wait_for(|log| {
            log.iter()
                .any(|s| matches!(s, Said::Notice(Reply::Notice(t)) if t == "Back after a restart, continuing."))
                .then_some(())
        })
        .await;
    match rig
        .ask(&mut router, ROOM_A, "e1", Command::NowPlaying)
        .await
    {
        Reply::NowPlaying { track, at, .. } => {
            assert_eq!(track.title, "one");
            assert_eq!(at, Duration::from_secs(42));
        }
        other => panic!("unexpected reply {other:?}"),
    }
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn resume_skips_empty_call() {
    for members in [Some(0), None] {
        let rig = Rig::new().await;
        rig.seed(ROOM_A, &["one", "two"], Duration::from_secs(42))
            .await;
        rig.voice.inner.set_members(&key(ROOM_A), members);
        let mut router = rig.router();
        assert_eq!(router.resume_all().await, 1);
        // The queue answers, so the actor has passed its start.
        let titles = rig.queue_titles(&mut router, ROOM_A, "e1").await;
        assert_eq!(titles, ["one", "two"]);
        assert_eq!(joins_of(&rig), 0);
        assert_eq!(rig.notices("Back after a restart, continuing."), 0);
        // The position is kept for a later join.
        match rig
            .ask(&mut router, ROOM_A, "e2", Command::NowPlaying)
            .await
        {
            Reply::NowPlaying { at, paused, .. } => {
                assert_eq!(at, Duration::from_secs(42));
                assert!(paused);
            }
            other => panic!("unexpected reply {other:?}"),
        }
        rig.saved_until(ROOM_A, |s| {
            !s.was_playing && s.position == Duration::from_secs(42)
        })
        .await;
        router.shutdown().await;
    }
}

fn joins_of(rig: &Rig) -> usize {
    rig.voice.joins.load(Ordering::SeqCst)
}

#[tokio::test(flavor = "multi_thread")]
async fn panic_restarts_room_only() {
    let rig = Rig::new().await;
    let mut router = rig.router();
    rig.play(&mut router, ROOM_A, "a1", "one").await;
    rig.play(&mut router, ROOM_B, "b1", "other").await;
    let before = joins_of(&rig);
    router
        .dispatch(Rig::incoming(ROOM_A, "panic-1", Command::NowPlaying))
        .await;
    supervised(&mut router).await;
    assert_eq!(rig.metrics.actor_restarts.get(), 1);
    assert_eq!(
        rig.notices("Playback in this room crashed and was restarted; the queue is kept."),
        1
    );
    assert_eq!(rig.notices("Back after a restart, continuing."), 0);
    // Room A has its queue back; the saved call state needs members to rejoin.
    assert_eq!(rig.queue_titles(&mut router, ROOM_A, "a2").await, ["one"]);
    assert_eq!(joins_of(&rig), before);
    // Room B was not touched: same actor, still in its call.
    assert_eq!(rig.queue_titles(&mut router, ROOM_B, "b2").await, ["other"]);
    assert!(rig.voice.inner.session(&key(ROOM_B)).is_some());
    assert_eq!(rig.metrics.actor_restarts.get(), 1);
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_limit_stops_room() {
    let rig = Rig::new().await;
    let mut router = rig.router();
    rig.play(&mut router, ROOM_A, "a1", "one").await;
    rig.play(&mut router, ROOM_B, "b1", "other").await;
    for n in 0..=canens::room::MAX_RESTARTS {
        router
            .dispatch(Rig::incoming(
                ROOM_A,
                &format!("panic-{n}"),
                Command::NowPlaying,
            ))
            .await;
        supervised(&mut router).await;
    }
    assert_eq!(
        rig.notices("Playback in this room keeps crashing and is off until the bot restarts."),
        1
    );
    assert_eq!(
        rig.notices("Playback in this room crashed and was restarted; the queue is kept."),
        canens::room::MAX_RESTARTS
    );
    // The room has no actor now.
    let reply = rig
        .ask(&mut router, ROOM_A, "a2", Command::NowPlaying)
        .await;
    assert!(
        failed_with(&reply, "off until the bot restarts"),
        "{reply:?}"
    );
    // The other room goes on.
    assert_eq!(rig.queue_titles(&mut router, ROOM_B, "b2").await, ["other"]);
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn parse_error_is_answered_without_an_actor() {
    let rig = Rig::new().await;
    let mut router = rig.router();
    let mut msg = Rig::incoming(ROOM_A, "e1", Command::Pause);
    msg.command = Err(canens_core::command::ParseError::Unknown("nope".to_owned()));
    router.dispatch(msg).await;
    let reply = rig.chat.reply_to("e1").await;
    assert!(failed_with(&reply, "unknown command"), "{reply:?}");
    assert!(rig.store.load_room(&key(ROOM_A)).await.unwrap().is_none());
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn prefix_follows_room_settings() {
    let rig = Rig::new().await;
    let mut router = rig.router();
    let prefix = router.prefix_for();
    assert_eq!(prefix(&key(ROOM_A)), "!");
    let reply = rig
        .ask(
            &mut router,
            ROOM_A,
            "e1",
            Command::Settings(Some("prefix".to_owned()), Some("?".to_owned())),
        )
        .await;
    assert_eq!(reply, Reply::Done);
    assert_eq!(prefix(&key(ROOM_A)), "?");
    assert_eq!(prefix(&key(ROOM_B)), "!");
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn prefix_is_known_before_the_actor_runs() {
    let rig = Rig::new().await;
    let mut custom = canens_store::RoomState {
        queue: canens_core::Queue::with_history_cap(10),
        position: Duration::ZERO,
        volume: 100,
        settings: canens_core::RoomSettings::default(),
        was_playing: false,
    };
    custom.settings.prefix = Some("?".to_owned());
    rig.store.save_room(&key(ROOM_A), &custom).await.unwrap();
    let router = rig.router();
    let prefix = router.prefix_for();
    assert_eq!(prefix(&key(ROOM_A)), "!");
    assert_eq!(router.preload_settings().await, 1);
    // No actor runs for the room.
    assert_eq!(prefix(&key(ROOM_A)), "?");
    assert_eq!(prefix(&key(ROOM_B)), "!");
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn prefix_survives_the_actor() {
    let rig = Rig::new().await;
    let mut router = rig.router();
    let prefix = router.prefix_for();
    let reply = rig
        .ask(
            &mut router,
            ROOM_A,
            "e1",
            Command::Settings(Some("prefix".to_owned()), Some("?".to_owned())),
        )
        .await;
    assert_eq!(reply, Reply::Done);
    // The crash restart and the gap between actors both keep "?".
    router
        .dispatch(Rig::incoming(ROOM_A, "panic-1", Command::NowPlaying))
        .await;
    supervised(&mut router).await;
    assert_eq!(prefix(&key(ROOM_A)), "?");
    router.shutdown().await;
    assert_eq!(prefix(&key(ROOM_A)), "?");
}

#[tokio::test(flavor = "multi_thread")]
async fn crash_restart_rejoins_populated_call_quietly() {
    let rig = Rig::new().await;
    let mut router = rig.router();
    rig.play(&mut router, ROOM_A, "a1", "one").await;
    eventually("joins the call", || joins_of(&rig) == 1).await;
    rig.voice.inner.set_members(&key(ROOM_A), Some(2));
    rig.saved_until(ROOM_A, |s| s.was_playing).await;
    router
        .dispatch(Rig::incoming(ROOM_A, "panic-1", Command::NowPlaying))
        .await;
    supervised(&mut router).await;
    eventually("rejoins the call", || joins_of(&rig) == 2).await;
    assert_eq!(rig.queue_titles(&mut router, ROOM_A, "a2").await, ["one"]);
    assert_eq!(
        rig.notices("Playback in this room crashed and was restarted; the queue is kept."),
        1
    );
    assert_eq!(rig.notices("Back after a restart, continuing."), 0);
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn full_channel_refuses_without_waiting() {
    let rig = Rig::new().await;
    let mut router = rig.router();
    rig.play(&mut router, ROOM_A, "a1", "one").await;
    // The actor sits in a reply that does not return; its channel fills up.
    rig.chat.hold.store(true, Ordering::SeqCst);
    router
        .dispatch(Rig::incoming(ROOM_A, "hold-1", Command::NowPlaying))
        .await;
    for n in 0..500 {
        let event = format!("flood-{n}");
        router
            .dispatch(Rig::incoming(ROOM_A, &event, Command::NowPlaying))
            .await;
    }
    // The router answers a refusal from a task of its own.
    let refused = rig
        .chat
        .wait_for(|log| {
            log.iter().find_map(|s| match s {
                Said::Reply(to, Reply::Failed(text)) if to.starts_with("flood-") => {
                    Some(text.clone())
                }
                _ => None,
            })
        })
        .await;
    rig.chat.hold.store(false, Ordering::SeqCst);
    assert_eq!(refused, "this room is busy; try again in a moment");
    router.shutdown().await;
}

/// Waits (in virtual time too) until the room's saved state satisfies `ok`.
async fn saved_in(room: &TestRoom, what: &str, ok: impl Fn(&canens_store::RoomState) -> bool) {
    for _ in 0..2000 {
        let state = room.store.load_room(&room.key).await.unwrap();
        if state.as_ref().is_some_and(&ok) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for the saved state: {what}");
}

#[tokio::test]
async fn periodic_save_keeps_the_position() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.play("e1", &alice, "a").await;
    room.playing("p1", "a").await;
    room.session().set_participants(1);
    // Only the periodic save writes a position that nothing else changed.
    let saved = room.store.load_room(&room.key).await.unwrap().unwrap();
    assert_eq!(saved.position, Duration::ZERO);
    tokio::time::pause();
    tokio::time::advance(SAVE_EVERY + Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    // The store works in real time.
    tokio::time::resume();
    saved_in(&room, "position saved", |s| s.position > Duration::ZERO).await;
}

#[tokio::test]
async fn leaving_clears_was_playing() {
    let alice = member("alice");
    // leave
    let room = TestRoom::hanging().await;
    room.play("e1", &alice, "a").await;
    saved_in(&room, "in the call", |s| s.was_playing).await;
    assert_eq!(
        room.ask("e2", &moderator("mod"), Command::Leave).await,
        Reply::Done
    );
    saved_in(&room, "left", |s| !s.was_playing).await;
    // stop
    room.play("e3", &alice, "b").await;
    saved_in(&room, "in the call again", |s| s.was_playing).await;
    assert_eq!(
        room.ask("e4", &moderator("mod"), Command::Stop).await,
        Reply::Done
    );
    saved_in(&room, "stopped", |s| !s.was_playing).await;
    // alone timeout
    room.play("e5", &alice, "c").await;
    saved_in(&room, "in the call a third time", |s| s.was_playing).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(121)).await;
    tokio::task::yield_now().await;
    tokio::time::resume();
    saved_in(&room, "timed out", |s| !s.was_playing).await;
}
