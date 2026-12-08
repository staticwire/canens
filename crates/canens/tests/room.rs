// SPDX-License-Identifier: AGPL-3.0-or-later

//! Room actors driven through their message channel, with a recording chat,
//! a fake voice transport, a test provider and a local audio server.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use canens::room::{
    Chat, NOTHING_PLAYABLE, PlaybackSettings, RoomDeps, RoomHandle, RoomMsg, RulesWriteError,
    spawn_room,
};
use canens_audio::{AudioSink, DriverConfig, FfmpegConfig, StreamSource, Timeouts};
use canens_core::stream::{StreamInput, StreamSpec};
use canens_core::{
    Actor, Command, DropReason, Limits, PERMS_EVENT_TYPE, Repeat, Reply, RoomKey, RoomRules,
    Source, TrackRef, UserId,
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

fn track(name: &str) -> TrackRef {
    TrackRef {
        source: Source::Http,
        locator: name.to_owned(),
        title: Some(name.to_owned()),
        artist: None,
        duration: Some(Duration::from_secs(180)),
        is_live: false,
        original_url: Some(link(&format!("/t/{name}"))),
    }
}

/// Resolves `/t/<name>` to one track, `/slow/<name>` to one track once the
/// gate opens, `/empty` to nothing and `/unresolved` to metadata only.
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

/// Plays every track from the local server's endless stream.
#[derive(Debug)]
struct TestSource(support::TestServer);

#[async_trait]
impl StreamSource for TestSource {
    async fn stream(&self, _track: &TrackRef) -> Result<StreamSpec, String> {
        Ok(StreamSpec {
            input: StreamInput::Fetched {
                url: self.0.url("/endless"),
                icy: false,
            },
            live: false,
            seekable: true,
        })
    }
}

/// Something the actor said.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Said {
    Reply(String, Reply),
    Notice(Reply),
    Rules(RoomRules),
}

/// Records everything the actor says.
#[derive(Debug, Default)]
struct RecordingChat {
    log: Mutex<Vec<Said>>,
    forbid_rules: AtomicBool,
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

    /// Waits for a now-playing notice for the track titled `title`.
    async fn now_playing(&self, title: &str) {
        self.wait_for(|log| {
            log.iter().find_map(|s| match s {
                Said::Notice(Reply::NowPlaying { track, .. }) if track.title == title => Some(()),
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
    async fn reply(&self, _room: &RoomKey, to_event: &str, reply: Reply) {
        self.log
            .lock()
            .unwrap()
            .push(Said::Reply(to_event.to_owned(), reply));
    }

    async fn notice(&self, _room: &RoomKey, reply: Reply) {
        self.log.lock().unwrap().push(Said::Notice(reply));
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
        let server = support::serve().await;
        let (gate, gate_rx) = watch::channel(false);
        let chat = Arc::new(RecordingChat::default());
        let voice = Arc::new(CountingTransport::default());
        let store = Store::open_in_memory().await.unwrap();
        let deps = RoomDeps {
            chat: Arc::clone(&chat) as Arc<dyn Chat>,
            voice: Arc::clone(&voice) as Arc<dyn VoiceTransport>,
            registry: Arc::new(Registry::new(vec![Arc::new(TestProvider {
                gate: gate_rx,
            })])),
            source: Arc::new(TestSource(server)),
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
        };
        let key = RoomKey::parse("!room:example.org").unwrap();
        let (handle, _task) = spawn_room(key.clone(), None, deps, false);
        Self {
            key,
            chat,
            voice,
            store,
            handle,
            gate,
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
            })
            .await
            .unwrap();
    }

    async fn send(&self, event: &str, actor: &Actor, command: Command) {
        self.send_with(event, actor, RoomRules::default(), command)
            .await;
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
async fn play_joins_and_announces() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.play("e1", &alice, "a").await;
    assert_eq!(room.voice.joins.load(Ordering::SeqCst), 1);
    room.chat.now_playing("a").await;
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
async fn skip_bypasses_repeat_track() {
    let room = TestRoom::start().await;
    let alice = member("alice");
    room.play("e1", &alice, "a").await;
    room.play("e2", &alice, "b").await;
    room.chat.now_playing("a").await;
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
    room.chat.now_playing("a").await;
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
    room.chat.now_playing("a").await;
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
