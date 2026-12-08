// SPDX-License-Identifier: AGPL-3.0-or-later

//! Behavior of the playback driver, driven by the real player against a
//! local HTTP server.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use canens_audio::{
    AudioSink, Driver, DriverConfig, DriverEvent, DriverHandle, FfmpegConfig, Frame, SinkClosed,
    StreamSource, Timeouts,
};
use canens_core::stream::{StreamInput, StreamSpec};
use canens_core::{
    EntryId, Limits, Player, PlayerEffect, PlayerInput, PlayerNotice, Queue, QueueEntry, Source,
    TrackRef, UserId,
};
use support::TestServer;
use time::OffsetDateTime;
use tokio::sync::mpsc;
use tokio::time::timeout;

/// Longest wait for any single driver event.
const EVENT_WAIT: Duration = Duration::from_secs(10);

/// Counts the frames it accepts; optionally paced like a real voice sink.
#[derive(Debug, Clone, Default)]
struct CollectSink {
    frames: Arc<Mutex<usize>>,
    paced: bool,
}

impl CollectSink {
    fn paced() -> Self {
        Self {
            paced: true,
            ..Self::default()
        }
    }

    fn count(&self) -> usize {
        *self.frames.lock().unwrap()
    }
}

#[async_trait]
impl AudioSink for CollectSink {
    async fn send(&mut self, _frame: Frame) -> Result<(), SinkClosed> {
        if self.paced {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        *self.frames.lock().unwrap() += 1;
        Ok(())
    }
}

/// A sink whose voice connection is gone.
#[derive(Debug)]
struct ClosedSink;

#[async_trait]
impl AudioSink for ClosedSink {
    async fn send(&mut self, _frame: Frame) -> Result<(), SinkClosed> {
        Err(SinkClosed)
    }
}

/// Resolves a track's locator to a path on the test server and counts calls.
#[derive(Debug)]
struct FakeSource {
    server: TestServer,
    calls: Mutex<HashMap<String, usize>>,
}

impl FakeSource {
    fn new(server: TestServer) -> Arc<Self> {
        Arc::new(Self {
            server,
            calls: Mutex::default(),
        })
    }

    fn calls(&self, locator: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .get(locator)
            .copied()
            .unwrap_or(0)
    }
}

#[async_trait]
impl StreamSource for FakeSource {
    async fn stream(&self, track: &TrackRef) -> Result<StreamSpec, String> {
        *self
            .calls
            .lock()
            .unwrap()
            .entry(track.locator.clone())
            .or_default() += 1;
        Ok(StreamSpec {
            input: StreamInput::Fetched {
                url: self.server.url(&track.locator),
                icy: false,
            },
            live: false,
            seekable: true,
        })
    }
}

fn config(pause_keep: Duration) -> DriverConfig {
    DriverConfig {
        ffmpeg: FfmpegConfig {
            program: support::ffmpeg(),
            timeouts: Timeouts {
                first_byte: Duration::from_secs(5),
                stall: Duration::from_secs(5),
                kill_grace: Duration::from_secs(1),
            },
            net: support::lax_policy(),
        },
        pause_keep,
        prefetch_ttl: Duration::from_secs(600),
    }
}

fn track(path: &str, seconds: u64) -> TrackRef {
    TrackRef {
        source: Source::Http,
        locator: path.to_owned(),
        title: None,
        artist: None,
        duration: Some(Duration::from_secs(seconds)),
        is_live: false,
        original_url: None,
    }
}

fn queue_of(tracks: Vec<TrackRef>) -> Queue {
    let mut queue = Queue::new();
    let who = UserId::parse("@listener:example.org").unwrap();
    queue.push_back(tracks, &who, OffsetDateTime::UNIX_EPOCH, &Limits::default());
    queue
}

fn ids(queue: &Queue) -> Vec<EntryId> {
    queue
        .current()
        .into_iter()
        .chain(queue.upcoming())
        .map(|e| e.id)
        .collect()
}

async fn next_input(events: &mut mpsc::Receiver<DriverEvent>) -> PlayerInput {
    loop {
        let event = timeout(EVENT_WAIT, events.recv())
            .await
            .expect("no driver event in time")
            .expect("driver event channel closed");
        if let DriverEvent::Input(input) = event {
            return input;
        }
    }
}

/// Feeds driver events to the player and its effects back to the driver
/// until the queue finishes. Returns every input except positions.
async fn play_queue(
    handle: &DriverHandle,
    events: &mut mpsc::Receiver<DriverEvent>,
    player: &mut Player,
    queue: &mut Queue,
    mut on_position: impl FnMut(Duration) -> Option<PlayerInput>,
) -> Vec<PlayerInput> {
    handle
        .apply(player.handle(queue, PlayerInput::Play).unwrap())
        .await;
    let mut log = Vec::new();
    loop {
        let input = next_input(events).await;
        let extra = match &input {
            PlayerInput::Position { at, .. } => on_position(*at),
            other => {
                log.push(other.clone());
                None
            }
        };
        let effects = player.handle(queue, input).unwrap();
        let finished = effects.contains(&PlayerEffect::Notice(PlayerNotice::QueueFinished));
        handle.apply(effects).await;
        if let Some(extra) = extra {
            handle.apply(player.handle(queue, extra).unwrap()).await;
        }
        if finished {
            return log;
        }
    }
}

fn started(entry: EntryId) -> PlayerInput {
    PlayerInput::Started { entry }
}

fn ended(entry: EntryId) -> PlayerInput {
    PlayerInput::Ended { entry }
}

fn assert_frames(got: usize, expected: usize) {
    assert!(
        got.abs_diff(expected) <= 2,
        "expected {expected} ± 2 frames, got {got}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn plays_queue_end_to_end() {
    let server = support::serve().await;
    let sink = CollectSink::default();
    let (handle, mut events) = Driver::spawn(
        config(Duration::from_secs(60)),
        FakeSource::new(server.clone()),
        Box::new(sink.clone()),
    );
    let mut queue = queue_of(vec![track("/one.wav", 1), track("/one.wav", 1)]);
    let [a, b] = ids(&queue)[..] else {
        panic!("two entries expected")
    };
    let mut player = Player::new(100);

    let log = play_queue(&handle, &mut events, &mut player, &mut queue, |_| None).await;

    assert_eq!(log, vec![started(a), ended(a), started(b), ended(b)]);
    assert_frames(sink.count(), 200);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn long_pause_resumes_at_position() {
    let server = support::serve().await;
    let sink = CollectSink::paced();
    let (handle, mut events) = Driver::spawn(
        config(Duration::from_secs(1)),
        FakeSource::new(server.clone()),
        Box::new(sink.clone()),
    );
    let mut queue = queue_of(vec![track("/sine.wav", 3)]);
    let a = ids(&queue)[0];
    let mut player = Player::new(100);

    handle
        .apply(player.handle(&mut queue, PlayerInput::Play).unwrap())
        .await;
    loop {
        let input = next_input(&mut events).await;
        let at_one_second =
            matches!(input, PlayerInput::Position { at, .. } if at >= Duration::from_secs(1));
        handle
            .apply(player.handle(&mut queue, input).unwrap())
            .await;
        if at_one_second {
            break;
        }
    }
    handle
        .apply(player.handle(&mut queue, PlayerInput::Pause).unwrap())
        .await;
    // Let the suspension settle, then make sure nothing plays during it.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let paused_at = sink.count();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(sink.count(), paused_at, "frames sent while paused");
    assert_eq!(server.hits(), 1);

    handle
        .apply(player.handle(&mut queue, PlayerInput::Resume).unwrap())
        .await;
    let mut log = Vec::new();
    loop {
        let input = next_input(&mut events).await;
        if !matches!(input, PlayerInput::Position { .. }) {
            log.push(input.clone());
        }
        let effects = player.handle(&mut queue, input).unwrap();
        let finished = effects.contains(&PlayerEffect::Notice(PlayerNotice::QueueFinished));
        handle.apply(effects).await;
        if finished {
            break;
        }
    }

    assert_eq!(log.last(), Some(&ended(a)));
    assert_frames(sink.count(), 300);
    assert_eq!(server.hits(), 2, "the decoder was not restarted");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failure_reports_and_continues() {
    let server = support::serve().await;
    let sink = CollectSink::default();
    let (handle, mut events) = Driver::spawn(
        config(Duration::from_secs(60)),
        FakeSource::new(server.clone()),
        Box::new(sink.clone()),
    );
    let mut queue = queue_of(vec![track("/page.html", 1), track("/one.wav", 1)]);
    let [a, b] = ids(&queue)[..] else {
        panic!("two entries expected")
    };
    let mut player = Player::new(100);

    let log = play_queue(&handle, &mut events, &mut player, &mut queue, |_| None).await;

    assert!(
        matches!(&log[0], PlayerInput::Failed { entry, reason } if *entry == a && !reason.contains("127.0.0.1")),
        "{log:?}"
    );
    assert_eq!(log[1..], [started(b), ended(b)]);
    assert_frames(sink.count(), 100);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn prefetch_used_once() {
    let server = support::serve().await;
    let source = FakeSource::new(server.clone());
    let (handle, mut events) = Driver::spawn(
        config(Duration::from_secs(60)),
        Arc::clone(&source) as Arc<dyn StreamSource>,
        Box::new(CollectSink::default()),
    );
    let queue = queue_of(vec![track("/one.wav", 1)]);
    let entry: QueueEntry = queue.current().cloned().unwrap_or_else(|| {
        queue
            .upcoming()
            .next()
            .cloned()
            .expect("one entry expected")
    });

    handle
        .apply(vec![PlayerEffect::Prefetch(entry.clone())])
        .await;
    handle
        .apply(vec![PlayerEffect::Start {
            entry: entry.clone(),
            from: Duration::ZERO,
        }])
        .await;

    assert_eq!(next_input(&mut events).await, started(entry.id));
    assert_eq!(source.calls("/one.wav"), 1);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sink_closed_is_failure() {
    let server = support::serve().await;
    let (handle, mut events) = Driver::spawn(
        config(Duration::from_secs(60)),
        FakeSource::new(server.clone()),
        Box::new(ClosedSink),
    );
    let mut queue = queue_of(vec![track("/sine.wav", 3)]);
    let a = ids(&queue)[0];
    let mut player = Player::new(100);

    handle
        .apply(player.handle(&mut queue, PlayerInput::Play).unwrap())
        .await;

    assert_eq!(
        next_input(&mut events).await,
        PlayerInput::Failed {
            entry: a,
            reason: "voice disconnected".into()
        }
    );
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn seek_reports_started_again() {
    let server = support::serve().await;
    let sink = CollectSink::default();
    let (handle, mut events) = Driver::spawn(
        config(Duration::from_secs(60)),
        FakeSource::new(server.clone()),
        Box::new(sink.clone()),
    );
    let queue = queue_of(vec![track("/sine.wav", 3)]);
    let entry = queue
        .current()
        .or_else(|| queue.upcoming().next())
        .cloned()
        .unwrap();

    // Suspended while loading, then seek: seeking plays.
    handle
        .apply(vec![
            PlayerEffect::Start {
                entry: entry.clone(),
                from: Duration::ZERO,
            },
            PlayerEffect::Suspend,
            PlayerEffect::Restart {
                from: Duration::from_secs(2),
            },
        ])
        .await;

    assert_eq!(next_input(&mut events).await, started(entry.id));
    let end = loop {
        match next_input(&mut events).await {
            PlayerInput::Position { at, .. } => assert!(at > Duration::from_secs(2)),
            other => break other,
        }
    };
    assert_eq!(end, ended(entry.id));
    assert_frames(sink.count(), 100);
    handle.shutdown().await;
}
