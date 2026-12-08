// SPDX-License-Identifier: AGPL-3.0-or-later

//! The playback driver: carries out the effects of the pure player against
//! real decoders and an audio sink, and reports what happened.
//!
//! The driver never decides anything. It runs one tokio task per room that
//! owns the current [`Decoder`], the [`Gain`] and the [`AudioSink`]; the
//! caller feeds every [`DriverEvent::Input`] to `Player::handle` and passes
//! the resulting effects back through [`DriverHandle::apply`].
//!
//! Reported facts:
//! - `Started` when the first frame of a pipeline opened by `Start` or
//!   `Restart` reaches the sink. The player needs it after a seek too (a seek
//!   puts it back into `Loading`) and does not announce a restart as a new
//!   track. A pipeline reopened after a long pause does not report `Started`
//!   again unless it never did. When the track is suspended before its first
//!   frame, the decoder is still polled for that frame, which is held back
//!   until `Unsuspend`, so `Started` is reported while paused.
//! - `Position` after every second of audio delivered to the sink, counted
//!   from the offset the pipeline was opened at.
//! - `Ended` and `Failed` from the decoder; a closed sink is reported as
//!   `SinkClosed`, not as a failure of the track. Reasons are short and never include a
//!   URL.
//!
//! A stream reopened by `Restart` or after a long pause is resolved again
//! when it is older than `prefetch_ttl`, since signed media URLs expire.
//!
//! The caller must drain the event receiver; effects are queued without
//! limit, so applying them never waits for the driver.
//!
//! The gain starts at 100 % and unmuted; a caller whose player starts at
//! another volume applies `PlayerEffect::Volume` first. `Start` unmutes, like
//! the player does when it starts a track.

use std::fmt;
use std::future::{Future, pending};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use canens_core::stream::StreamSpec;
use canens_core::{EntryId, PlayerEffect, PlayerInput, QueueEntry, TrackRef};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};

use crate::{
    AudioSink, DecodeError, DecodeEvent, Decoder, FRAME_DURATION, FfmpegConfig, Frame, Gain,
};

/// Default time a paused decoder is kept alive.
pub const DEFAULT_PAUSE_KEEP: Duration = Duration::from_secs(60);
/// Default age after which a prefetched stream is resolved again.
pub const DEFAULT_PREFETCH_TTL: Duration = Duration::from_secs(600);
/// Capacity of the event channel returned by [`Driver::spawn`]. The driver
/// waits when it is full, so the receiver must be drained (or dropped).
pub const EVENT_CAPACITY: usize = 64;
/// Frames between two position reports (1 s).
const FRAMES_PER_REPORT: u64 = 100;
/// Volume the gain starts at.
const INITIAL_VOLUME: u8 = 100;

/// Resolves a track into a playable stream. The `canens` binary adapts the
/// provider registry to it.
#[async_trait]
pub trait StreamSource: Send + Sync {
    /// The error is a short user-safe reason without URLs or secrets.
    async fn stream(&self, track: &TrackRef) -> Result<StreamSpec, String>;
}

/// Settings of a driver.
#[derive(Debug, Clone)]
pub struct DriverConfig {
    pub ffmpeg: FfmpegConfig,
    /// How long a paused decoder is kept before it is stopped; resuming
    /// later reopens the stream at the paused position.
    pub pause_keep: Duration,
    /// How long a prefetched stream stays usable.
    pub prefetch_ttl: Duration,
}

impl DriverConfig {
    /// A configuration with the default pause keep and prefetch lifetime.
    #[must_use]
    pub fn new(ffmpeg: FfmpegConfig) -> Self {
        Self {
            ffmpeg,
            pause_keep: DEFAULT_PAUSE_KEEP,
            prefetch_ttl: DEFAULT_PREFETCH_TTL,
        }
    }
}

/// What the driver reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DriverEvent {
    /// A fact for `Player::handle`.
    Input(PlayerInput),
    /// A live stream announced a new title.
    IcyTitle { entry: EntryId, title: String },
    /// The sink is closed, so the call is lost; `entry` was playing. This
    /// is not a failure of the track and never reaches `Player::handle`.
    SinkClosed { entry: EntryId },
}

enum Command {
    Apply(Vec<PlayerEffect>),
    Shutdown,
}

/// Control of a running driver. Dropping it ends the driver task, which
/// stops its decoder.
///
/// The caller must keep draining the event receiver: the driver waits while
/// it is full (see [`EVENT_CAPACITY`]). Effects are queued without limit, so
/// [`apply`](Self::apply) never waits for the driver and a loop that applies
/// effects and drains events cannot deadlock.
#[derive(Debug)]
pub struct DriverHandle {
    commands: mpsc::UnboundedSender<Command>,
    task: JoinHandle<()>,
}

impl DriverHandle {
    /// Queues effects for the driver, in order. Never waits: the effect
    /// queue is unbounded, so this is a plain function that can be called
    /// from the loop that drains the events.
    pub fn apply(&self, effects: Vec<PlayerEffect>) {
        if !effects.is_empty() {
            // The task only ends through `shutdown`, which consumes `self`.
            let _ = self.commands.send(Command::Apply(effects));
        }
    }

    /// Stops the decoder and waits for the driver task to end. Effects
    /// queued before are carried out first. The event receiver must be
    /// drained (or dropped) meanwhile, or this waits for it.
    pub async fn shutdown(self) {
        let _ = self.commands.send(Command::Shutdown);
        let _ = self.task.await;
    }
}

/// A resolution result and when the stream was resolved.
type Resolved = (Result<StreamSpec, String>, Instant);
type Resolve = Pin<Box<dyn Future<Output = Resolved> + Send>>;

/// A stream being resolved.
struct Loading {
    entry: EntryId,
    track: TrackRef,
    from: Duration,
    /// Whether `Started` was already reported for this pipeline, so that a
    /// reopen after a long pause does not report it again.
    reported: bool,
    resolve: Resolve,
}

/// A resolved stream of an entry.
struct Stream {
    entry: EntryId,
    track: TrackRef,
    spec: StreamSpec,
    resolved_at: Instant,
}

/// An opened stream. `decoder` is `None` after a long pause stopped it.
struct Active {
    stream: Stream,
    /// Offset the current decoder was opened at.
    from: Duration,
    /// Frames delivered to the sink since `from`.
    frames: u64,
    /// Whether `Started` was reported since the last `Start` or `Restart`.
    reported_started: bool,
    /// The first frame, decoded while suspended to report `Started`; it is
    /// delivered first on `Unsuspend`.
    pending: Option<Frame>,
    decoder: Option<Decoder>,
}

impl Active {
    fn position(&self) -> Duration {
        let frames = u32::try_from(self.frames).unwrap_or(u32::MAX);
        self.from
            .saturating_add(FRAME_DURATION.saturating_mul(frames))
    }
}

enum Pipeline {
    Idle,
    Loading(Loading),
    Active(Box<Active>),
}

/// A prefetch in flight or done. Dropping it aborts the task, so a source
/// call never outlives the `Start`, `Halt` or shutdown that made it moot.
struct PrefetchTask(JoinHandle<Resolved>);

impl Drop for PrefetchTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// What the pipeline produced.
enum PipeStep {
    Resolved(Resolved),
    Decoded(DecodeEvent),
}

enum Step {
    Apply(Vec<PlayerEffect>),
    Pipe(PipeStep),
    Park,
    Exit,
}

/// The playback driver of one room. Its state lives in the task started by
/// [`Driver::spawn`].
pub struct Driver {
    cfg: DriverConfig,
    source: Arc<dyn StreamSource>,
    sink: Box<dyn AudioSink>,
    gain: Gain,
    events: mpsc::Sender<DriverEvent>,
    pipeline: Pipeline,
    /// When the current suspension began.
    suspended_since: Option<Instant>,
    prefetched: Option<(EntryId, PrefetchTask)>,
}

impl fmt::Debug for Driver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let pipeline = match &self.pipeline {
            Pipeline::Idle => "Idle",
            Pipeline::Loading(_) => "Loading",
            Pipeline::Active(_) => "Active",
        };
        f.debug_struct("Driver")
            .field("pipeline", &pipeline)
            .field("suspended", &self.suspended_since.is_some())
            .finish_non_exhaustive()
    }
}

impl Driver {
    /// Starts a driver task on the current tokio runtime. Events arrive on
    /// the returned receiver, which holds up to [`EVENT_CAPACITY`] events
    /// and must be drained.
    pub fn spawn(
        cfg: DriverConfig,
        source: Arc<dyn StreamSource>,
        sink: Box<dyn AudioSink>,
    ) -> (DriverHandle, mpsc::Receiver<DriverEvent>) {
        let (commands, command_rx) = mpsc::unbounded_channel();
        let (events, event_rx) = mpsc::channel(EVENT_CAPACITY);
        let driver = Self {
            cfg,
            source,
            sink,
            gain: Gain::new(INITIAL_VOLUME),
            events,
            pipeline: Pipeline::Idle,
            suspended_since: None,
            prefetched: None,
        };
        let task = tokio::spawn(driver.run(command_rx));
        (DriverHandle { commands, task }, event_rx)
    }

    async fn run(mut self, mut commands: mpsc::UnboundedReceiver<Command>) {
        loop {
            let polling = self.polling();
            let park_at = self.park_deadline();
            // Every branch is cancel safe: `Decoder::next` loses nothing and
            // the resolve future is polled by reference. Work that must not
            // be interrupted, such as handing a frame to the sink, happens
            // after the select.
            let step = tokio::select! {
                command = commands.recv() => match command {
                    Some(Command::Apply(effects)) => Step::Apply(effects),
                    Some(Command::Shutdown) | None => Step::Exit,
                },
                step = pipeline_step(&mut self.pipeline, polling) => Step::Pipe(step),
                () = wait_until(park_at) => Step::Park,
            };
            match step {
                Step::Apply(effects) => {
                    for effect in effects {
                        self.apply(effect).await;
                    }
                }
                Step::Pipe(PipeStep::Resolved(resolved)) => self.resolved(resolved).await,
                Step::Pipe(PipeStep::Decoded(event)) => self.decoded(event).await,
                Step::Park => self.park().await,
                Step::Exit => break,
            }
        }
        self.stop_pipeline().await;
        self.prefetched = None;
    }

    /// Whether the decoder is to be polled. While suspended it is polled
    /// only until the first frame, so that `Started` is still reported
    /// when the user paused during loading.
    fn polling(&self) -> bool {
        match &self.pipeline {
            Pipeline::Active(active) => self.suspended_since.is_none() || !active.reported_started,
            Pipeline::Idle | Pipeline::Loading(_) => true,
        }
    }

    /// When a suspended, still running decoder is to be stopped.
    fn park_deadline(&self) -> Option<Instant> {
        match (&self.pipeline, self.suspended_since) {
            (Pipeline::Active(active), Some(since)) if active.decoder.is_some() => {
                Some(since + self.cfg.pause_keep)
            }
            _ => None,
        }
    }

    async fn apply(&mut self, effect: PlayerEffect) {
        match effect {
            PlayerEffect::Start { entry, from } => self.start(&entry, from).await,
            PlayerEffect::Halt => {
                self.stop_pipeline().await;
                self.suspended_since = None;
                self.prefetched = None;
            }
            PlayerEffect::Suspend => {
                if !matches!(self.pipeline, Pipeline::Idle) && self.suspended_since.is_none() {
                    self.suspended_since = Some(Instant::now());
                }
            }
            PlayerEffect::Unsuspend => self.unsuspend().await,
            PlayerEffect::Restart { from } => self.restart(from).await,
            PlayerEffect::Mute(muted) => self.gain.set_muted(muted),
            PlayerEffect::Volume(percent) => self.gain.set(percent),
            PlayerEffect::Prefetch(entry) => self.prefetch(&entry),
            PlayerEffect::Notice(_) => {}
        }
    }

    async fn start(&mut self, entry: &QueueEntry, from: Duration) {
        self.stop_pipeline().await;
        self.suspended_since = None;
        self.gain.set_muted(false);
        let resolve = self.resolver(entry);
        self.pipeline = Pipeline::Loading(Loading {
            entry: entry.id,
            track: entry.track.clone(),
            from,
            reported: false,
            resolve,
        });
    }

    /// Resolves `entry`, through its prefetch when there is one for it (still
    /// running or done) that is younger than the prefetch lifetime.
    fn resolver(&mut self, entry: &QueueEntry) -> Resolve {
        let prefetched = match self.prefetched.take() {
            Some((id, task)) if id == entry.id => Some(task),
            other => {
                self.prefetched = other;
                None
            }
        };
        let source = Arc::clone(&self.source);
        let track = entry.track.clone();
        let ttl = self.cfg.prefetch_ttl;
        Box::pin(async move {
            // The task is aborted if this future is dropped first.
            if let Some(mut task) = prefetched
                && let Ok((Ok(spec), resolved_at)) = (&mut task.0).await
                && resolved_at.elapsed() < ttl
            {
                return (Ok(spec), resolved_at);
            }
            resolve_now(source.as_ref(), &track).await
        })
    }

    /// Resolves `track` again through the source.
    fn resolve_fresh(&self, track: TrackRef) -> Resolve {
        let source = Arc::clone(&self.source);
        Box::pin(async move { resolve_now(source.as_ref(), &track).await })
    }

    /// Resolves `entry` in the background. A failure is dropped silently:
    /// `Start` tries again. A previous prefetch is aborted.
    fn prefetch(&mut self, entry: &QueueEntry) {
        self.prefetched = None;
        let source = Arc::clone(&self.source);
        let track = entry.track.clone();
        let task = tokio::spawn(async move { resolve_now(source.as_ref(), &track).await });
        self.prefetched = Some((entry.id, PrefetchTask(task)));
    }

    async fn resolved(&mut self, (result, resolved_at): Resolved) {
        let Pipeline::Loading(loading) = std::mem::replace(&mut self.pipeline, Pipeline::Idle)
        else {
            return;
        };
        match result {
            Ok(spec) => {
                let stream = Stream {
                    entry: loading.entry,
                    track: loading.track,
                    spec,
                    resolved_at,
                };
                self.open(stream, loading.from, loading.reported).await;
            }
            Err(reason) => self.fail(loading.entry, reason).await,
        }
    }

    /// Starts a decoder for `stream` at `from` and makes it the pipeline.
    async fn open(&mut self, stream: Stream, from: Duration, reported: bool) {
        match Decoder::start(&self.cfg.ffmpeg, &stream.spec, from).await {
            Ok(decoder) => {
                self.pipeline = Pipeline::Active(Box::new(Active {
                    stream,
                    from,
                    frames: 0,
                    reported_started: reported,
                    pending: None,
                    decoder: Some(decoder),
                }));
            }
            Err(err) => {
                self.pipeline = Pipeline::Idle;
                self.fail(stream.entry, reason(&err)).await;
            }
        }
    }

    /// Opens `stream` again at `from`, resolving it anew first when it is
    /// older than the prefetch lifetime (signed URLs expire).
    async fn reopen(&mut self, stream: Stream, from: Duration, reported: bool) {
        if stream.resolved_at.elapsed() < self.cfg.prefetch_ttl {
            self.open(stream, from, reported).await;
            return;
        }
        let resolve = self.resolve_fresh(stream.track.clone());
        self.pipeline = Pipeline::Loading(Loading {
            entry: stream.entry,
            track: stream.track,
            from,
            reported,
            resolve,
        });
    }

    async fn restart(&mut self, from: Duration) {
        // A seek plays even when the track was paused.
        self.suspended_since = None;
        match std::mem::replace(&mut self.pipeline, Pipeline::Idle) {
            Pipeline::Idle => {}
            Pipeline::Loading(mut loading) => {
                loading.from = from;
                loading.reported = false;
                self.pipeline = Pipeline::Loading(loading);
            }
            Pipeline::Active(active) => {
                let Active {
                    stream, decoder, ..
                } = *active;
                if let Some(decoder) = decoder {
                    decoder.stop().await;
                }
                self.reopen(stream, from, false).await;
            }
        }
    }

    async fn unsuspend(&mut self) {
        self.suspended_since = None;
        let Pipeline::Active(active) = &mut self.pipeline else {
            return;
        };
        if active.decoder.is_some() {
            if let Some(frame) = active.pending.take() {
                self.deliver(frame).await;
            }
            return;
        }
        // Stopped by a long pause: reopen where it stopped. A live stream
        // has no position to return to.
        let spec = &active.stream.spec;
        let from = if spec.seekable && !spec.live {
            active.position()
        } else {
            Duration::ZERO
        };
        let Pipeline::Active(active) = std::mem::replace(&mut self.pipeline, Pipeline::Idle) else {
            return;
        };
        let reported = active.reported_started;
        self.reopen(active.stream, from, reported).await;
    }

    /// Stops a decoder that stayed suspended for `pause_keep`.
    async fn park(&mut self) {
        let Pipeline::Active(active) = &mut self.pipeline else {
            return;
        };
        if let Some(decoder) = active.decoder.take() {
            // A frame held back for `Unsuspend` was never delivered; the
            // reopened decoder produces it again.
            active.pending = None;
            active.from = active.position();
            active.frames = 0;
            decoder.stop().await;
        }
    }

    async fn decoded(&mut self, event: DecodeEvent) {
        let Pipeline::Active(active) = &mut self.pipeline else {
            return;
        };
        let entry = active.stream.entry;
        match event {
            DecodeEvent::Frame(frame) => {
                if self.suspended_since.is_none() {
                    self.deliver(frame).await;
                    return;
                }
                // Polled while suspended only to report `Started`: hold the
                // frame back until `Unsuspend`.
                active.pending = Some(frame);
                if !active.reported_started {
                    active.reported_started = true;
                    self.emit_input(PlayerInput::Started { entry }).await;
                }
            }
            DecodeEvent::IcyTitle(title) => {
                self.emit(DriverEvent::IcyTitle { entry, title }).await;
            }
            DecodeEvent::Ended => {
                self.stop_pipeline().await;
                self.emit_input(PlayerInput::Ended { entry }).await;
            }
            DecodeEvent::Failed(err) => {
                self.stop_pipeline().await;
                self.fail(entry, reason(&err)).await;
            }
        }
    }

    /// Hands a frame to the sink and reports what follows from it.
    async fn deliver(&mut self, mut frame: Frame) {
        let Pipeline::Active(active) = &mut self.pipeline else {
            return;
        };
        let entry = active.stream.entry;
        self.gain.apply(&mut frame);
        if self.sink.send(frame).await.is_err() {
            self.stop_pipeline().await;
            self.emit(DriverEvent::SinkClosed { entry }).await;
            return;
        }
        active.frames += 1;
        let first = !active.reported_started;
        active.reported_started = true;
        let report = active.frames % FRAMES_PER_REPORT == 0;
        let at = active.position();
        if first {
            self.emit_input(PlayerInput::Started { entry }).await;
        }
        if report {
            self.emit_input(PlayerInput::Position { entry, at }).await;
        }
    }

    /// Drops any pipeline, stopping its decoder.
    async fn stop_pipeline(&mut self) {
        if let Pipeline::Active(active) = std::mem::replace(&mut self.pipeline, Pipeline::Idle)
            && let Some(decoder) = active.decoder
        {
            decoder.stop().await;
        }
    }

    async fn fail(&mut self, entry: EntryId, reason: String) {
        self.emit_input(PlayerInput::Failed { entry, reason }).await;
    }

    async fn emit_input(&mut self, input: PlayerInput) {
        self.emit(DriverEvent::Input(input)).await;
    }

    async fn emit(&mut self, event: DriverEvent) {
        // Nobody listens any more: the handle ends the task soon.
        let _ = self.events.send(event).await;
    }
}

/// Calls the source and notes when it answered.
async fn resolve_now(source: &dyn StreamSource, track: &TrackRef) -> Resolved {
    let result = source.stream(track).await;
    (result, Instant::now())
}

/// The next result of the pipeline, or never when there is nothing to poll.
/// Cancel safe.
async fn pipeline_step(pipeline: &mut Pipeline, polling: bool) -> PipeStep {
    match pipeline {
        Pipeline::Loading(loading) => PipeStep::Resolved(loading.resolve.as_mut().await),
        Pipeline::Active(active) if polling => match active.decoder.as_mut() {
            Some(decoder) => PipeStep::Decoded(decoder.next().await),
            None => pending().await,
        },
        _ => pending().await,
    }
}

async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => pending().await,
    }
}

/// A short reason for the room. Decoder errors never carry URLs; the exit
/// status of ffmpeg means nothing to a listener.
fn reason(err: &DecodeError) -> String {
    match err {
        DecodeError::Exit { .. } => "the stream could not be decoded".to_owned(),
        other => other.to_string(),
    }
}
