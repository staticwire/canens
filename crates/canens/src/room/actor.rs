// SPDX-License-Identifier: AGPL-3.0-or-later

//! The room actor: its state and its event loop.

use std::sync::Arc;
use std::time::Duration;

use canens_audio::DriverEvent;
use canens_core::{
    EntryId, Player, PlayerEffect, PlayerError, PlayerInput, PlayerNotice, PlayerState, Queue,
    Reply, RoomKey, RoomSettings, TrackView, sanitize_title,
};
use canens_store::RoomState;
use time::OffsetDateTime;
use tokio::sync::{mpsc, watch};

use super::RoomMsg;
use super::ports::RoomDeps;
use super::resolver::{Done, Placement, Resolver};
use super::voice::{Call, CallStep, Timer, call_event, call_timer};

/// What woke the actor.
enum Step {
    Msg(Option<RoomMsg>),
    Call(CallStep),
    Timer(Timer),
    Resolved(Option<Done>),
}

/// The state of one room, owned by its task.
pub(super) struct RoomActor {
    pub(super) room: RoomKey,
    pub(super) deps: RoomDeps,
    pub(super) queue: Queue,
    pub(super) player: Player,
    pub(super) settings: RoomSettings,
    pub(super) settings_tx: watch::Sender<RoomSettings>,
    /// The latest ICY title and the entry it belongs to.
    pub(super) icy: Option<(EntryId, String)>,
    pub(super) call: Option<Call>,
    pub(super) resolver: Resolver,
    /// Bumped by `stop` and `leave`; resolve results of an older generation
    /// are dropped. Automatic exits keep the queue, so they keep results too.
    pub(super) generation: u64,
}

impl RoomActor {
    /// Builds the actor and the receiver of its settings.
    pub(super) fn new(
        room: RoomKey,
        state: Option<RoomState>,
        deps: RoomDeps,
        _resume: bool,
    ) -> (Self, watch::Receiver<RoomSettings>) {
        let (queue, volume, settings) = match state {
            Some(s) => (s.queue, s.volume, s.settings),
            None => (
                Queue::with_history_cap(deps.limits.history),
                deps.playback.default_volume,
                RoomSettings::default(),
            ),
        };
        let (settings_tx, settings_rx) = watch::channel(settings.clone());
        let resolver = Resolver::spawn(Arc::clone(&deps.registry), deps.store.clone());
        let actor = Self {
            room,
            deps,
            queue,
            player: Player::new(volume),
            settings,
            settings_tx,
            icy: None,
            call: None,
            resolver,
            generation: 0,
        };
        (actor, settings_rx)
    }

    /// Runs until `Shutdown` or until every sender is gone.
    pub(super) async fn run(mut self, mut rx: mpsc::Receiver<RoomMsg>) {
        loop {
            // Biased: everything that happened comes before a timer, so a
            // participant who just returned beats the alone deadline. Call
            // events come first so that a barrier command sees them handled.
            let deadlines = self.call.as_ref().map_or((None, None), Call::deadlines);
            let step = tokio::select! {
                biased;
                step = call_event(self.call.as_mut()) => Step::Call(step),
                msg = rx.recv() => Step::Msg(msg),
                done = self.resolver.done.recv() => Step::Resolved(done),
                timer = call_timer(deadlines) => Step::Timer(timer),
            };
            match step {
                Step::Msg(Some(RoomMsg::Command {
                    event_id,
                    actor,
                    rules,
                    command,
                })) => self.command(&event_id, &actor, &rules, command).await,
                // The resolver task lives as long as the actor, so its end
                // means the actor is going away too.
                Step::Msg(Some(RoomMsg::Shutdown) | None) | Step::Resolved(None) => break,
                Step::Call(CallStep::Driver(Some(event))) => self.driver_event(event).await,
                Step::Call(CallStep::Driver(None)) => {
                    tracing::warn!(room = %self.room.as_str(), "playback driver stopped");
                    self.exit_call().await;
                }
                Step::Call(CallStep::Voice(event)) => self.voice_event(event).await,
                Step::Timer(timer) => {
                    tracing::info!(room = %self.room.as_str(), ?timer, "leaving the call");
                    self.exit_call().await;
                }
                Step::Resolved(Some(done)) => self.resolved(done).await,
            }
            self.refresh_idle();
        }
        self.leave_call().await;
    }

    /// Feeds one input to the player and carries out the effects.
    pub(super) async fn feed(&mut self, input: PlayerInput) -> Result<(), PlayerError> {
        let effects = self.player.handle(&mut self.queue, input)?;
        self.carry_out(effects).await;
        Ok(())
    }

    /// Hands effects to the driver, then posts the notices among them.
    async fn carry_out(&mut self, effects: Vec<PlayerEffect>) {
        let (notices, effects): (Vec<_>, Vec<_>) = effects
            .into_iter()
            .partition(|e| matches!(e, PlayerEffect::Notice(_)));
        if let Some(call) = &self.call {
            call.driver.apply(effects);
        }
        for notice in notices {
            if let PlayerEffect::Notice(notice) = notice {
                self.announce(notice).await;
            }
        }
    }

    async fn announce(&mut self, notice: PlayerNotice) {
        let reply = match notice {
            PlayerNotice::NowPlaying(id) => {
                let Some(entry) = self.queue.current().filter(|e| e.id == id) else {
                    return;
                };
                Reply::NowPlaying {
                    track: TrackView::from_entry(entry),
                    at: Duration::ZERO,
                    paused: false,
                    icy: None,
                }
            }
            PlayerNotice::TrackFailed { entry, reason } => {
                let title = self
                    .queue
                    .history()
                    .chain(self.queue.upcoming())
                    .chain(self.queue.current())
                    .find(|e| e.id == entry)
                    .map_or_else(|| "a track".to_owned(), |e| TrackView::from_entry(e).title);
                Reply::Notice(format!("Could not play {title}: {reason}"))
            }
            PlayerNotice::PausedAfterFailures => Reply::Notice(
                "Several tracks in a row could not be played, so playback is paused. \
                 Use play to try again."
                    .to_owned(),
            ),
            PlayerNotice::QueueFinished => Reply::Notice("The queue is finished.".to_owned()),
        };
        self.deps.chat.notice(&self.room, reply).await;
    }

    async fn driver_event(&mut self, event: DriverEvent) {
        match event {
            DriverEvent::SinkClosed { .. } => {
                // The sink is closed: the call is lost, not the track.
                tracing::warn!(room = %self.room.as_str(), "the call's audio sink closed");
                self.exit_call().await;
                let text = "Lost the connection to the call; playback is paused.";
                self.deps
                    .chat
                    .notice(&self.room, Reply::Notice(text.to_owned()))
                    .await;
            }
            DriverEvent::Input(input) => {
                // A refused input from the driver is a stale fact; nothing to do.
                let _ = self.feed(input).await;
            }
            DriverEvent::IcyTitle { entry, title } => {
                if self.queue.current().is_some_and(|e| e.id == entry) {
                    self.icy = Some((entry, sanitize_title(&title)));
                }
            }
        }
    }

    /// The ICY title of the current entry, if any.
    pub(super) fn current_icy(&self) -> Option<String> {
        let current = self.queue.current()?.id;
        self.icy
            .as_ref()
            .filter(|(entry, _)| *entry == current)
            .map(|(_, title)| title.clone())
    }

    /// Whether the player is paused.
    pub(super) fn paused(&self) -> bool {
        matches!(self.player.state(), PlayerState::Paused { .. })
    }

    /// Queues resolved tracks and answers the command that asked for them.
    async fn resolved(&mut self, done: Done) {
        if done.generation != self.generation {
            tracing::debug!(room = %self.room.as_str(), "dropped a stale resolve result");
            return;
        }
        let batch = match done.result {
            Ok(batch) => batch,
            Err(reason) => {
                self.reply(&done.event_id, Reply::Failed(reason)).await;
                return;
            }
        };
        let limits = self.deps.limits.effective(&self.settings);
        let now = OffsetDateTime::now_utc();
        let outcome = match done.placement {
            Placement::Back => self.queue.push_back(batch.tracks, &done.user, now, &limits),
            Placement::Next => self.queue.push_next(batch.tracks, &done.user, now, &limits),
            Placement::Now => self.queue.play_now(batch.tracks, &done.user, now, &limits),
        };
        if !outcome.added.is_empty() && self.in_call() {
            let input = match self.player.state() {
                PlayerState::Idle | PlayerState::Halted => PlayerInput::Play,
                _ => PlayerInput::QueueChanged,
            };
            // Neither input is refused.
            let _ = self.feed(input).await;
        }
        let first_id = outcome.added.first().copied();
        let first = first_id.and_then(|id| {
            self.queue
                .current()
                .into_iter()
                .chain(self.queue.upcoming())
                .find(|e| e.id == id)
                .map(TrackView::from_entry)
        });
        let position = first_id.and_then(|id| {
            self.queue
                .upcoming()
                .position(|e| e.id == id)
                .map(|i| i + 1)
        });
        let reply = Reply::Added {
            playlist: batch.playlist,
            first,
            count: outcome.added.len(),
            dropped: outcome.dropped + batch.dropped,
            reason: outcome.reason.or(batch.reason),
            position,
        };
        self.reply(&done.event_id, reply).await;
    }

    /// Answers a command event.
    pub(super) async fn reply(&self, event_id: &str, reply: Reply) {
        self.deps.chat.reply(&self.room, event_id, reply).await;
    }
}
