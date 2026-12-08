// SPDX-License-Identifier: AGPL-3.0-or-later

//! The room actor: its state and its event loop.

use std::future::pending;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use canens_audio::{Driver, DriverEvent, DriverHandle};
use canens_core::{
    EntryId, Player, PlayerEffect, PlayerError, PlayerInput, PlayerNotice, PlayerState, Queue,
    Reply, RoomKey, RoomSettings, TrackView, sanitize_title,
};
use canens_store::RoomState;
use canens_voice::{VoiceError, VoiceEvent, VoiceSession};
use time::OffsetDateTime;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, mpsc, watch};

use super::RoomMsg;
use super::ports::RoomDeps;
use super::resolver::{Done, Placement, Resolver};

/// A joined call with its playback driver.
pub(super) struct Call {
    /// Only touched when leaving; the mutex makes the actor `Sync`, which a
    /// session need not be.
    session: Mutex<Box<dyn VoiceSession>>,
    driver: DriverHandle,
    events: mpsc::Receiver<DriverEvent>,
    voice: broadcast::Receiver<VoiceEvent>,
}

/// What happened in the call.
enum CallStep {
    Driver(Option<DriverEvent>),
    Voice(Result<VoiceEvent, RecvError>),
}

/// What woke the actor.
enum Step {
    Msg(Option<RoomMsg>),
    Call(CallStep),
    Resolved(Option<Done>),
}

/// Waits for the next event of the call; never finishes without one.
async fn call_event(call: Option<&mut Call>) -> CallStep {
    let Some(call) = call else {
        return pending().await;
    };
    tokio::select! {
        event = call.events.recv() => CallStep::Driver(event),
        event = call.voice.recv() => CallStep::Voice(event),
    }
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
    /// Bumped whenever the bot leaves the call; resolve results of an older
    /// generation are dropped.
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
            let step = tokio::select! {
                msg = rx.recv() => Step::Msg(msg),
                step = call_event(self.call.as_mut()) => Step::Call(step),
                done = self.resolver.done.recv() => Step::Resolved(done),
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
                    self.call_lost().await;
                }
                Step::Call(CallStep::Voice(event)) => self.voice_event(event).await,
                Step::Resolved(Some(done)) => self.resolved(done).await,
            }
        }
        self.leave_call().await;
    }

    /// Joins the room's call unless the bot is in it already.
    pub(super) async fn ensure_call(&mut self) -> Result<(), String> {
        if self.call.is_some() {
            return Ok(());
        }
        let session = self.deps.voice.join(&self.room).await.map_err(|e| {
            if let VoiceError::Failed(_) = e {
                tracing::warn!(room = %self.room.as_str(), error = %e, "could not join the call");
                "could not join the call; try again later".to_owned()
            } else {
                e.to_string()
            }
        })?;
        let (driver, events) = Driver::spawn(
            self.deps.driver.clone(),
            Arc::clone(&self.deps.source),
            session.audio_sink(),
        );
        // The driver's gain starts at 100 %.
        driver.apply(vec![PlayerEffect::Volume(self.player.volume())]);
        let voice = session.events();
        self.call = Some(Call {
            session: Mutex::new(session),
            driver,
            events,
            voice,
        });
        Ok(())
    }

    /// Whether the bot is in the call.
    pub(super) fn in_call(&self) -> bool {
        self.call.is_some()
    }

    /// Stops the driver and leaves the call, if the bot is in one.
    pub(super) async fn leave_call(&mut self) {
        // Links still being resolved belong to the call that is ending.
        self.generation = self.generation.wrapping_add(1);
        let Some(call) = self.call.take() else {
            return;
        };
        let Call {
            session,
            driver,
            events,
            voice,
        } = call;
        // The driver must not wait on a full event channel while it stops.
        drop(events);
        drop(voice);
        driver.shutdown().await;
        let session = session.into_inner().unwrap_or_else(PoisonError::into_inner);
        if let Err(e) = session.leave().await {
            tracing::warn!(room = %self.room.as_str(), error = %e, "could not leave the call");
        }
    }

    /// The call is gone: stop playback but keep the queue.
    async fn call_lost(&mut self) {
        self.leave_call().await;
        // Nothing to carry out without a driver.
        let _ = self.player.handle(&mut self.queue, PlayerInput::Stop);
    }

    async fn voice_event(&mut self, event: Result<VoiceEvent, RecvError>) {
        match event {
            Ok(VoiceEvent::Participants(_)) | Err(RecvError::Lagged(_)) => {}
            Ok(VoiceEvent::Ended { reason }) => {
                tracing::info!(room = %self.room.as_str(), %reason, "call ended");
                self.call_lost().await;
            }
            Err(RecvError::Closed) => self.call_lost().await,
        }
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
