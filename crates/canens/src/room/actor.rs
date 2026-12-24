// SPDX-License-Identifier: AGPL-3.0-or-later

//! The room actor: its state and its event loop.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use canens_audio::DriverEvent;
use canens_core::{
    EntryId, Player, PlayerEffect, PlayerError, PlayerInput, PlayerNotice, PlayerState, Queue,
    Reply, RoomKey, RoomSettings, TrackView, UserId, sanitize_title,
};
use canens_store::RoomState;
use time::OffsetDateTime;
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinError, JoinSet};

use super::persist::paused_player;
use super::ports::{GaugeShare, RoomDeps};
use super::resolver::{Answer, Done, Placement, Resolver};
use super::router::SAVE_EVERY;
use super::search::OpenList;
use super::voice::{Call, CallStep, Timer, call_event, call_timer, until};
use super::{Resume, RoomMsg};

/// Entries in the queue, the current one included.
fn queued_total(queue: &Queue) -> i64 {
    i64::try_from(queue.len_upcoming() + usize::from(queue.current().is_some())).unwrap_or(i64::MAX)
}

/// What woke the actor.
enum Step {
    Msg(Option<RoomMsg>),
    Call(CallStep),
    Timer(Timer),
    Resolved(Option<Done>),
    ListsOver,
    Reacted(Result<(), JoinError>),
    Save,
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
    /// The entry whose pending start the reply to its command has told already.
    pub(super) told: Option<EntryId>,
    /// The command that made the bot join, until something plays. Its result
    /// continues the queue.
    pub(super) joined_by: Option<String>,
    /// An entry that loaded while `joined_by` was set, announced once it plays.
    held: Option<EntryId>,
    pub(super) call: Option<Call>,
    pub(super) resolver: Resolver,
    /// The search results that each user can pick from.
    pub(super) lists: HashMap<UserId, OpenList>,
    /// Tasks that put reactions on the lists and take them away.
    pub(super) reactions: JoinSet<()>,
    /// Bumped by `stop` and `leave`; tracks of an older generation are
    /// dropped. Automatic exits keep the queue, so they keep results too.
    pub(super) generation: u64,
    /// What the store holds for this room, as far as the actor knows.
    pub(super) saved: RoomState,
    /// Whether this start follows a restart or a crash.
    resume: Resume,
    /// This room's share of the queued-entries gauge.
    queued: GaugeShare,
}

impl RoomActor {
    /// Builds the actor and the receiver of its settings.
    pub(super) fn new(
        room: RoomKey,
        state: Option<RoomState>,
        deps: RoomDeps,
        resume: Resume,
    ) -> (Self, watch::Receiver<RoomSettings>) {
        let saved = state.unwrap_or_else(|| RoomState {
            queue: Queue::with_history_cap(deps.limits.history),
            position: Duration::ZERO,
            volume: deps.playback.default_volume,
            settings: RoomSettings::default(),
            was_playing: false,
        });
        let mut queue = saved.queue.clone();
        let volume = saved.volume;
        let settings = saved.settings.clone();
        // A track left half done waits paused where it was, as after an
        // exit from a call.
        let player = (!saved.position.is_zero())
            .then(|| paused_player(&mut queue, volume, saved.position))
            .flatten()
            .unwrap_or_else(|| Player::new(volume));
        let queued = GaugeShare::new(deps.metrics.queued_entries.clone(), queued_total(&queue));
        let (settings_tx, settings_rx) = watch::channel(settings.clone());
        let resolver = Resolver::spawn(Arc::clone(&deps.registry), deps.store.clone());
        let actor = Self {
            room,
            deps,
            queue,
            player,
            settings,
            settings_tx,
            icy: None,
            told: None,
            joined_by: None,
            held: None,
            call: None,
            resolver,
            lists: HashMap::new(),
            reactions: JoinSet::new(),
            generation: 0,
            saved,
            resume,
            queued,
        };
        (actor, settings_rx)
    }

    /// Runs until `Shutdown` or until every sender is gone.
    pub(super) async fn run(mut self, mut rx: mpsc::Receiver<RoomMsg>) {
        if self.resume != Resume::No {
            self.resume_after_restart(self.resume).await;
        }
        self.persist().await;
        let mut save_tick =
            tokio::time::interval_at(tokio::time::Instant::now() + SAVE_EVERY, SAVE_EVERY);
        save_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            // Biased: everything that happened comes before a timer, so a
            // participant who just returned beats the alone deadline. Call
            // events come first so that a barrier command sees them handled.
            let deadlines = self.call.as_ref().map_or((None, None), Call::deadlines);
            let lists_over = self.lists.values().map(|list| list.deadline).min();
            let step = tokio::select! {
                biased;
                step = call_event(self.call.as_mut()) => Step::Call(step),
                msg = rx.recv() => Step::Msg(msg),
                done = self.resolver.done.recv() => Step::Resolved(done),
                timer = call_timer(deadlines) => Step::Timer(timer),
                () = until(lists_over) => Step::ListsOver,
                Some(ended) = self.reactions.join_next() => Step::Reacted(ended),
                _ = save_tick.tick() => Step::Save,
            };
            match step {
                Step::Msg(Some(RoomMsg::Command {
                    event_id,
                    actor,
                    rules,
                    command,
                    private,
                    received,
                })) => {
                    self.command(&event_id, &actor, &rules, command, private, received)
                        .await;
                }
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
                Step::ListsOver => self.expire_lists().await,
                Step::Reacted(ended) => {
                    if let Err(e) = ended {
                        tracing::error!(room = %self.room.as_str(), error = %e, "the reactions of a list failed");
                    }
                }
                Step::Save => self.persist_position().await,
            }
            self.refresh_idle();
            self.queued.set(queued_total(&self.queue));
            self.persist().await;
        }
        // Saved before leaving, so a shutdown keeps `was_playing` as it was
        // and the bot comes back after the restart.
        self.persist().await;
        self.persist_position().await;
        self.leave_call().await;
    }

    /// Feeds one input to the player and carries out the effects.
    pub(super) async fn feed(&mut self, input: PlayerInput) -> Result<(), PlayerError> {
        let effects = self.player.handle(&mut self.queue, input)?;
        if !self.in_call() {
            // No driver takes the effects, so the next join has to start the track.
            self.rest();
        }
        if self.busy() {
            self.joined_by = None;
        }
        self.carry_out(effects).await;
        if self.busy()
            && let Some(id) = self.held.take()
        {
            self.announce(PlayerNotice::NowPlaying(id)).await;
        }
        Ok(())
    }

    /// Hands effects to the driver, then posts the notices among them.
    async fn carry_out(&mut self, effects: Vec<PlayerEffect>) {
        let (notices, effects): (Vec<_>, Vec<_>) = effects
            .into_iter()
            .partition(|e| matches!(e, PlayerEffect::Notice(_)));
        if effects
            .iter()
            .any(|e| matches!(e, PlayerEffect::Start { .. }))
        {
            self.told = None;
            self.held = None;
        }
        if effects
            .iter()
            .any(|e| matches!(e, PlayerEffect::Restart { .. }))
        {
            self.drop_held();
        }
        if let Some(call) = &self.call {
            call.driver.apply(effects);
        }
        for notice in notices {
            if let PlayerEffect::Notice(notice) = notice {
                self.announce(notice).await;
            }
        }
    }

    /// Drops the held announcement along with the audio that was loaded for it.
    /// The track is announced when its new audio starts.
    pub(super) fn drop_held(&mut self) {
        if self.held.take().is_some() {
            self.player.announce_again();
        }
    }

    async fn announce(&mut self, notice: PlayerNotice) {
        let reply = match notice {
            PlayerNotice::NowPlaying(id) => {
                if self.joined_by.is_some() {
                    self.held = Some(id);
                    return;
                }
                if self.told.take() == Some(id) {
                    return;
                }
                let Some(entry) = self.queue.current().filter(|e| e.id == id) else {
                    return;
                };
                Reply::Started(TrackView::from_entry(entry))
            }
            PlayerNotice::TrackFailed { entry, reason } => {
                let title = self
                    .queue
                    .history()
                    .chain(self.queue.upcoming())
                    .chain(self.queue.current())
                    .find(|e| e.id == entry)
                    .map_or_else(|| "a track".to_owned(), |e| TrackView::from_entry(e).title);
                self.deps.metrics.track_failures.inc();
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

    /// Whether the player plays or is about to.
    pub(super) fn busy(&self) -> bool {
        matches!(
            self.player.state(),
            PlayerState::Loading { .. } | PlayerState::Playing { .. }
        )
    }

    /// Continues the queue if the command `event_id` made the bot join and
    /// nothing has played since.
    pub(super) async fn go_on_after(&mut self, event_id: &str) {
        if self.joined_by.as_deref() == Some(event_id) {
            self.joined_by = None;
            // Play never fails.
            let _ = self.feed(PlayerInput::Play).await;
        }
    }

    /// Queues resolved tracks or shows search results, and answers the command
    /// that asked for them.
    async fn resolved(&mut self, done: Done) {
        let tracks = match done.answer {
            Answer::Tracks(tracks) => tracks,
            // `stop` and `leave` drop no search, because it queues nothing.
            Answer::Results(Ok(tracks)) => {
                self.show_results(&done.event_id, done.user, done.placement, tracks)
                    .await;
                return;
            }
            Answer::Results(Err(reason)) => {
                self.reply(&done.event_id, Reply::Failed(reason)).await;
                return;
            }
        };
        if done.generation != self.generation {
            tracing::debug!(room = %self.room.as_str(), "dropped a stale resolve result");
            if let Some(list) = &done.list {
                self.say_expired(list).await;
            }
            return;
        }
        let batch = match tracks {
            Ok(batch) => batch,
            Err(reason) => {
                self.go_on_after(&done.event_id).await;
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
        if !outcome.added.is_empty() && (self.in_call() || self.paused()) {
            let input = match self.player.state() {
                PlayerState::Idle | PlayerState::Halted => PlayerInput::Play,
                _ => PlayerInput::QueueChanged,
            };
            // Neither input is refused.
            let _ = self.feed(input).await;
        }
        self.go_on_after(&done.event_id).await;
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
        // Without a playlist name the reply names the first track, and in a
        // call a track with no position has just been started.
        if batch.playlist.is_none() && self.in_call() && first_id.is_some() && position.is_none() {
            self.told = first_id;
        }
        let reply = Reply::Added {
            playlist: batch.playlist,
            first,
            count: outcome.added.len(),
            dropped: outcome.dropped + batch.dropped,
            reason: outcome.reason.or(batch.reason),
            position,
        };
        match &done.list {
            Some(list) => self.deps.chat.edit(&self.room, list, reply).await,
            None => {
                self.reply(&done.event_id, reply).await;
            }
        }
    }

    /// Answers a command event. Returns the ID of the answer, if it has text
    /// and was sent.
    pub(super) async fn reply(&self, event_id: &str, reply: Reply) -> Option<String> {
        self.deps.chat.reply(&self.room, event_id, reply).await
    }
}
