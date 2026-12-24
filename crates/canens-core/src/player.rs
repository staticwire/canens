// SPDX-License-Identifier: AGPL-3.0-or-later

//! The player state machine.
//!
//! [`Player::handle`] is a pure function of the current state, the queue and
//! one input: it returns effects for the audio driver to carry out and never
//! performs I/O. The driver feeds back what happened (`Started`, `Position`,
//! `Ended`, `Failed`).
//!
//! Events that refer to an entry which is no longer the one playing (stale
//! events from a pipeline that was just replaced) are ignored.

use std::time::Duration;

use thiserror::Error;

use crate::{EntryId, Queue, QueueEntry, Repeat, SeekTo};

/// How long before the end of a track the next one is prefetched.
pub const PREFETCH_BEFORE_END: Duration = Duration::from_secs(20);

/// After this many tracks in a row fail, the player halts.
pub const MAX_CONSECUTIVE_FAILURES: u32 = 3;

/// Highest allowed volume, in percent.
const MAX_VOLUME: u8 = 150;

/// Where the player is in the life of the current track.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlayerState {
    /// Nothing is playing.
    Idle,
    /// The stream for `entry` is being opened, to play from `from`.
    Loading {
        /// Entry being loaded.
        entry: EntryId,
        /// Offset playback starts at.
        from: Duration,
    },
    /// `entry` is playing.
    Playing {
        /// Entry playing.
        entry: EntryId,
    },
    /// `entry` is paused at `at`.
    Paused {
        /// Entry paused.
        entry: EntryId,
        /// Position it was paused at.
        at: Duration,
    },
    /// Stopped after repeated failures; waits for an explicit `Play`.
    Halted,
}

/// Something that happened, fed to [`Player::handle`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlayerInput {
    /// Start (or continue) playing the queue.
    Play,
    /// Pause the current track.
    Pause,
    /// Resume a paused track.
    Resume,
    /// Move within the current track.
    Seek(SeekTo),
    /// Stop playback. The caller clears the queue with `Queue::stop`.
    Stop,
    /// The queue was changed from outside (skip, remove, add, ...).
    QueueChanged,
    /// Set the volume in percent; clamped to 0..=150.
    SetVolume(u8),
    /// The driver started producing audio for `entry`.
    Started {
        /// Entry that started.
        entry: EntryId,
    },
    /// Playback position report.
    Position {
        /// Entry the position belongs to.
        entry: EntryId,
        /// Position in the track.
        at: Duration,
    },
    /// The stream of `entry` reached its end.
    Ended {
        /// Entry that ended.
        entry: EntryId,
    },
    /// The stream of `entry` failed.
    Failed {
        /// Entry that failed.
        entry: EntryId,
        /// Why; for the room's notice, never contains URLs or secrets.
        reason: String,
    },
}

/// An action for the audio driver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlayerEffect {
    /// Open `entry` and play it from `from`, replacing any running pipeline.
    Start {
        /// Entry to play.
        entry: QueueEntry,
        /// Offset to start at.
        from: Duration,
    },
    /// Stop the running pipeline.
    Halt,
    /// Hold the pipeline without dropping it.
    Suspend,
    /// Release a held pipeline.
    Unsuspend,
    /// Reopen the current track at a new offset.
    Restart {
        /// Offset to start at.
        from: Duration,
    },
    /// Mute or unmute output (live streams cannot be paused).
    Mute(bool),
    /// Apply a new volume in percent.
    Volume(u8),
    /// Warm up the next entry.
    Prefetch(QueueEntry),
    /// Tell the room something.
    Notice(PlayerNotice),
}

/// A message for the room.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlayerNotice {
    /// This entry is now playing.
    NowPlaying(EntryId),
    /// This entry could not be played.
    TrackFailed {
        /// Entry that failed.
        entry: EntryId,
        /// Why it failed.
        reason: String,
    },
    /// Too many tracks failed in a row; playback is halted.
    PausedAfterFailures,
    /// The queue ran out.
    QueueFinished,
}

/// A command the player refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum PlayerError {
    /// Nothing is playing.
    #[error("nothing is playing")]
    NothingPlaying,
    /// Resume was requested but playback is not paused.
    #[error("playback is not paused")]
    NotPaused,
    /// Pause was requested but playback is already paused.
    #[error("playback is already paused")]
    AlreadyPaused,
    /// The current track is a live stream.
    #[error("this track cannot be seeked")]
    NotSeekable,
    /// The seek target is past the end of the track.
    #[error("seek position is past the end of the track")]
    SeekOutOfRange,
}

/// The player state machine.
#[derive(Debug, Clone)]
pub struct Player {
    state: PlayerState,
    position: Duration,
    volume: u8,
    failures: u32,
    /// Entry for which a prefetch of its successor was already requested.
    prefetched: Option<EntryId>,
    /// Whether the current entry was already announced as now playing.
    announced: bool,
    /// Whether a live stream is muted in place of a pause.
    muted: bool,
}

impl Player {
    /// Creates an idle player; `volume` is clamped to 0..=150.
    #[must_use]
    pub fn new(volume: u8) -> Self {
        Self {
            state: PlayerState::Idle,
            position: Duration::ZERO,
            volume: volume.min(MAX_VOLUME),
            failures: 0,
            prefetched: None,
            announced: false,
            muted: false,
        }
    }

    /// Current state.
    #[must_use]
    pub fn state(&self) -> &PlayerState {
        &self.state
    }

    /// Last reported position in the current track.
    #[must_use]
    pub fn position(&self) -> Duration {
        self.position
    }

    /// Current volume in percent.
    #[must_use]
    pub fn volume(&self) -> u8 {
        self.volume
    }

    /// Makes the next `Started` of the current entry announce it again.
    pub fn announce_again(&mut self) {
        self.announced = false;
    }

    /// Applies one input and returns the effects to carry out.
    pub fn handle(
        &mut self,
        queue: &mut Queue,
        input: PlayerInput,
    ) -> Result<Vec<PlayerEffect>, PlayerError> {
        match input {
            PlayerInput::Play => Ok(self.play(queue)),
            PlayerInput::Pause => self.pause(queue),
            PlayerInput::Resume => self.resume(),
            PlayerInput::Seek(to) => self.seek(queue, to),
            PlayerInput::Stop => {
                self.go_idle();
                self.failures = 0;
                Ok(vec![PlayerEffect::Halt])
            }
            PlayerInput::QueueChanged => Ok(self.queue_changed(queue)),
            PlayerInput::SetVolume(v) => {
                self.volume = v.min(MAX_VOLUME);
                Ok(vec![PlayerEffect::Volume(self.volume)])
            }
            PlayerInput::Started { entry } => Ok(self.started(queue, entry)),
            PlayerInput::Position { entry, at } => Ok(self.position_update(queue, entry, at)),
            PlayerInput::Ended { entry } => Ok(self.ended(queue, entry)),
            PlayerInput::Failed { entry, reason } => Ok(self.failed(queue, entry, reason)),
        }
    }

    fn active_entry(&self) -> Option<EntryId> {
        match self.state {
            PlayerState::Loading { entry, .. }
            | PlayerState::Playing { entry }
            | PlayerState::Paused { entry, .. } => Some(entry),
            PlayerState::Idle | PlayerState::Halted => None,
        }
    }

    /// Whether `entry` is both what the player plays and what the queue
    /// considers current. Anything else is a stale event.
    fn is_current(&self, queue: &Queue, entry: EntryId) -> bool {
        self.active_entry() == Some(entry) && queue.current().map(|e| e.id) == Some(entry)
    }

    fn go_idle(&mut self) {
        self.state = PlayerState::Idle;
        self.position = Duration::ZERO;
        self.prefetched = None;
        self.announced = false;
        self.muted = false;
    }

    fn start(&mut self, entry: QueueEntry) -> PlayerEffect {
        self.state = PlayerState::Loading {
            entry: entry.id,
            from: Duration::ZERO,
        };
        self.position = Duration::ZERO;
        self.prefetched = None;
        self.announced = false;
        self.muted = false;
        PlayerEffect::Start {
            entry,
            from: Duration::ZERO,
        }
    }

    /// Starts `next`, or halts with `QueueFinished` when there is none.
    /// `effects` (such as a failure notice) are returned ahead of the new start.
    fn start_or_finish(
        &mut self,
        next: Option<QueueEntry>,
        mut effects: Vec<PlayerEffect>,
    ) -> Vec<PlayerEffect> {
        if let Some(entry) = next {
            effects.push(self.start(entry));
        } else {
            self.go_idle();
            effects.insert(0, PlayerEffect::Halt);
            effects.push(PlayerEffect::Notice(PlayerNotice::QueueFinished));
        }
        effects
    }

    fn play(&mut self, queue: &mut Queue) -> Vec<PlayerEffect> {
        match self.state {
            PlayerState::Idle | PlayerState::Halted => {
                self.failures = 0;
                let next = queue
                    .current()
                    .cloned()
                    .or_else(|| queue.advance().cloned());
                if let Some(entry) = next {
                    vec![self.start(entry)]
                } else {
                    self.go_idle();
                    Vec::new()
                }
            }
            PlayerState::Paused { .. } => self.resume().unwrap_or_default(),
            PlayerState::Loading { .. } | PlayerState::Playing { .. } => Vec::new(),
        }
    }

    fn pause(&mut self, queue: &Queue) -> Result<Vec<PlayerEffect>, PlayerError> {
        let entry = self.active_entry().ok_or(PlayerError::NothingPlaying)?;
        let live = queue.current().is_some_and(|e| e.track.is_live);
        if live {
            if self.muted {
                return Err(PlayerError::AlreadyPaused);
            }
            self.muted = true;
            return Ok(vec![PlayerEffect::Mute(true)]);
        }
        if matches!(self.state, PlayerState::Paused { .. }) {
            return Err(PlayerError::AlreadyPaused);
        }
        self.state = PlayerState::Paused {
            entry,
            at: self.position,
        };
        Ok(vec![PlayerEffect::Suspend])
    }

    fn resume(&mut self) -> Result<Vec<PlayerEffect>, PlayerError> {
        let entry = self.active_entry().ok_or(PlayerError::NothingPlaying)?;
        if self.muted {
            self.muted = false;
            return Ok(vec![PlayerEffect::Mute(false)]);
        }
        if matches!(self.state, PlayerState::Paused { .. }) {
            self.state = PlayerState::Playing { entry };
            return Ok(vec![PlayerEffect::Unsuspend]);
        }
        Err(PlayerError::NotPaused)
    }

    /// Seeking reopens the stream, so it also resumes a paused track.
    fn seek(&mut self, queue: &Queue, to: SeekTo) -> Result<Vec<PlayerEffect>, PlayerError> {
        let entry = self.active_entry().ok_or(PlayerError::NothingPlaying)?;
        let current = queue.current().ok_or(PlayerError::NothingPlaying)?;
        if current.track.is_live {
            return Err(PlayerError::NotSeekable);
        }
        let target = match to {
            SeekTo::Absolute(at) => at,
            SeekTo::Forward(by) => self.position.saturating_add(by),
            SeekTo::Back(by) => self.position.saturating_sub(by),
        };
        if current.track.duration.is_some_and(|d| target >= d) {
            return Err(PlayerError::SeekOutOfRange);
        }
        self.state = PlayerState::Loading {
            entry,
            from: target,
        };
        self.position = target;
        Ok(vec![PlayerEffect::Restart { from: target }])
    }

    fn queue_changed(&mut self, queue: &mut Queue) -> Vec<PlayerEffect> {
        if self.state == PlayerState::Halted {
            return Vec::new();
        }
        let next = queue
            .current()
            .cloned()
            .or_else(|| queue.advance().cloned());
        match next {
            Some(entry) if self.active_entry() == Some(entry.id) => Vec::new(),
            Some(entry) => vec![self.start(entry)],
            None if self.active_entry().is_some() => {
                self.go_idle();
                vec![PlayerEffect::Halt]
            }
            None => Vec::new(),
        }
    }

    fn started(&mut self, queue: &Queue, entry: EntryId) -> Vec<PlayerEffect> {
        if !self.is_current(queue, entry) {
            return Vec::new();
        }
        match self.state {
            PlayerState::Loading { .. } => self.state = PlayerState::Playing { entry },
            // The user paused while the track was loading: the pause holds.
            // Playing: paused and resumed while loading; `announced` keeps a
            // repeated event from announcing twice.
            PlayerState::Paused { .. } | PlayerState::Playing { .. } => {}
            PlayerState::Idle | PlayerState::Halted => return Vec::new(),
        }
        self.failures = 0;
        if self.announced {
            return Vec::new();
        }
        self.announced = true;
        vec![PlayerEffect::Notice(PlayerNotice::NowPlaying(entry))]
    }

    fn position_update(
        &mut self,
        queue: &Queue,
        entry: EntryId,
        at: Duration,
    ) -> Vec<PlayerEffect> {
        if !self.is_current(queue, entry) {
            return Vec::new();
        }
        // Only a playing pipeline reports a trustworthy position; a late
        // report from a replaced pipeline must not overwrite a seek target.
        if !matches!(self.state, PlayerState::Playing { .. }) {
            return Vec::new();
        }
        self.position = at;
        if self.prefetched == Some(entry) {
            return Vec::new();
        }
        let Some(current) = queue.current() else {
            return Vec::new();
        };
        let Some(duration) = current.track.duration else {
            return Vec::new();
        };
        if current.track.is_live
            || queue.repeat() == Repeat::Track
            || at < duration.saturating_sub(PREFETCH_BEFORE_END)
        {
            return Vec::new();
        }
        let Some(next) = queue.upcoming().next().cloned() else {
            return Vec::new();
        };
        self.prefetched = Some(entry);
        vec![PlayerEffect::Prefetch(next)]
    }

    fn ended(&mut self, queue: &mut Queue, entry: EntryId) -> Vec<PlayerEffect> {
        if !self.is_current(queue, entry) {
            return Vec::new();
        }
        let next = queue.advance().cloned();
        self.start_or_finish(next, Vec::new())
    }

    fn failed(&mut self, queue: &mut Queue, entry: EntryId, reason: String) -> Vec<PlayerEffect> {
        if !self.is_current(queue, entry) {
            return Vec::new();
        }
        self.failures += 1;
        let failed = PlayerEffect::Notice(PlayerNotice::TrackFailed { entry, reason });

        // Repeat::Track would hand the failed entry straight back; archive it
        // instead, then restore the mode.
        let repeat = queue.repeat();
        if repeat == Repeat::Track {
            queue.set_repeat(Repeat::Off);
        }
        let next = queue.advance().cloned();
        queue.set_repeat(repeat);

        if self.failures >= MAX_CONSECUTIVE_FAILURES {
            self.go_idle();
            self.state = PlayerState::Halted;
            return vec![
                PlayerEffect::Halt,
                failed,
                PlayerEffect::Notice(PlayerNotice::PausedAfterFailures),
            ];
        }
        self.start_or_finish(next, vec![failed])
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use time::OffsetDateTime;

    use super::*;
    use crate::{Limits, Queue, Repeat, SeekTo, Source, TrackRef, UserId};

    const A: EntryId = EntryId(0);
    const B: EntryId = EntryId(1);
    const C: EntryId = EntryId(2);

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn track(locator: &str, duration: Option<Duration>, live: bool) -> TrackRef {
        TrackRef {
            source: Source::Youtube,
            locator: locator.to_owned(),
            title: None,
            artist: None,
            duration,
            is_live: live,
            original_url: None,
        }
    }

    fn queue_of(tracks: Vec<TrackRef>) -> Queue {
        let mut q = Queue::new();
        for (i, t) in tracks.into_iter().enumerate() {
            let who = UserId::parse(&format!("@u{i}:example.org")).unwrap();
            q.push_back(
                vec![t],
                &who,
                OffsetDateTime::UNIX_EPOCH,
                &Limits::default(),
            );
        }
        q
    }

    fn abc() -> Queue {
        queue_of(vec![
            track("a", Some(secs(200)), false),
            track("b", Some(secs(200)), false),
            track("c", Some(secs(200)), false),
        ])
    }

    fn started(q: &mut Queue) -> Player {
        let mut p = Player::new(100);
        p.handle(q, PlayerInput::Play).unwrap();
        p.handle(q, PlayerInput::Started { entry: A }).unwrap();
        p
    }

    fn start_ids(effects: &[PlayerEffect]) -> Vec<(EntryId, Duration)> {
        effects
            .iter()
            .filter_map(|e| match e {
                PlayerEffect::Start { entry, from } => Some((entry.id, *from)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn play_from_idle_starts_current() {
        let mut q = abc();
        let mut p = Player::new(100);
        let fx = p.handle(&mut q, PlayerInput::Play).unwrap();
        assert_eq!(start_ids(&fx), vec![(A, Duration::ZERO)]);
        assert_eq!(fx.len(), 1);
        assert_eq!(
            p.state(),
            &PlayerState::Loading {
                entry: A,
                from: Duration::ZERO
            }
        );
    }

    #[test]
    fn play_with_empty_queue_does_nothing() {
        let mut q = Queue::new();
        let mut p = Player::new(100);
        assert_eq!(p.handle(&mut q, PlayerInput::Play).unwrap(), vec![]);
        assert_eq!(p.state(), &PlayerState::Idle);
    }

    #[test]
    fn started_emits_now_playing() {
        let mut q = abc();
        let mut p = Player::new(100);
        p.handle(&mut q, PlayerInput::Play).unwrap();
        let fx = p.handle(&mut q, PlayerInput::Started { entry: A }).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Notice(PlayerNotice::NowPlaying(A))]);
        assert_eq!(p.state(), &PlayerState::Playing { entry: A });
    }

    #[test]
    fn ended_advances_and_starts_next() {
        let mut q = abc();
        let mut p = started(&mut q);
        let fx = p.handle(&mut q, PlayerInput::Ended { entry: A }).unwrap();
        assert_eq!(start_ids(&fx), vec![(B, Duration::ZERO)]);
        assert_eq!(p.position(), Duration::ZERO);
        p.handle(&mut q, PlayerInput::Started { entry: B }).unwrap();
        p.handle(&mut q, PlayerInput::Ended { entry: B }).unwrap();
        p.handle(&mut q, PlayerInput::Started { entry: C }).unwrap();
        let fx = p.handle(&mut q, PlayerInput::Ended { entry: C }).unwrap();
        assert_eq!(
            fx,
            vec![
                PlayerEffect::Halt,
                PlayerEffect::Notice(PlayerNotice::QueueFinished)
            ]
        );
        assert_eq!(p.state(), &PlayerState::Idle);
    }

    #[test]
    fn ended_with_repeat_track_restarts_same() {
        let mut q = abc();
        let mut p = started(&mut q);
        q.set_repeat(Repeat::Track);
        let fx = p.handle(&mut q, PlayerInput::Ended { entry: A }).unwrap();
        assert_eq!(start_ids(&fx), vec![(A, Duration::ZERO)]);
        // The restarted track is announced again.
        let fx = p.handle(&mut q, PlayerInput::Started { entry: A }).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Notice(PlayerNotice::NowPlaying(A))]);
    }

    #[test]
    fn pause_resume() {
        let mut q = abc();
        let mut p = started(&mut q);
        p.handle(
            &mut q,
            PlayerInput::Position {
                entry: A,
                at: secs(10),
            },
        )
        .unwrap();
        assert_eq!(
            p.handle(&mut q, PlayerInput::Resume),
            Err(PlayerError::NotPaused)
        );
        let fx = p.handle(&mut q, PlayerInput::Pause).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Suspend]);
        assert_eq!(
            p.state(),
            &PlayerState::Paused {
                entry: A,
                at: secs(10)
            }
        );
        assert_eq!(
            p.handle(&mut q, PlayerInput::Pause),
            Err(PlayerError::AlreadyPaused)
        );
        let fx = p.handle(&mut q, PlayerInput::Resume).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Unsuspend]);
        assert_eq!(p.state(), &PlayerState::Playing { entry: A });
    }

    #[test]
    fn pause_and_resume_without_track_fail() {
        let mut q = Queue::new();
        let mut p = Player::new(100);
        assert_eq!(
            p.handle(&mut q, PlayerInput::Pause),
            Err(PlayerError::NothingPlaying)
        );
        assert_eq!(
            p.handle(&mut q, PlayerInput::Resume),
            Err(PlayerError::NothingPlaying)
        );
    }

    #[test]
    fn pause_on_live_mutes() {
        let mut q = queue_of(vec![track("live", None, true)]);
        let mut p = started(&mut q);
        let fx = p.handle(&mut q, PlayerInput::Pause).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Mute(true)]);
        assert_eq!(p.state(), &PlayerState::Playing { entry: A });
        assert_eq!(
            p.handle(&mut q, PlayerInput::Pause),
            Err(PlayerError::AlreadyPaused)
        );
        let fx = p.handle(&mut q, PlayerInput::Resume).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Mute(false)]);
        assert_eq!(
            p.handle(&mut q, PlayerInput::Resume),
            Err(PlayerError::NotPaused)
        );
    }

    #[test]
    fn seek_absolute_forward_back() {
        let mut q = abc();
        let mut p = started(&mut q);
        p.handle(
            &mut q,
            PlayerInput::Position {
                entry: A,
                at: secs(30),
            },
        )
        .unwrap();
        let fx = p
            .handle(&mut q, PlayerInput::Seek(SeekTo::Forward(secs(15))))
            .unwrap();
        assert_eq!(fx, vec![PlayerEffect::Restart { from: secs(45) }]);
        assert_eq!(
            p.state(),
            &PlayerState::Loading {
                entry: A,
                from: secs(45)
            }
        );
        assert_eq!(p.position(), secs(45));
        // The restart is not announced as a new track.
        let fx = p.handle(&mut q, PlayerInput::Started { entry: A }).unwrap();
        assert_eq!(fx, vec![]);
        let fx = p
            .handle(&mut q, PlayerInput::Seek(SeekTo::Back(secs(60))))
            .unwrap();
        assert_eq!(
            fx,
            vec![PlayerEffect::Restart {
                from: Duration::ZERO
            }]
        );
        let fx = p
            .handle(&mut q, PlayerInput::Seek(SeekTo::Absolute(secs(100))))
            .unwrap();
        assert_eq!(fx, vec![PlayerEffect::Restart { from: secs(100) }]);
        assert_eq!(
            p.handle(&mut q, PlayerInput::Seek(SeekTo::Absolute(secs(200)))),
            Err(PlayerError::SeekOutOfRange)
        );
        assert_eq!(
            p.handle(&mut q, PlayerInput::Seek(SeekTo::Forward(secs(150)))),
            Err(PlayerError::SeekOutOfRange)
        );
    }

    #[test]
    fn seek_with_unknown_duration_allows_any_absolute() {
        let mut q = queue_of(vec![track("a", None, false)]);
        let mut p = started(&mut q);
        let fx = p
            .handle(&mut q, PlayerInput::Seek(SeekTo::Absolute(secs(99_999))))
            .unwrap();
        assert_eq!(fx, vec![PlayerEffect::Restart { from: secs(99_999) }]);
    }

    #[test]
    fn seek_on_live_refused() {
        let mut q = queue_of(vec![track("live", None, true)]);
        let mut p = started(&mut q);
        assert_eq!(
            p.handle(&mut q, PlayerInput::Seek(SeekTo::Absolute(secs(5)))),
            Err(PlayerError::NotSeekable)
        );
    }

    #[test]
    fn seek_without_track_fails() {
        let mut q = Queue::new();
        let mut p = Player::new(100);
        assert_eq!(
            p.handle(&mut q, PlayerInput::Seek(SeekTo::Absolute(secs(5)))),
            Err(PlayerError::NothingPlaying)
        );
    }

    #[test]
    fn prefetch_once_near_end() {
        let mut q = abc();
        let mut p = started(&mut q);
        let fx = p
            .handle(
                &mut q,
                PlayerInput::Position {
                    entry: A,
                    at: secs(179),
                },
            )
            .unwrap();
        assert_eq!(fx, vec![]);
        let fx = p
            .handle(
                &mut q,
                PlayerInput::Position {
                    entry: A,
                    at: secs(181),
                },
            )
            .unwrap();
        assert!(matches!(
            fx.as_slice(),
            [PlayerEffect::Prefetch(e)] if e.id == B
        ));
        let fx = p
            .handle(
                &mut q,
                PlayerInput::Position {
                    entry: A,
                    at: secs(182),
                },
            )
            .unwrap();
        assert_eq!(fx, vec![]);
    }

    #[test]
    fn no_prefetch_with_repeat_track_or_empty_queue_or_live() {
        let mut q = abc();
        let mut p = started(&mut q);
        q.set_repeat(Repeat::Track);
        let fx = p
            .handle(
                &mut q,
                PlayerInput::Position {
                    entry: A,
                    at: secs(190),
                },
            )
            .unwrap();
        assert_eq!(fx, vec![]);

        let mut q = queue_of(vec![track("a", Some(secs(200)), false)]);
        let mut p = started(&mut q);
        let fx = p
            .handle(
                &mut q,
                PlayerInput::Position {
                    entry: A,
                    at: secs(190),
                },
            )
            .unwrap();
        assert_eq!(fx, vec![]);
    }

    #[test]
    fn three_failures_halt() {
        let mut q = abc();
        let mut p = started(&mut q);
        let fx = p
            .handle(
                &mut q,
                PlayerInput::Failed {
                    entry: A,
                    reason: "x".into(),
                },
            )
            .unwrap();
        assert_eq!(
            fx[0],
            PlayerEffect::Notice(PlayerNotice::TrackFailed {
                entry: A,
                reason: "x".into()
            })
        );
        assert_eq!(start_ids(&fx), vec![(B, Duration::ZERO)]);
        let fx = p
            .handle(
                &mut q,
                PlayerInput::Failed {
                    entry: B,
                    reason: "y".into(),
                },
            )
            .unwrap();
        assert_eq!(start_ids(&fx), vec![(C, Duration::ZERO)]);
        let fx = p
            .handle(
                &mut q,
                PlayerInput::Failed {
                    entry: C,
                    reason: "z".into(),
                },
            )
            .unwrap();
        assert_eq!(
            fx,
            vec![
                PlayerEffect::Halt,
                PlayerEffect::Notice(PlayerNotice::TrackFailed {
                    entry: C,
                    reason: "z".into()
                }),
                PlayerEffect::Notice(PlayerNotice::PausedAfterFailures),
            ]
        );
        assert_eq!(p.state(), &PlayerState::Halted);
    }

    #[test]
    fn play_after_halt_resets_failure_counter() {
        let mut q = queue_of(vec![
            track("a", None, false),
            track("b", None, false),
            track("c", None, false),
            track("d", None, false),
            track("e", None, false),
        ]);
        let mut p = Player::new(100);
        p.handle(&mut q, PlayerInput::Play).unwrap();
        for id in 0..3 {
            p.handle(
                &mut q,
                PlayerInput::Failed {
                    entry: EntryId(id),
                    reason: "r".into(),
                },
            )
            .unwrap();
        }
        assert_eq!(p.state(), &PlayerState::Halted);
        let fx = p.handle(&mut q, PlayerInput::Play).unwrap();
        assert_eq!(start_ids(&fx), vec![(EntryId(3), Duration::ZERO)]);
        // Counter was reset: one more failure does not halt.
        let fx = p
            .handle(
                &mut q,
                PlayerInput::Failed {
                    entry: EntryId(3),
                    reason: "r".into(),
                },
            )
            .unwrap();
        assert_eq!(start_ids(&fx), vec![(EntryId(4), Duration::ZERO)]);
    }

    #[test]
    fn successful_start_resets_failure_counter() {
        let mut q = queue_of(
            (0..6)
                .map(|i| track(&format!("t{i}"), None, false))
                .collect(),
        );
        let mut p = Player::new(100);
        p.handle(&mut q, PlayerInput::Play).unwrap();
        let fail = |p: &mut Player, q: &mut Queue, id: u64| {
            p.handle(
                q,
                PlayerInput::Failed {
                    entry: EntryId(id),
                    reason: "r".into(),
                },
            )
            .unwrap()
        };
        fail(&mut p, &mut q, 0);
        fail(&mut p, &mut q, 1);
        p.handle(&mut q, PlayerInput::Started { entry: EntryId(2) })
            .unwrap();
        fail(&mut p, &mut q, 2);
        let fx = fail(&mut p, &mut q, 3);
        assert_eq!(start_ids(&fx), vec![(EntryId(4), Duration::ZERO)]);
        assert_ne!(p.state(), &PlayerState::Halted);
    }

    #[test]
    fn failed_track_is_not_repeated_by_repeat_track() {
        let mut q = abc();
        let mut p = started(&mut q);
        q.set_repeat(Repeat::Track);
        let fx = p
            .handle(
                &mut q,
                PlayerInput::Failed {
                    entry: A,
                    reason: "x".into(),
                },
            )
            .unwrap();
        assert_eq!(start_ids(&fx), vec![(B, Duration::ZERO)]);
        assert_eq!(q.repeat(), Repeat::Track);
        assert_eq!(q.current().map(|e| e.id), Some(B));
        assert_eq!(q.history().map(|e| e.id).collect::<Vec<_>>(), vec![A]);
    }

    #[test]
    fn failure_of_last_track_finishes_queue() {
        let mut q = queue_of(vec![track("a", None, false)]);
        let mut p = started(&mut q);
        let fx = p
            .handle(
                &mut q,
                PlayerInput::Failed {
                    entry: A,
                    reason: "x".into(),
                },
            )
            .unwrap();
        assert_eq!(
            fx,
            vec![
                PlayerEffect::Halt,
                PlayerEffect::Notice(PlayerNotice::TrackFailed {
                    entry: A,
                    reason: "x".into()
                }),
                PlayerEffect::Notice(PlayerNotice::QueueFinished),
            ]
        );
        assert_eq!(p.state(), &PlayerState::Idle);
    }

    #[test]
    fn stale_events_ignored() {
        let mut q = abc();
        let mut p = started(&mut q);
        for input in [
            PlayerInput::Position {
                entry: B,
                at: secs(190),
            },
            PlayerInput::Ended { entry: B },
            PlayerInput::Failed {
                entry: B,
                reason: "x".into(),
            },
            PlayerInput::Started { entry: B },
        ] {
            assert_eq!(p.handle(&mut q, input).unwrap(), vec![]);
        }
        assert_eq!(p.state(), &PlayerState::Playing { entry: A });
        assert_eq!(p.position(), Duration::ZERO);
    }

    #[test]
    fn events_for_entry_no_longer_current_in_queue_are_ignored() {
        let mut q = abc();
        let mut p = started(&mut q);
        q.skip_to(1).unwrap();
        assert_eq!(
            p.handle(&mut q, PlayerInput::Ended { entry: A }).unwrap(),
            vec![]
        );
        assert_eq!(q.current().map(|e| e.id), Some(B));
    }

    #[test]
    fn queue_changed_switches_track() {
        let mut q = abc();
        let mut p = started(&mut q);
        q.skip_to(1).unwrap();
        let fx = p.handle(&mut q, PlayerInput::QueueChanged).unwrap();
        assert_eq!(start_ids(&fx), vec![(B, Duration::ZERO)]);
        assert_eq!(
            p.state(),
            &PlayerState::Loading {
                entry: B,
                from: Duration::ZERO
            }
        );
        // No change: nothing to do.
        assert_eq!(p.handle(&mut q, PlayerInput::QueueChanged).unwrap(), vec![]);
    }

    #[test]
    fn queue_changed_with_empty_queue_halts() {
        let mut q = abc();
        let mut p = started(&mut q);
        q.stop();
        let fx = p.handle(&mut q, PlayerInput::QueueChanged).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Halt]);
        assert_eq!(p.state(), &PlayerState::Idle);
    }

    #[test]
    fn queue_changed_starts_idle_player_but_not_halted_one() {
        let mut q = abc();
        let mut p = Player::new(100);
        let fx = p.handle(&mut q, PlayerInput::QueueChanged).unwrap();
        assert_eq!(start_ids(&fx), vec![(A, Duration::ZERO)]);

        let mut q = abc();
        let mut p = started(&mut q);
        for id in [A, B, C] {
            p.handle(
                &mut q,
                PlayerInput::Failed {
                    entry: id,
                    reason: "r".into(),
                },
            )
            .unwrap();
        }
        assert_eq!(p.state(), &PlayerState::Halted);
        assert_eq!(p.handle(&mut q, PlayerInput::QueueChanged).unwrap(), vec![]);
    }

    #[test]
    fn stop_halts() {
        let mut q = abc();
        let mut p = started(&mut q);
        let fx = p.handle(&mut q, PlayerInput::Stop).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Halt]);
        assert_eq!(p.state(), &PlayerState::Idle);
        assert_eq!(p.position(), Duration::ZERO);
    }

    #[test]
    fn volume_clamped() {
        let mut q = abc();
        let mut p = Player::new(100);
        let fx = p.handle(&mut q, PlayerInput::SetVolume(200)).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Volume(150)]);
        let fx = p.handle(&mut q, PlayerInput::SetVolume(40)).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Volume(40)]);
    }

    #[test]
    fn new_clamps_initial_volume() {
        assert_eq!(Player::new(250).volume(), 150);
    }

    #[test]
    fn started_while_paused_during_loading_announces_and_resets_failures() {
        let mut q = abc();
        let mut p = Player::new(100);
        p.handle(&mut q, PlayerInput::Play).unwrap();
        p.handle(
            &mut q,
            PlayerInput::Failed {
                entry: A,
                reason: "x".to_owned(),
            },
        )
        .unwrap();
        assert_eq!(p.failures, 1);
        p.handle(&mut q, PlayerInput::Pause).unwrap();
        let fx = p.handle(&mut q, PlayerInput::Started { entry: B }).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Notice(PlayerNotice::NowPlaying(B))]);
        assert_eq!(
            p.state(),
            &PlayerState::Paused {
                entry: B,
                at: Duration::ZERO
            }
        );
        assert_eq!(p.failures, 0);
        let fx = p.handle(&mut q, PlayerInput::Resume).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Unsuspend]);
        let fx = p.handle(&mut q, PlayerInput::Started { entry: B }).unwrap();
        assert!(fx.is_empty(), "announced only once");
    }

    #[test]
    fn started_after_resume_during_loading_announces_and_resets_failures() {
        let mut q = abc();
        let mut p = Player::new(100);
        p.handle(&mut q, PlayerInput::Play).unwrap();
        p.handle(
            &mut q,
            PlayerInput::Failed {
                entry: A,
                reason: "x".to_owned(),
            },
        )
        .unwrap();
        assert_eq!(p.failures, 1);
        p.handle(&mut q, PlayerInput::Pause).unwrap();
        let fx = p.handle(&mut q, PlayerInput::Resume).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Unsuspend]);
        assert_eq!(p.state(), &PlayerState::Playing { entry: B });
        let fx = p.handle(&mut q, PlayerInput::Started { entry: B }).unwrap();
        assert_eq!(fx, vec![PlayerEffect::Notice(PlayerNotice::NowPlaying(B))]);
        assert_eq!(p.state(), &PlayerState::Playing { entry: B });
        assert_eq!(p.failures, 0);
        let fx = p.handle(&mut q, PlayerInput::Started { entry: B }).unwrap();
        assert!(fx.is_empty(), "announced only once");
    }

    #[test]
    fn stale_position_after_seek_restart_does_not_move_position() {
        let mut q = abc();
        let mut p = started(&mut q);
        p.handle(
            &mut q,
            PlayerInput::Position {
                entry: A,
                at: secs(30),
            },
        )
        .unwrap();
        let fx = p
            .handle(&mut q, PlayerInput::Seek(SeekTo::Forward(secs(15))))
            .unwrap();
        assert_eq!(fx, vec![PlayerEffect::Restart { from: secs(45) }]);
        p.handle(
            &mut q,
            PlayerInput::Position {
                entry: A,
                at: secs(31),
            },
        )
        .unwrap();
        p.handle(&mut q, PlayerInput::Started { entry: A }).unwrap();
        p.handle(&mut q, PlayerInput::Pause).unwrap();
        assert_eq!(
            p.state(),
            &PlayerState::Paused {
                entry: A,
                at: secs(45)
            }
        );
    }

    #[test]
    fn seek_while_paused_restarts_into_loading() {
        let mut q = abc();
        let mut p = started(&mut q);
        p.handle(
            &mut q,
            PlayerInput::Position {
                entry: A,
                at: secs(10),
            },
        )
        .unwrap();
        p.handle(&mut q, PlayerInput::Pause).unwrap();
        let fx = p
            .handle(&mut q, PlayerInput::Seek(SeekTo::Absolute(secs(60))))
            .unwrap();
        assert_eq!(fx, vec![PlayerEffect::Restart { from: secs(60) }]);
        assert_eq!(
            p.state(),
            &PlayerState::Loading {
                entry: A,
                from: secs(60)
            }
        );
    }

    #[test]
    fn ended_while_paused_or_loading_still_advances() {
        let mut q = abc();
        let mut p = started(&mut q);
        p.handle(&mut q, PlayerInput::Pause).unwrap();
        let fx = p.handle(&mut q, PlayerInput::Ended { entry: A }).unwrap();
        assert_eq!(start_ids(&fx), vec![(B, Duration::ZERO)]);

        // B is now loading; its end also advances.
        let fx = p.handle(&mut q, PlayerInput::Ended { entry: B }).unwrap();
        assert_eq!(start_ids(&fx), vec![(C, Duration::ZERO)]);
    }
}
