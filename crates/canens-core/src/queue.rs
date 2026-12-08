// SPDX-License-Identifier: AGPL-3.0-or-later

//! Per-room FIFO queue with limits, repeat modes and history.
//!
//! The only ordering rule is strict FIFO: whoever queued first plays first,
//! and a playlist is enqueued as one contiguous block. Positions in the public
//! API are 1-based (1 is the first upcoming entry).

use std::collections::{BTreeSet, HashSet, VecDeque};

use rand::{Rng, seq::SliceRandom as _};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::{EntryId, Limits, QueueEntry, Source, TrackRef, UserId};

/// Default number of history entries kept.
const DEFAULT_HISTORY_CAP: usize = 100;

fn default_history_cap() -> usize {
    DEFAULT_HISTORY_CAP
}

/// What happens when the current track ends.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Repeat {
    /// Play each entry once.
    #[default]
    Off,
    /// Keep replaying the current entry.
    Track,
    /// Move finished entries to the end of the queue.
    Queue,
}

/// Why tracks were not added to the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    /// The queue size limit was reached.
    QueueFull,
    /// The per-user limit was reached.
    PerUserLimit,
    /// The limit of tracks taken from one playlist was reached.
    PlaylistLimit,
    /// A track is longer than the maximum track duration.
    TooLong,
}

/// Result of adding tracks to the queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddOutcome {
    /// Identifiers of the entries that were added, in queue order.
    pub added: Vec<EntryId>,
    /// Number of tracks that were not added.
    pub dropped: usize,
    /// Reason for the first drop, if anything was dropped.
    pub reason: Option<DropReason>,
}

/// Errors from queue operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueueError {
    /// The queue has no upcoming entries.
    #[error("the queue is empty")]
    Empty,
    /// A position is outside the queue.
    #[error("position {pos} is out of range (queue has {len} entries)")]
    OutOfRange {
        /// The offending position.
        pos: usize,
        /// Number of upcoming entries.
        len: usize,
    },
    /// The range start is after its end.
    #[error("the range start is after its end")]
    BadRange,
    /// There is no previous track.
    #[error("there is no previous track")]
    NoHistory,
}

/// A room queue: the current entry, the upcoming entries and the history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Queue {
    current: Option<QueueEntry>,
    upcoming: VecDeque<QueueEntry>,
    history: VecDeque<QueueEntry>,
    repeat: Repeat,
    next_id: u64,
    #[serde(default = "default_history_cap")]
    history_cap: usize,
}

impl Default for Queue {
    fn default() -> Self {
        Self::new()
    }
}

impl Queue {
    /// Creates an empty queue keeping up to 100 history entries.
    #[must_use]
    pub fn new() -> Self {
        Self::with_history_cap(DEFAULT_HISTORY_CAP)
    }

    /// Creates an empty queue keeping up to `cap` history entries.
    #[must_use]
    pub fn with_history_cap(cap: usize) -> Self {
        Self {
            current: None,
            upcoming: VecDeque::new(),
            history: VecDeque::new(),
            repeat: Repeat::Off,
            next_id: 0,
            history_cap: cap,
        }
    }

    /// The entry being played, if any.
    #[must_use]
    pub fn current(&self) -> Option<&QueueEntry> {
        self.current.as_ref()
    }

    /// Upcoming entries in play order.
    pub fn upcoming(&self) -> impl Iterator<Item = &QueueEntry> {
        self.upcoming.iter()
    }

    /// Played entries, oldest first.
    pub fn history(&self) -> impl Iterator<Item = &QueueEntry> {
        self.history.iter()
    }

    /// Maximum number of history entries kept.
    #[must_use]
    pub fn history_cap(&self) -> usize {
        self.history_cap
    }

    /// Number of upcoming entries.
    #[must_use]
    pub fn len_upcoming(&self) -> usize {
        self.upcoming.len()
    }

    /// The current repeat mode.
    #[must_use]
    pub fn repeat(&self) -> Repeat {
        self.repeat
    }

    /// Sets the repeat mode.
    pub fn set_repeat(&mut self, repeat: Repeat) {
        self.repeat = repeat;
    }

    /// Appends tracks to the end of the queue, applying `limits`.
    pub fn push_back(
        &mut self,
        tracks: Vec<TrackRef>,
        by: &UserId,
        now: OffsetDateTime,
        limits: &Limits,
    ) -> AddOutcome {
        self.insert(tracks, by, now, limits, false)
    }

    /// Inserts tracks at the front of the upcoming entries, keeping their order.
    pub fn push_next(
        &mut self,
        tracks: Vec<TrackRef>,
        by: &UserId,
        now: OffsetDateTime,
        limits: &Limits,
    ) -> AddOutcome {
        self.insert(tracks, by, now, limits, true)
    }

    /// Starts the given tracks right away. The first one becomes current and
    /// the previously current entry becomes the first upcoming one. If nothing
    /// could be added, the current entry is left alone.
    pub fn play_now(
        &mut self,
        tracks: Vec<TrackRef>,
        by: &UserId,
        now: OffsetDateTime,
        limits: &Limits,
    ) -> AddOutcome {
        // Park the current entry at the front first so that it counts against
        // the limits and the queue never grows beyond them.
        let previous = self.current.take();
        let had_previous = previous.is_some();
        if let Some(prev) = previous {
            self.upcoming.push_front(prev);
        }
        let outcome = self.insert(tracks, by, now, limits, true);
        if outcome.added.is_empty() {
            if had_previous {
                self.current = self.upcoming.pop_front();
            }
        } else {
            self.current = self.upcoming.pop_front();
            if had_previous {
                // The parked entry now sits right behind the rest of the block;
                // move it to the very front.
                let idx = outcome.added.len() - 1;
                if let Some(prev) = self.upcoming.remove(idx) {
                    self.upcoming.push_front(prev);
                }
            }
        }
        outcome
    }

    fn insert(
        &mut self,
        tracks: Vec<TrackRef>,
        by: &UserId,
        now: OffsetDateTime,
        limits: &Limits,
        front: bool,
    ) -> AddOutcome {
        let mut dropped = 0;
        let mut reason = None;
        let mut note = |reason: &mut Option<DropReason>, why: DropReason, n: usize| {
            if n > 0 {
                dropped += n;
                reason.get_or_insert(why);
            }
        };

        let before = tracks.len();
        let mut tracks: Vec<TrackRef> = tracks
            .into_iter()
            .filter(|t| match (t.duration, limits.max_track_duration) {
                (Some(d), Some(max)) => d <= max,
                _ => true,
            })
            .collect();
        note(&mut reason, DropReason::TooLong, before - tracks.len());

        let excess = tracks.len().saturating_sub(limits.max_from_playlist);
        tracks.truncate(limits.max_from_playlist);
        note(&mut reason, DropReason::PlaylistLimit, excess);

        if let Some(max) = limits.max_per_user {
            let used = self
                .upcoming
                .iter()
                .chain(self.current.as_ref())
                .filter(|e| &e.requested_by == by)
                .count();
            let excess = tracks.len().saturating_sub(max.saturating_sub(used));
            tracks.truncate(tracks.len() - excess);
            note(&mut reason, DropReason::PerUserLimit, excess);
        }

        let room = limits.max_queue.saturating_sub(self.upcoming.len());
        let excess = tracks.len().saturating_sub(room);
        tracks.truncate(tracks.len() - excess);
        note(&mut reason, DropReason::QueueFull, excess);

        let entries: Vec<QueueEntry> = tracks
            .into_iter()
            .map(|track| {
                let id = EntryId(self.next_id);
                self.next_id += 1;
                QueueEntry {
                    id,
                    track,
                    requested_by: by.clone(),
                    requested_at: now,
                }
            })
            .collect();
        let added = entries.iter().map(|e| e.id).collect();
        if front {
            for entry in entries.into_iter().rev() {
                self.upcoming.push_front(entry);
            }
        } else {
            self.upcoming.extend(entries);
        }
        AddOutcome {
            added,
            dropped,
            reason,
        }
    }

    fn archive(&mut self, entry: QueueEntry) {
        self.history.push_back(entry);
        while self.history.len() > self.history_cap {
            self.history.pop_front();
        }
    }

    /// Called when the current track ends: applies the repeat mode and makes
    /// the next entry current. Returns the new current entry.
    pub fn advance(&mut self) -> Option<&QueueEntry> {
        if let Some(finished) = self.current.take() {
            match self.repeat {
                Repeat::Track => self.current = Some(finished),
                Repeat::Queue => self.upcoming.push_back(finished),
                Repeat::Off => self.archive(finished),
            }
        }
        if self.current.is_none() {
            self.current = self.upcoming.pop_front();
        }
        self.current.as_ref()
    }

    /// Jumps to the entry at `pos`: the current entry and everything before
    /// `pos` goes to history, and the entry at `pos` becomes current.
    pub fn skip_to(&mut self, pos: usize) -> Result<(), QueueError> {
        self.check_pos(pos)?;
        if let Some(cur) = self.current.take() {
            self.archive(cur);
        }
        for _ in 1..pos {
            if let Some(entry) = self.upcoming.pop_front() {
                self.archive(entry);
            }
        }
        self.current = self.upcoming.pop_front();
        Ok(())
    }

    /// Skips the current entry and makes the first upcoming one current.
    /// The skipped entry goes to history, or to the back of the upcoming
    /// ones under `Repeat::Queue`; `Repeat::Track` does not hold it. Returns
    /// the new current entry.
    pub fn skip_current(&mut self) -> Option<&QueueEntry> {
        if let Some(cur) = self.current.take() {
            if self.repeat == Repeat::Queue {
                self.upcoming.push_back(cur);
            } else {
                self.archive(cur);
            }
        }
        self.current = self.upcoming.pop_front();
        self.current.as_ref()
    }

    /// Goes back to the last played entry; the current entry becomes the
    /// first upcoming one.
    pub fn previous(&mut self) -> Result<(), QueueError> {
        let prev = self.history.pop_back().ok_or(QueueError::NoHistory)?;
        if let Some(cur) = self.current.replace(prev) {
            self.upcoming.push_front(cur);
        }
        Ok(())
    }

    fn check_pos(&self, pos: usize) -> Result<(), QueueError> {
        let len = self.upcoming.len();
        if len == 0 {
            Err(QueueError::Empty)
        } else if pos == 0 || pos > len {
            Err(QueueError::OutOfRange { pos, len })
        } else {
            Ok(())
        }
    }

    fn check_range(&self, from: usize, to: usize) -> Result<(), QueueError> {
        if from > to {
            return Err(QueueError::BadRange);
        }
        self.check_pos(from)?;
        self.check_pos(to)
    }

    /// Removes the entries at positions `from..=to` and returns them.
    pub fn remove_positions(
        &mut self,
        from: usize,
        to: usize,
    ) -> Result<Vec<QueueEntry>, QueueError> {
        self.check_range(from, to)?;
        Ok(self.upcoming.drain(from - 1..to).collect())
    }

    /// Removes all upcoming entries requested by `user`.
    pub fn remove_by_user(&mut self, user: &UserId) -> Vec<QueueEntry> {
        self.remove_where(|e| &e.requested_by == user)
    }

    /// Removes upcoming entries that repeat an earlier upcoming entry (same
    /// source and locator), keeping the earliest.
    pub fn remove_dupes(&mut self) -> Vec<QueueEntry> {
        let mut seen: HashSet<(Source, String)> = HashSet::new();
        self.remove_where(|e| !seen.insert((e.track.source.clone(), e.track.locator.clone())))
    }

    fn remove_where(&mut self, mut pred: impl FnMut(&QueueEntry) -> bool) -> Vec<QueueEntry> {
        let (removed, kept): (Vec<QueueEntry>, Vec<QueueEntry>) =
            std::mem::take(&mut self.upcoming)
                .into_iter()
                .partition(|e| pred(e));
        self.upcoming = kept.into();
        removed
    }

    /// Moves the entry at `from` so that it ends up at position `to`.
    pub fn move_entry(&mut self, from: usize, to: usize) -> Result<(), QueueError> {
        self.check_pos(from)?;
        self.check_pos(to)?;
        if let Some(entry) = self.upcoming.remove(from - 1) {
            self.upcoming.insert(to - 1, entry);
        }
        Ok(())
    }

    /// Swaps the entries at positions `a` and `b`.
    pub fn swap(&mut self, a: usize, b: usize) -> Result<(), QueueError> {
        self.check_pos(a)?;
        self.check_pos(b)?;
        self.upcoming.swap(a - 1, b - 1);
        Ok(())
    }

    /// Shuffles the upcoming entries.
    pub fn shuffle<R: Rng + ?Sized>(&mut self, rng: &mut R) {
        self.upcoming.make_contiguous().shuffle(rng);
    }

    /// Reverses the upcoming entries.
    pub fn reverse(&mut self) {
        self.upcoming.make_contiguous().reverse();
    }

    /// Removes all upcoming entries; the current entry keeps playing.
    pub fn clear(&mut self) {
        self.upcoming.clear();
    }

    /// Stops playback: clears the current and upcoming entries, keeps history.
    pub fn stop(&mut self) {
        self.current = None;
        self.upcoming.clear();
    }

    /// Users who requested the entries at positions `from..=to`.
    pub fn owners_in(&self, from: usize, to: usize) -> Result<BTreeSet<UserId>, QueueError> {
        self.check_range(from, to)?;
        Ok(self
            .upcoming
            .range(from - 1..to)
            .map(|e| e.requested_by.clone())
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rand::SeedableRng as _;
    use rand_chacha::ChaCha8Rng;
    use time::OffsetDateTime;

    use super::*;
    use crate::{Limits, Source, TrackRef, UserId};

    fn user(name: &str) -> UserId {
        UserId::parse(&format!("@{name}:example.org")).unwrap()
    }

    fn track(locator: &str) -> TrackRef {
        TrackRef {
            source: Source::Youtube,
            locator: locator.to_owned(),
            title: None,
            artist: None,
            duration: Some(Duration::from_secs(180)),
            is_live: false,
            original_url: None,
        }
    }

    fn tracks(prefix: &str, n: usize) -> Vec<TrackRef> {
        (1..=n).map(|i| track(&format!("{prefix}{i}"))).collect()
    }

    fn push(q: &mut Queue, who: &str, ts: Vec<TrackRef>) -> AddOutcome {
        q.push_back(
            ts,
            &user(who),
            OffsetDateTime::UNIX_EPOCH,
            &Limits::default(),
        )
    }

    fn locators(q: &Queue) -> Vec<String> {
        q.upcoming().map(|e| e.track.locator.clone()).collect()
    }

    fn current_locator(q: &Queue) -> Option<String> {
        q.current().map(|e| e.track.locator.clone())
    }

    /// Pins the persisted format of a queue snapshot; changing it breaks
    /// existing databases.
    #[test]
    fn queue_golden_json() {
        let mut q = Queue::with_history_cap(10);
        push(&mut q, "a", tracks("A", 2));
        q.advance();
        q.set_repeat(Repeat::Queue);
        let entry = |id: u64, locator: &str| {
            format!(
                concat!(
                    r#"{{"id":{},"track":{{"source":{{"kind":"youtube"}},"locator":"{}","#,
                    r#""title":null,"artist":null,"duration":180000,"is_live":false,"#,
                    r#""original_url":null}},"requested_by":"@a:example.org","#,
                    r#""requested_at":"1970-01-01T00:00:00Z"}}"#,
                ),
                id, locator
            )
        };
        let golden = format!(
            r#"{{"current":{},"upcoming":[{}],"history":[],"repeat":"queue","next_id":2,"history_cap":10}}"#,
            entry(0, "A1"),
            entry(1, "A2"),
        );
        assert_eq!(serde_json::to_string(&q).unwrap(), golden);
        assert_eq!(serde_json::from_str::<Queue>(&golden).unwrap(), q);
    }

    #[test]
    fn repeat_json_is_snake_case() {
        for (repeat, json) in [
            (Repeat::Off, "\"off\""),
            (Repeat::Track, "\"track\""),
            (Repeat::Queue, "\"queue\""),
        ] {
            assert_eq!(serde_json::to_string(&repeat).unwrap(), json);
            assert_eq!(serde_json::from_str::<Repeat>(json).unwrap(), repeat);
        }
    }

    #[test]
    fn fifo_order_across_users() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 3));
        push(&mut q, "b", tracks("B", 1));
        assert_eq!(locators(&q), ["A1", "A2", "A3", "B1"]);
    }

    #[test]
    fn push_respects_queue_full_partially() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("X", 495));
        push(&mut q, "a", tracks("Y", 495));
        assert_eq!(q.len_upcoming(), 990);
        let out = push(&mut q, "b", tracks("P", 30));
        assert_eq!(out.added.len(), 10);
        assert_eq!(out.dropped, 20);
        assert_eq!(out.reason, Some(DropReason::QueueFull));
        assert_eq!(q.len_upcoming(), 1000);
    }

    #[test]
    fn playlist_limit_500() {
        let mut q = Queue::new();
        let out = push(&mut q, "a", tracks("P", 600));
        assert_eq!(out.added.len(), 500);
        assert_eq!(out.dropped, 100);
        assert_eq!(out.reason, Some(DropReason::PlaylistLimit));
    }

    #[test]
    fn per_user_limit_counts_current_and_upcoming() {
        let limits = Limits {
            max_per_user: Some(3),
            ..Limits::default()
        };
        let mut q = Queue::new();
        let now = OffsetDateTime::UNIX_EPOCH;
        q.push_back(tracks("A", 2), &user("a"), now, &limits);
        q.advance();
        let out = q.push_back(tracks("B", 5), &user("a"), now, &limits);
        assert_eq!(out.added.len(), 1);
        assert_eq!(out.dropped, 4);
        assert_eq!(out.reason, Some(DropReason::PerUserLimit));
    }

    #[test]
    fn too_long_tracks_skipped_rest_added() {
        let limits = Limits {
            max_track_duration: Some(Duration::from_secs(300)),
            ..Limits::default()
        };
        let mut long = track("long");
        long.duration = Some(Duration::from_secs(301));
        let mut live = track("live");
        live.duration = None;
        live.is_live = true;
        let mut q = Queue::new();
        let out = q.push_back(
            vec![track("a"), long, live, track("b")],
            &user("a"),
            OffsetDateTime::UNIX_EPOCH,
            &limits,
        );
        assert_eq!(out.added.len(), 3);
        assert_eq!(out.dropped, 1);
        assert_eq!(out.reason, Some(DropReason::TooLong));
        assert_eq!(locators(&q), ["a", "live", "b"]);
    }

    #[test]
    fn nothing_dropped_has_no_reason() {
        let mut q = Queue::new();
        let out = push(&mut q, "a", tracks("A", 2));
        assert_eq!((out.added.len(), out.dropped, out.reason), (2, 0, None));
    }

    #[test]
    fn push_next_inserts_block_at_front_in_order() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 2));
        q.push_next(
            tracks("N", 2),
            &user("b"),
            OffsetDateTime::UNIX_EPOCH,
            &Limits::default(),
        );
        assert_eq!(locators(&q), ["N1", "N2", "A1", "A2"]);
        assert!(q.current().is_none());
    }

    #[test]
    fn play_now_keeps_previous_current_next() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 3));
        q.advance();
        assert_eq!(current_locator(&q).as_deref(), Some("A1"));
        q.play_now(
            tracks("N", 2),
            &user("b"),
            OffsetDateTime::UNIX_EPOCH,
            &Limits::default(),
        );
        assert_eq!(current_locator(&q).as_deref(), Some("N1"));
        assert_eq!(locators(&q), ["A1", "N2", "A2", "A3"]);
    }

    #[test]
    fn play_now_with_nothing_added_keeps_current() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 2));
        q.advance();
        q.play_now(
            vec![],
            &user("b"),
            OffsetDateTime::UNIX_EPOCH,
            &Limits::default(),
        );
        assert_eq!(current_locator(&q).as_deref(), Some("A1"));
        assert_eq!(locators(&q), ["A2"]);
    }

    #[test]
    fn advance_moves_current_to_history() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 2));
        assert_eq!(q.advance().map(|e| e.track.locator.as_str()), Some("A1"));
        assert_eq!(q.advance().map(|e| e.track.locator.as_str()), Some("A2"));
        assert!(q.advance().is_none());
        assert_eq!(q.history().count(), 2);
        assert!(q.current().is_none());
    }

    #[test]
    fn repeat_queue_cycles() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 2));
        q.set_repeat(Repeat::Queue);
        let first = q.advance().map(|e| e.id).unwrap();
        q.advance();
        assert_eq!(locators(&q), ["A1"]);
        let again = q.advance().map(|e| e.id).unwrap();
        assert_eq!(first, again);
        assert_eq!(q.history().count(), 0);
        assert_eq!(locators(&q), ["A2"]);
    }

    #[test]
    fn repeat_track_stays() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 2));
        q.advance();
        q.set_repeat(Repeat::Track);
        assert_eq!(q.advance().map(|e| e.track.locator.as_str()), Some("A1"));
        assert_eq!(q.advance().map(|e| e.track.locator.as_str()), Some("A1"));
        assert_eq!(locators(&q), ["A2"]);
        assert_eq!(q.history().count(), 0);
    }

    #[test]
    fn history_capped_at_100() {
        let mut q = Queue::new();
        for _ in 0..3 {
            push(&mut q, "a", tracks("A", 50));
        }
        for _ in 0..151 {
            q.advance();
        }
        assert_eq!(q.history().count(), 100);
        // Oldest entries were dropped: the first history entry is the 51st track.
        assert_eq!(q.history().next().unwrap().id, EntryId(50));
    }

    #[test]
    fn custom_history_cap() {
        let mut q = Queue::with_history_cap(2);
        push(&mut q, "a", tracks("A", 5));
        for _ in 0..5 {
            q.advance();
        }
        assert_eq!(q.history().count(), 2);
    }

    #[test]
    fn previous_returns_last_played_and_requeues_current() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 3));
        q.advance();
        q.advance();
        q.previous().unwrap();
        assert_eq!(current_locator(&q).as_deref(), Some("A1"));
        assert_eq!(locators(&q), ["A2", "A3"]);
        assert_eq!(q.history().count(), 0);
    }

    #[test]
    fn previous_from_empty_history_errs() {
        let mut q = Queue::new();
        assert_eq!(q.previous(), Err(QueueError::NoHistory));
    }

    #[test]
    fn skip_to_moves_earlier_entries_to_history() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 4));
        q.advance();
        q.skip_to(2).unwrap();
        assert_eq!(current_locator(&q).as_deref(), Some("A3"));
        assert_eq!(locators(&q), ["A4"]);
        let hist: Vec<_> = q.history().map(|e| e.track.locator.as_str()).collect();
        assert_eq!(hist, ["A1", "A2"]);
    }

    #[test]
    fn skip_to_zero_errs() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 3));
        assert_eq!(q.skip_to(0), Err(QueueError::OutOfRange { pos: 0, len: 3 }));
        assert_eq!(q.skip_to(4), Err(QueueError::OutOfRange { pos: 4, len: 3 }));
        assert_eq!(locators(&q), ["A1", "A2", "A3"]);
    }

    #[test]
    fn skip_to_on_empty_errs() {
        let mut q = Queue::new();
        assert_eq!(q.skip_to(1), Err(QueueError::Empty));
    }

    #[test]
    fn remove_range() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 5));
        let removed = q.remove_positions(2, 3).unwrap();
        assert_eq!(removed.len(), 2);
        assert_eq!(locators(&q), ["A1", "A4", "A5"]);
    }

    #[test]
    fn remove_range_reversed_errs() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 10));
        assert_eq!(q.remove_positions(7, 3), Err(QueueError::BadRange));
        assert_eq!(
            q.remove_positions(5, 11),
            Err(QueueError::OutOfRange { pos: 11, len: 10 })
        );
        assert_eq!(
            q.remove_positions(0, 2),
            Err(QueueError::OutOfRange { pos: 0, len: 10 })
        );
        assert_eq!(q.len_upcoming(), 10);
    }

    #[test]
    fn remove_by_user_only_touches_upcoming_of_that_user() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 2));
        push(&mut q, "b", tracks("B", 2));
        push(&mut q, "a", tracks("C", 1));
        q.advance();
        let removed = q.remove_by_user(&user("a"));
        assert_eq!(removed.len(), 2);
        assert_eq!(locators(&q), ["B1", "B2"]);
        assert_eq!(current_locator(&q).as_deref(), Some("A1"));
    }

    #[test]
    fn dupes_keeps_earliest() {
        let mut q = Queue::new();
        push(&mut q, "a", vec![track("x"), track("y")]);
        push(&mut q, "b", vec![track("x"), track("z"), track("y")]);
        let mut http = track("x");
        http.source = Source::Http;
        push(&mut q, "c", vec![http]);
        let removed = q.remove_dupes();
        assert_eq!(removed.len(), 2);
        assert_eq!(locators(&q), ["x", "y", "z", "x"]);
        assert_eq!(q.upcoming().next().unwrap().requested_by, user("a"));
    }

    #[test]
    fn move_entry_and_swap() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 4));
        q.move_entry(1, 3).unwrap();
        assert_eq!(locators(&q), ["A2", "A3", "A1", "A4"]);
        q.swap(1, 4).unwrap();
        assert_eq!(locators(&q), ["A4", "A3", "A1", "A2"]);
        assert_eq!(
            q.move_entry(1, 5),
            Err(QueueError::OutOfRange { pos: 5, len: 4 })
        );
        assert_eq!(q.swap(0, 1), Err(QueueError::OutOfRange { pos: 0, len: 4 }));
    }

    #[test]
    fn reverse_and_shuffle_keep_entries() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 20));
        q.reverse();
        assert_eq!(q.upcoming().next().unwrap().track.locator, "A20");
        let mut before: Vec<_> = q.upcoming().map(|e| e.id).collect();
        q.shuffle(&mut ChaCha8Rng::seed_from_u64(7));
        let mut after: Vec<_> = q.upcoming().map(|e| e.id).collect();
        assert_ne!(before, after);
        before.sort();
        after.sort();
        assert_eq!(before, after);
    }

    #[test]
    fn clear_only_clears_upcoming() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 3));
        q.advance();
        q.clear();
        assert_eq!(q.len_upcoming(), 0);
        assert!(q.current().is_some());
    }

    #[test]
    fn stop_keeps_history() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 4));
        q.advance();
        q.advance();
        q.stop();
        assert!(q.current().is_none());
        assert_eq!(q.len_upcoming(), 0);
        assert_eq!(q.history().count(), 1);
    }

    #[test]
    fn owners_in_range() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 2));
        push(&mut q, "b", tracks("B", 2));
        let owners = q.owners_in(2, 3).unwrap();
        assert_eq!(
            owners.into_iter().collect::<Vec<_>>(),
            [user("a"), user("b")]
        );
        assert_eq!(q.owners_in(3, 2), Err(QueueError::BadRange));
        assert_eq!(
            q.owners_in(1, 9),
            Err(QueueError::OutOfRange { pos: 9, len: 4 })
        );
    }

    #[test]
    fn serde_roundtrip() {
        let mut q = Queue::with_history_cap(7);
        push(&mut q, "a", tracks("A", 3));
        q.advance();
        q.set_repeat(Repeat::Queue);
        let json = serde_json::to_string(&q).unwrap();
        let back: Queue = serde_json::from_str(&json).unwrap();
        assert_eq!(back, q);
        assert_eq!(back.history_cap(), 7);
    }

    #[test]
    fn skip_current_ignores_repeat_track() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 2));
        q.advance();
        q.set_repeat(Repeat::Track);
        assert_eq!(
            q.skip_current().map(|e| e.track.locator.clone()),
            Some("A2".to_owned())
        );
        assert_eq!(
            q.history()
                .map(|e| e.track.locator.clone())
                .collect::<Vec<_>>(),
            ["A1"]
        );
        assert!(q.skip_current().is_none());
        assert_eq!(current_locator(&q), None);
        assert_eq!(q.history().count(), 2);
    }

    #[test]
    fn skip_current_keeps_repeat_queue_cycle() {
        let mut q = Queue::new();
        push(&mut q, "a", tracks("A", 3));
        q.advance();
        q.set_repeat(Repeat::Queue);
        assert_eq!(
            q.skip_current().map(|e| e.track.locator.clone()),
            Some("A2".to_owned())
        );
        assert_eq!(q.history().count(), 0);
        assert_eq!(locators(&q), ["A3", "A1"]);
    }
}
