// SPDX-License-Identifier: AGPL-3.0-or-later

//! Pure domain types for Canens. No I/O.

pub mod ids;
pub mod limits;
pub mod queue;
pub mod track;

pub use ids::{IdError, RoomKey, UserId};
pub use limits::{Limits, RoomSettingChange, RoomSettings, SettingError, validate_setting};
pub use queue::{AddOutcome, DropReason, Queue, QueueError, Repeat};
pub use track::{EntryId, QueueEntry, Source, TrackRef};
