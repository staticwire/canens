// SPDX-License-Identifier: AGPL-3.0-or-later

//! Pure domain types for Canens. No I/O.

pub mod ids;
pub mod track;

pub use ids::{IdError, RoomKey, UserId};
pub use track::{EntryId, QueueEntry, Source, TrackRef};
