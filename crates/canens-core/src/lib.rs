// SPDX-License-Identifier: AGPL-3.0-or-later

//! Pure domain types for Canens. No I/O.

pub mod command;
pub mod ids;
pub mod limits;
pub mod perms;
pub mod queue;
pub mod track;

pub use command::{Command, ParseError, RemoveSpec, SeekTo, parse, required};
pub use ids::{IdError, RoomKey, UserId};
pub use limits::{Limits, RoomSettingChange, RoomSettings, SettingError, validate_setting};
pub use perms::{
    Actor, Denied, Effect, MODERATOR_PL, Need, Permission, RoomRules, Rule, Subject, allowed, check,
};
pub use queue::{AddOutcome, DropReason, Queue, QueueError, Repeat};
pub use track::{EntryId, QueueEntry, Source, TrackRef};
