// SPDX-License-Identifier: AGPL-3.0-or-later

//! Pure domain types for Canens. No I/O.

pub mod child_env;
pub mod command;
pub mod help;
pub mod ids;
pub mod limits;
pub mod perms;
pub mod player;
pub mod queue;
pub mod reply;
pub mod stream;
pub mod track;

pub use child_env::child_env;
pub use command::{
    COMMANDS, Command, CommandInfo, LoginService, ParseError, RemoveSpec, SeekTo, canonical_name,
    parse, required,
};
pub use help::help;
pub use ids::{IdError, RoomKey, UserId};
pub use limits::{Limits, RoomSettingChange, RoomSettings, SettingError, validate_setting};
pub use perms::{
    Actor, Denied, Effect, MODERATOR_PL, Need, PERMS_EVENT_TYPE, PermOp, Permission, RoomRules,
    Rule, Subject, allowed, check, parse_perm_args,
};
pub use player::{
    MAX_CONSECUTIVE_FAILURES, PREFETCH_BEFORE_END, Player, PlayerEffect, PlayerError, PlayerInput,
    PlayerNotice, PlayerState,
};
pub use queue::{AddOutcome, DropReason, Queue, QueueError, Repeat};
pub use reply::{
    MAX_TEXT_CHARS, MAX_TITLE_CHARS, QUEUE_PAGE_SIZE, QueuePage, Reply, TrackView, queue_page,
    sanitize_text, sanitize_title,
};
pub use stream::{Header, StreamInput, StreamSpec};
pub use track::{EntryId, QueueEntry, Source, TrackRef, bounded_text};
