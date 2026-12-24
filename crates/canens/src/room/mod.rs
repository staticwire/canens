// SPDX-License-Identifier: AGPL-3.0-or-later

//! Room actors: one task per room runs its commands, queue, player, link
//! resolver, search lists and audio driver.

mod actor;
mod commands;
mod matrix_chat;
mod persist;
pub mod ports;
mod resolver;
pub mod router;
mod search;
mod voice;

use canens_core::{Actor, Command, RoomKey, RoomRules, RoomSettings};
use canens_store::RoomState;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

pub use matrix_chat::MatrixChat;
pub use ports::{Chat, PlaybackSettings, RoomDeps, RoomMetrics, RulesWriteError};
pub use resolver::NOTHING_PLAYABLE;
pub use router::{Exit, MAX_RESTARTS, RESTART_WINDOW, RoomDepsFactory, Router, SAVE_EVERY};

/// Commands waiting for a room actor; a command that finds the channel full
/// is refused.
pub const ROOM_CHANNEL_CAPACITY: usize = 64;

/// Why a room actor starts with the wish to rejoin its call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resume {
    /// A fresh start; nothing to rejoin.
    No,
    /// The bot restarted.
    Restart,
    /// The room's previous actor crashed.
    Crash,
}

/// A message for a room actor.
#[derive(Debug, Clone)]
pub enum RoomMsg {
    /// A chat command.
    Command {
        /// The command event, which the reply answers.
        event_id: String,
        /// Who sent it.
        actor: Actor,
        /// The room's permission rules as of this command.
        rules: RoomRules,
        /// The command.
        command: Command,
        /// Nobody but the bot and the sender can read the room, now or later.
        private: bool,
        /// When the bot got it.
        received: Instant,
    },
    /// Leave the call and stop the actor.
    Shutdown,
}

/// Control of a running room actor.
#[derive(Debug, Clone)]
pub struct RoomHandle {
    /// Sends messages to the actor.
    pub tx: mpsc::Sender<RoomMsg>,
    /// The room's current settings; the router reads the prefix from here.
    pub settings: watch::Receiver<RoomSettings>,
}

/// Starts the actor of `room`, from a saved `state` if there is one.
///
/// `resume` marks a start after a bot restart or a crash: if the saved state
/// says the bot was in a call and other members are in it, the bot joins and
/// continues from the saved position. After a restart it also says so in the
/// room; after a crash the router has said so already.
#[must_use]
pub fn spawn_room(
    room: RoomKey,
    state: Option<RoomState>,
    deps: RoomDeps,
    resume: Resume,
) -> (RoomHandle, JoinHandle<()>) {
    let (tx, rx) = mpsc::channel(ROOM_CHANNEL_CAPACITY);
    let (actor, settings) = actor::RoomActor::new(room, state, deps, resume);
    let task = tokio::spawn(actor.run(rx));
    (RoomHandle { tx, settings }, task)
}
