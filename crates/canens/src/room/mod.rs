// SPDX-License-Identifier: AGPL-3.0-or-later

//! Room actors: one task per room runs its commands, queue, player, link
//! resolver and audio driver.

mod actor;
mod commands;
pub mod ports;
mod resolver;
mod voice;

use canens_core::{Actor, Command, RoomKey, RoomRules, RoomSettings};
use canens_store::RoomState;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

pub use ports::{Chat, PlaybackSettings, RoomDeps, RulesWriteError};
pub use resolver::NOTHING_PLAYABLE;

/// Commands waiting for a room actor before senders wait.
pub const ROOM_CHANNEL_CAPACITY: usize = 64;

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
/// `resume` marks a start after a bot restart; playback is not resumed
/// automatically yet.
#[must_use]
pub fn spawn_room(
    room: RoomKey,
    state: Option<RoomState>,
    deps: RoomDeps,
    resume: bool,
) -> (RoomHandle, JoinHandle<()>) {
    let (tx, rx) = mpsc::channel(ROOM_CHANNEL_CAPACITY);
    let (actor, settings) = actor::RoomActor::new(room, state, deps, resume);
    let task = tokio::spawn(actor.run(rx));
    (RoomHandle { tx, settings }, task)
}
