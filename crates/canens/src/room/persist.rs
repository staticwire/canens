// SPDX-License-Identifier: AGPL-3.0-or-later

//! Saving a room to the store and coming back after a restart.

use std::time::Duration;

use canens_core::{Player, PlayerInput, Queue, Reply, SeekTo};
use canens_store::RoomState;

use super::Resume;
use super::actor::RoomActor;

/// Text posted when the bot rejoins a call after a restart.
pub(super) const BACK_AFTER_RESTART: &str = "Back after a restart, continuing.";

/// A player that waits paused at `at` in the current track of `queue`, as
/// after an exit from a call; `None` when the queue cannot hold one there.
pub(super) fn paused_player(queue: &mut Queue, volume: u8, at: Duration) -> Option<Player> {
    queue.current()?;
    let mut player = Player::new(volume);
    player.handle(queue, PlayerInput::Play).ok()?;
    player
        .handle(queue, PlayerInput::Seek(SeekTo::Absolute(at)))
        .ok()?;
    player.handle(queue, PlayerInput::Pause).ok()?;
    Some(player)
}

impl RoomActor {
    /// The state to save now. `was_playing` means the bot is in the call,
    /// playing or paused.
    pub(super) fn snapshot(&self) -> RoomState {
        RoomState {
            queue: self.queue.clone(),
            position: self.player.position(),
            volume: self.player.volume(),
            settings: self.settings.clone(),
            was_playing: self.call.is_some(),
        }
    }

    /// Whether anything differs from what was saved last. In a call the position
    /// does not count, since it moves all the time.
    fn changed(&self) -> bool {
        let saved = &self.saved;
        saved.queue != self.queue
            || saved.volume != self.player.volume()
            || saved.settings != self.settings
            || saved.was_playing != self.call.is_some()
            || (self.call.is_none() && saved.position != self.player.position())
    }

    /// Saves the room if its queue, volume, settings or call state changed, or
    /// the position outside a call.
    pub(super) async fn persist(&mut self) {
        if self.changed() {
            self.save_room().await;
        }
    }

    /// Saves the room while it is in a call and the position moved (the
    /// periodic save).
    pub(super) async fn persist_position(&mut self) {
        if self.call.is_some() && self.saved.position != self.player.position() {
            self.save_room().await;
        }
    }

    async fn save_room(&mut self) {
        let state = self.snapshot();
        match self.deps.store.save_room(&self.room, &state).await {
            Ok(()) => self.saved = state,
            // The next change or tick tries again.
            Err(e) => {
                tracing::warn!(room = %self.room.as_str(), error = %e, "could not save the room");
            }
        }
    }

    /// After a restart: joins the call and continues if the room was in a
    /// call and other members are in it now; otherwise stays outside with
    /// the queue. After a crash the router has told the room already, so the
    /// "back" notice is left out.
    pub(super) async fn resume_after_restart(&mut self, why: Resume) {
        let has_tracks = self.queue.current().is_some() || self.queue.len_upcoming() > 0;
        if !self.saved.was_playing || !has_tracks {
            return;
        }
        let members = self.deps.voice.members_in_call(&self.room).await;
        if !matches!(members, Some(n) if n >= 1) {
            tracing::info!(room = %self.room.as_str(), ?members, "not rejoining an empty call");
            return;
        }
        match self.join().await {
            Reply::Failed(why) => {
                self.deps
                    .chat
                    .notice(
                        &self.room,
                        Reply::Notice(format!("Could not rejoin the call: {why}")),
                    )
                    .await;
            }
            _ if why == Resume::Crash => {}
            _ => {
                self.deps
                    .chat
                    .notice(&self.room, Reply::Notice(BACK_AFTER_RESTART.to_owned()))
                    .await;
            }
        }
    }
}
