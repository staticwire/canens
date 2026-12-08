// SPDX-License-Identifier: AGPL-3.0-or-later

//! What a room actor needs from the outside world.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use canens_audio::{DriverConfig, StreamSource};
use canens_core::{Limits, Reply, RoomKey, RoomRules};
use canens_providers::{Registry, ResolveLimits};
use canens_store::Store;
use canens_voice::VoiceTransport;

/// Why the permission rules could not be written to the room.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RulesWriteError {
    /// The bot may not send the state event.
    #[error("the bot is not allowed to change the rules in this room")]
    Forbidden,
    /// Any other failure; the text is safe to show to users.
    #[error("could not write the rules: {0}")]
    Other(String),
}

/// The room's chat, as the actor sees it.
#[async_trait]
pub trait Chat: Send + Sync {
    /// Answers the command event `to_event`.
    async fn reply(&self, room: &RoomKey, to_event: &str, reply: Reply);
    /// Posts a message that answers no command.
    async fn notice(&self, room: &RoomKey, reply: Reply);
    /// Writes the room's permission rules.
    async fn set_rules(&self, room: &RoomKey, rules: &RoomRules) -> Result<(), RulesWriteError>;
}

/// Operator settings for playback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlaybackSettings {
    /// Command prefix used where the room sets none.
    pub prefix: String,
    /// Volume in percent used where the room sets none.
    pub default_volume: u8,
    /// How long the bot stays in a call with nobody else.
    pub alone_timeout: Duration,
    /// How long the bot stays in a call with nothing playing.
    pub idle_timeout: Duration,
    /// Most calls the bot is in at once.
    pub max_active_calls: usize,
}

/// Everything a room actor works with.
#[derive(Clone)]
pub struct RoomDeps {
    /// The room's chat.
    pub chat: Arc<dyn Chat>,
    /// Joins calls.
    pub voice: Arc<dyn VoiceTransport>,
    /// Resolves links into tracks.
    pub registry: Arc<Registry>,
    /// Opens the streams of tracks.
    pub source: Arc<dyn StreamSource>,
    /// Persistent storage.
    pub store: Store,
    /// Settings of the playback driver.
    pub driver: DriverConfig,
    /// Global queue limits.
    pub limits: Limits,
    /// Limits applied while resolving links.
    pub resolve: ResolveLimits,
    /// Playback settings.
    pub playback: PlaybackSettings,
    /// Permits for active calls, shared by all rooms.
    pub calls: Arc<tokio::sync::Semaphore>,
}

impl std::fmt::Debug for RoomDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RoomDeps")
            .field("registry", &self.registry)
            .field("limits", &self.limits)
            .field("resolve", &self.resolve)
            .field("playback", &self.playback)
            .finish_non_exhaustive()
    }
}
