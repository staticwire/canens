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
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::gauge::Gauge;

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
    /// Answers the command event `to_event`. Returns the ID of the sent text
    /// message, `None` when there is no text or sending failed.
    async fn reply(&self, room: &RoomKey, to_event: &str, reply: Reply) -> Option<String>;
    /// Replaces the text of the earlier message `event` of the bot.
    async fn edit(&self, room: &RoomKey, event: &str, reply: Reply);
    /// Posts a message that answers no command.
    async fn notice(&self, room: &RoomKey, reply: Reply);
    /// Puts the reaction `key` on the message `event`. Returns the ID of the
    /// reaction, `None` when sending failed.
    async fn react(&self, room: &RoomKey, event: &str, key: &str) -> Option<String>;
    /// Redacts the earlier event `event` of the bot.
    async fn redact(&self, room: &RoomKey, event: &str);
    /// Whether nobody but the bot and one user can read the room, now or later.
    async fn is_private(&self, room: &RoomKey) -> bool;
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

/// Metric handles the room actors update.
#[derive(Debug, Clone, Default)]
pub struct RoomMetrics {
    /// Calls the bot is in.
    pub active_calls: Gauge,
    /// Entries in room queues, including the current track.
    pub queued_entries: Gauge,
    /// Tracks that could not be played.
    pub track_failures: Counter,
    /// Actors restarted after a crash (updated by the router).
    pub actor_restarts: Counter,
}

impl RoomMetrics {
    /// Handles registered in `metrics`.
    #[must_use]
    pub fn new(metrics: &canens_api::Metrics) -> Self {
        Self {
            active_calls: metrics.active_calls(),
            queued_entries: metrics.queued_entries(),
            track_failures: metrics.track_failures(),
            actor_restarts: metrics.actor_restarts(),
        }
    }

    /// Handles that are registered nowhere (for tests).
    #[must_use]
    pub fn detached() -> Self {
        Self::default()
    }
}

/// A share of a gauge that is taken back when dropped, so a crashed actor
/// leaves no count behind.
#[derive(Debug)]
pub(super) struct GaugeShare {
    gauge: Gauge,
    n: i64,
}

impl GaugeShare {
    /// A share of `n`, added to `gauge` now.
    pub(super) fn new(gauge: Gauge, n: i64) -> Self {
        gauge.inc_by(n);
        Self { gauge, n }
    }

    /// Changes the share to `n`.
    pub(super) fn set(&mut self, n: i64) {
        self.gauge.inc_by(n - self.n);
        self.n = n;
    }
}

impl Drop for GaugeShare {
    fn drop(&mut self) {
        self.gauge.dec_by(self.n);
    }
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
    /// Metric handles.
    pub metrics: RoomMetrics,
    /// Starts the `YouTube` sign-in; `None` turns the command off.
    pub youtube: Option<crate::youtube::YoutubeSignIn>,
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
