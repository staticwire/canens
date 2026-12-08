// SPDX-License-Identifier: AGPL-3.0-or-later
use std::time::Duration;

use async_trait::async_trait;
use canens_audio::{AudioSink, Frame, SinkClosed};
use canens_core::RoomKey;
use tokio::sync::broadcast;

/// A send stuck longer than this is treated as a closed sink.
pub const SINK_SEND_TIMEOUT: Duration = Duration::from_secs(2);

/// Something that happened in a joined call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VoiceEvent {
    /// The number of other participants changed (the bot is not counted).
    Participants(usize),
    /// The call is over for the bot.
    Ended {
        /// Short human-readable cause.
        reason: String,
    },
}

/// Why joining or leaving a call failed.
#[derive(Debug, thiserror::Error)]
pub enum VoiceError {
    /// The room's power levels forbid the bot from calling.
    #[error("the bot is not allowed to join calls in this room")]
    Forbidden,
    /// The room's power levels forbid the bot from opening a call.
    #[error("the bot is not allowed to open a call in this room")]
    SlotForbidden,
    /// The homeserver advertises no `LiveKit` focus.
    #[error("this homeserver offers no call service (LiveKit)")]
    NoFocus,
    /// The bot has not joined the room.
    #[error("the bot is not in this room")]
    NotInRoom,
    /// Any other failure; the text is safe to show to users (no URLs or tokens).
    #[error("call failed: {0}")]
    Failed(String),
}

/// Joins calls in rooms.
#[async_trait]
pub trait VoiceTransport: Send + Sync {
    /// Joins the room's call.
    async fn join(&self, room: &RoomKey) -> Result<Box<dyn VoiceSession>, VoiceError>;
    /// Other members currently in the room's call without joining it; `None` if unknown.
    async fn members_in_call(&self, room: &RoomKey) -> Option<usize>;
}

/// A joined call.
#[async_trait]
pub trait VoiceSession: Send {
    /// A sink publishing into the call; each send is bounded by [`SINK_SEND_TIMEOUT`].
    fn audio_sink(&self) -> Box<dyn AudioSink>;
    /// Other participants currently in the call.
    fn participants(&self) -> usize;
    /// Subscribes to call events.
    fn events(&self) -> broadcast::Receiver<VoiceEvent>;
    /// Leaves the call. Emits no [`VoiceEvent`].
    async fn leave(self: Box<Self>) -> Result<(), VoiceError>;
}

/// Turns a send stuck longer than [`SINK_SEND_TIMEOUT`] into [`SinkClosed`].
#[derive(Debug)]
pub struct TimedSink<S: AudioSink>(S);

impl<S: AudioSink> TimedSink<S> {
    /// Wraps `inner`.
    pub fn new(inner: S) -> Self {
        Self(inner)
    }
}

#[async_trait]
impl<S: AudioSink> AudioSink for TimedSink<S> {
    async fn send(&mut self, frame: Frame) -> Result<(), SinkClosed> {
        tokio::time::timeout(SINK_SEND_TIMEOUT, self.0.send(frame))
            .await
            .unwrap_or(Err(SinkClosed))
    }
}
