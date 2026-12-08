// SPDX-License-Identifier: AGPL-3.0-or-later

//! Voice transport over `LiveKit`: publishes decoded audio into a Matrix call.

mod convert;
#[cfg(feature = "fake")]
pub mod fake;
mod livekit;
mod transport;

pub use convert::to_audio_frame;
pub use livekit::{CallFormat, LiveKitTransport};
pub use transport::{
    SINK_SEND_TIMEOUT, TimedSink, VoiceError, VoiceEvent, VoiceSession, VoiceTransport,
};
