// SPDX-License-Identifier: AGPL-3.0-or-later

//! Voice transport over `LiveKit`: publishes decoded audio into a Matrix call.

#[cfg(feature = "fake")]
pub mod fake;
mod transport;

pub use transport::{
    SINK_SEND_TIMEOUT, TimedSink, VoiceError, VoiceEvent, VoiceSession, VoiceTransport,
};

// Linked for the later voice tasks; they only reach the build graph here.
use livekit as _;
use matrix_rtc_core as _;
