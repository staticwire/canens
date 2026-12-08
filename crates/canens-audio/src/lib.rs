// SPDX-License-Identifier: AGPL-3.0-or-later
//! PCM framing, volume control and the audio sink abstraction.

mod frame;
mod gain;
mod sink;

pub use frame::{CHANNELS, FRAME_BYTES, FRAME_DURATION, FRAME_SAMPLES, Frame, Framer, SAMPLE_RATE};
pub use gain::Gain;
pub use sink::{AudioSink, SinkClosed};
