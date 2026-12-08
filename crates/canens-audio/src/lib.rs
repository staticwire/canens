// SPDX-License-Identifier: AGPL-3.0-or-later
//! PCM framing, volume control, ffmpeg decoding, the playback driver and the
//! audio sink abstraction.

mod driver;
mod ffmpeg;
mod frame;
mod gain;
mod sink;

pub use driver::{
    DEFAULT_PAUSE_KEEP, DEFAULT_PREFETCH_TTL, Driver, DriverConfig, DriverEvent, DriverHandle,
    EVENT_CAPACITY, StreamSource, VOICE_DISCONNECTED,
};
pub use ffmpeg::{DecodeError, DecodeEvent, Decoder, FfmpegConfig, Timeouts};
pub use frame::{CHANNELS, FRAME_BYTES, FRAME_DURATION, FRAME_SAMPLES, Frame, Framer, SAMPLE_RATE};
pub use gain::Gain;
pub use sink::{AudioSink, SinkClosed};
