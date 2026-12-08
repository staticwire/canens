// SPDX-License-Identifier: AGPL-3.0-or-later
//! Conversion of pipeline frames into `LiveKit` audio frames.

use std::borrow::Cow;

use canens_audio::{CHANNELS, FRAME_SAMPLES, Frame, SAMPLE_RATE};
use livekit::webrtc::prelude::AudioFrame;

/// Channels of the published track.
pub(crate) const NUM_CHANNELS: u32 = 2;
/// Samples per channel in one 10 ms frame.
const SAMPLES_PER_CHANNEL: u32 = 480;

const _: () = assert!(NUM_CHANNELS as usize == CHANNELS);
const _: () = assert!(SAMPLES_PER_CHANNEL as usize * CHANNELS == FRAME_SAMPLES);

/// Borrows `frame` as a 48 kHz stereo `LiveKit` frame of 480 samples per channel.
#[must_use]
pub fn to_audio_frame(frame: &Frame) -> AudioFrame<'_> {
    AudioFrame {
        data: Cow::Borrowed(&frame.0[..]),
        sample_rate: SAMPLE_RATE,
        num_channels: NUM_CHANNELS,
        samples_per_channel: SAMPLES_PER_CHANNEL,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn to_audio_frame_keeps_samples() {
        let mut samples = Box::new([0i16; FRAME_SAMPLES]);
        for (i, s) in samples.iter_mut().enumerate() {
            // Left samples are even, right samples are negative odd.
            let i = i16::try_from(i).unwrap();
            *s = if i % 2 == 0 { i } else { -i };
        }
        let frame = Frame(samples);

        let out = to_audio_frame(&frame);

        assert_eq!(out.sample_rate, 48_000);
        assert_eq!(out.num_channels, 2);
        assert_eq!(out.samples_per_channel, 480);
        assert_eq!(out.data.len(), 960);
        assert_eq!(&out.data[..4], &[0, -1, 2, -3]);
        assert_eq!(out.data[958], 958);
        assert_eq!(out.data[959], -959);
    }
}
