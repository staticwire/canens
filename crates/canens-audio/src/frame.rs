// SPDX-License-Identifier: AGPL-3.0-or-later
use std::time::Duration;

pub const SAMPLE_RATE: u32 = 48_000;
pub const CHANNELS: usize = 2;
/// Interleaved `i16` samples per frame (480 per channel).
pub const FRAME_SAMPLES: usize = 960;
pub const FRAME_BYTES: usize = FRAME_SAMPLES * 2;
pub const FRAME_DURATION: Duration = Duration::from_millis(10);

/// One 10 ms frame of interleaved stereo s16 PCM.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame(pub Box<[i16; FRAME_SAMPLES]>);

impl Frame {
    fn from_bytes(bytes: &[u8]) -> Self {
        let mut samples = Box::new([0i16; FRAME_SAMPLES]);
        for (dst, src) in samples.iter_mut().zip(bytes.chunks(2)) {
            let lo = src.first().copied().unwrap_or(0);
            let hi = src.get(1).copied().unwrap_or(0);
            *dst = i16::from_le_bytes([lo, hi]);
        }
        Self(samples)
    }
}

/// Splits a raw s16le byte stream into frames, carrying leftovers between pushes.
#[derive(Debug, Default)]
pub struct Framer {
    carry: Vec<u8>,
}

impl Framer {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends bytes and returns every complete frame now available.
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Frame> {
        self.carry.extend_from_slice(bytes);
        let frames: Vec<Frame> = self
            .carry
            .chunks(FRAME_BYTES)
            .take_while(|c| c.len() == FRAME_BYTES)
            .map(Frame::from_bytes)
            .collect();
        self.carry.drain(..frames.len() * FRAME_BYTES);
        frames
    }

    /// Returns the buffered partial frame padded with zeros, or `None` when empty.
    pub fn flush(&mut self) -> Option<Frame> {
        if self.carry.is_empty() {
            return None;
        }
        let frame = Frame::from_bytes(&self.carry);
        self.carry.clear();
        Some(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream(frames: usize) -> Vec<u8> {
        (0..frames * FRAME_BYTES)
            .map(|i| u8::try_from(i % 251).unwrap())
            .collect()
    }

    fn collect(data: &[u8], chunk: usize) -> (Vec<Frame>, Framer) {
        let mut framer = Framer::new();
        let mut out = Vec::new();
        for c in data.chunks(chunk) {
            out.extend(framer.push(c));
        }
        (out, framer)
    }

    #[test]
    fn chunk_size_does_not_change_frames() {
        let data = stream(4);
        let (reference, _) = collect(&data, data.len());
        assert_eq!(reference.len(), 4);
        for chunk in [1, 7, 1919, 1921] {
            let (got, mut framer) = collect(&data, chunk);
            assert_eq!(got, reference, "chunk {chunk}");
            assert!(framer.flush().is_none(), "chunk {chunk}");
        }
    }

    #[test]
    fn samples_are_little_endian() {
        let mut framer = Framer::new();
        let mut data = vec![0u8; FRAME_BYTES];
        data[0] = 0x34;
        data[1] = 0x12;
        let out = framer.push(&data);
        assert_eq!(out[0].0[0], 0x1234);
    }

    #[test]
    fn odd_byte_is_carried_to_next_push() {
        let mut framer = Framer::new();
        let data = stream(1);
        assert_eq!(framer.push(&data[..FRAME_BYTES - 1]).len(), 0);
        let out = framer.push(&data[FRAME_BYTES - 1..]);
        assert_eq!(out.len(), 1);
        let (reference, _) = collect(&data, FRAME_BYTES);
        assert_eq!(out, reference);
    }

    #[test]
    fn flush_pads_partial_frame_with_zeros() {
        let mut framer = Framer::new();
        assert_eq!(framer.push(&[1, 0, 2, 0, 3]).len(), 0);
        let frame = framer.flush().unwrap();
        assert_eq!(&frame.0[..3], &[1, 2, 3]);
        assert!(frame.0[3..].iter().all(|&s| s == 0));
        assert!(framer.flush().is_none());
    }

    #[test]
    fn flush_on_empty_is_none() {
        assert!(Framer::new().flush().is_none());
    }
}
