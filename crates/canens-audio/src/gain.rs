// SPDX-License-Identifier: AGPL-3.0-or-later
use crate::{CHANNELS, Frame};

/// Ramp length: 50 ms = 5 frames = 2400 sample pairs.
const RAMP_PAIRS: u32 = 2400;
const MAX_PERCENT: u8 = 150;

/// Volume control with a linear 50 ms ramp and saturating output.
#[derive(Debug, Clone)]
pub struct Gain {
    percent: u8,
    muted: bool,
    current: f32,
    target: f32,
    step: f32,
    remaining: u32,
}

impl Gain {
    /// Starts at `percent` (clamped to 0..=150) with no ramp.
    #[must_use]
    pub fn new(percent: u8) -> Self {
        let percent = percent.min(MAX_PERCENT);
        let level = f32::from(percent) / 100.0;
        Self {
            percent,
            muted: false,
            current: level,
            target: level,
            step: 0.0,
            remaining: 0,
        }
    }

    /// Sets the level (clamped to 0..=150) and ramps to it.
    pub fn set(&mut self, percent: u8) {
        self.percent = percent.min(MAX_PERCENT);
        self.retarget();
    }

    /// Ramps to silence, or back to the set level.
    pub fn set_muted(&mut self, muted: bool) {
        self.muted = muted;
        self.retarget();
    }

    fn retarget(&mut self) {
        let target = if self.muted {
            0.0
        } else {
            f32::from(self.percent) / 100.0
        };
        self.target = target;
        #[allow(clippy::cast_precision_loss)]
        {
            self.step = (target - self.current) / RAMP_PAIRS as f32;
        }
        self.remaining = RAMP_PAIRS;
    }

    /// Applies the gain in place, advancing the ramp one step per sample pair.
    pub fn apply(&mut self, frame: &mut Frame) {
        for pair in frame.0.chunks_mut(CHANNELS) {
            if self.remaining > 0 {
                self.remaining -= 1;
                self.current = if self.remaining == 0 {
                    self.target
                } else {
                    self.current + self.step
                };
            }
            let g = self.current;
            for s in pair {
                #[allow(clippy::cast_possible_truncation)]
                {
                    *s = (f32::from(*s) * g)
                        .round()
                        .clamp(f32::from(i16::MIN), f32::from(i16::MAX))
                        as i16;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FRAME_SAMPLES;

    fn constant(v: i16) -> Frame {
        Frame(Box::new([v; FRAME_SAMPLES]))
    }

    #[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
    fn sine(n: usize) -> Vec<Frame> {
        let amp = 20_000.0_f32;
        (0..n)
            .map(|f| {
                let mut a = Box::new([0i16; FRAME_SAMPLES]);
                for i in 0..FRAME_SAMPLES / 2 {
                    let t = (f * FRAME_SAMPLES / 2 + i) as f32 / 48_000.0;
                    let v = (amp * (2.0 * std::f32::consts::PI * 440.0 * t).sin()) as i16;
                    a[2 * i] = v;
                    a[2 * i + 1] = v;
                }
                Frame(a)
            })
            .collect()
    }

    #[test]
    fn unity_gain_is_identity() {
        let mut g = Gain::new(100);
        for f in sine(3) {
            let mut out = f.clone();
            g.apply(&mut out);
            assert_eq!(out, f);
        }
    }

    #[test]
    fn mute_reaches_exact_silence_after_ramp() {
        let mut g = Gain::new(100);
        g.set(0);
        for _ in 0..5 {
            g.apply(&mut constant(1000));
        }
        let mut f = constant(1000);
        g.apply(&mut f);
        assert!(f.0.iter().all(|&s| s == 0));
    }

    #[test]
    fn saturates_at_150_percent() {
        let mut g = Gain::new(150);
        let mut hi = constant(i16::MAX);
        let mut lo = constant(i16::MIN);
        g.apply(&mut hi);
        g.apply(&mut lo);
        assert!(hi.0.iter().all(|&s| s == 32767));
        assert!(lo.0.iter().all(|&s| s == -32768));
    }

    #[test]
    fn set_clamps_above_150() {
        let mut g = Gain::new(200);
        let mut f = constant(1000);
        g.apply(&mut f);
        assert!(f.0.iter().all(|&s| s == 1500));
    }

    #[test]
    fn ramp_takes_exactly_five_frames_and_is_monotone() {
        let mut g = Gain::new(100);
        g.set(50);
        let mut prev = i16::MAX;
        for n in 0..5 {
            let mut f = constant(10_000);
            g.apply(&mut f);
            for &s in &f.0 {
                assert!(s <= prev, "frame {n}: not monotone");
                prev = s;
            }
            let expected = 10_000 - 5000 * (n + 1) / 5;
            let last = i32::from(f.0[FRAME_SAMPLES - 1]);
            assert!(
                (last - expected).abs() <= 1,
                "frame {n}: {last} vs {expected}"
            );
        }
        assert_eq!(prev, 5000);
        let mut f = constant(10_000);
        g.apply(&mut f);
        assert!(f.0.iter().all(|&s| s == 5000));
    }

    #[test]
    fn mute_uses_same_ramp_and_unmute_restores() {
        let mut g = Gain::new(100);
        g.set_muted(true);
        for _ in 0..4 {
            let mut f = constant(10_000);
            g.apply(&mut f);
            assert!(f.0[FRAME_SAMPLES - 1] > 0);
        }
        let mut f = constant(10_000);
        g.apply(&mut f);
        assert_eq!(f.0[FRAME_SAMPLES - 1], 0);
        g.set_muted(false);
        for _ in 0..5 {
            g.apply(&mut constant(10_000));
        }
        let mut f = constant(10_000);
        g.apply(&mut f);
        assert!(f.0.iter().all(|&s| s == 10_000));
    }

    fn max_step(frames: &[Frame]) -> i32 {
        let ch: Vec<i32> = frames
            .iter()
            .flat_map(|f| f.0.iter().step_by(2).map(|&s| i32::from(s)))
            .collect();
        ch.windows(2).map(|w| (w[1] - w[0]).abs()).max().unwrap()
    }

    #[test]
    fn ramp_is_no_steeper_than_constant_150_percent() {
        let mut reference = Gain::new(150);
        let mut ref_frames = sine(10);
        for f in &mut ref_frames {
            reference.apply(f);
        }
        let limit = max_step(&ref_frames);

        let mut g = Gain::new(100);
        let mut frames = sine(10);
        for (i, f) in frames.iter_mut().enumerate() {
            if i == 2 {
                g.set(50);
            }
            if i == 6 {
                g.set(150);
            }
            g.apply(f);
        }
        assert!(max_step(&frames) <= limit);
    }
}
