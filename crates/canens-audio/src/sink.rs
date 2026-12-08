// SPDX-License-Identifier: AGPL-3.0-or-later
use async_trait::async_trait;

use crate::Frame;

/// The consumer end of the audio pipeline.
#[async_trait]
pub trait AudioSink: Send {
    /// Waits until the frame is accepted (back-pressure sets the pace; no `-re` in ffmpeg).
    async fn send(&mut self, frame: Frame) -> Result<(), SinkClosed>;
}

/// The sink no longer accepts frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("audio sink closed")]
pub struct SinkClosed;
