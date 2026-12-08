// SPDX-License-Identifier: AGPL-3.0-or-later
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use canens_audio::{Frame, SinkClosed};
use canens_core::RoomKey;
use canens_voice::fake::FakeTransport;
use canens_voice::{SINK_SEND_TIMEOUT, VoiceError, VoiceEvent, VoiceTransport};

fn room() -> RoomKey {
    RoomKey::parse("!room:example.org").unwrap()
}

fn frame() -> Frame {
    Frame(Box::new([0i16; canens_audio::FRAME_SAMPLES]))
}

#[tokio::test]
async fn fake_counts_frames() {
    let t = FakeTransport::new();
    let session = t.join(&room()).await.unwrap();
    let ctl = t.session(&room()).unwrap();
    let mut sink = session.audio_sink();
    for _ in 0..3 {
        sink.send(frame()).await.unwrap();
    }
    assert_eq!(ctl.frames(), 3);
}

#[tokio::test]
async fn participants_event_on_change() {
    let t = FakeTransport::new();
    let session = t.join(&room()).await.unwrap();
    let ctl = t.session(&room()).unwrap();
    let mut events = session.events();
    ctl.set_participants(2);
    assert_eq!(events.recv().await.unwrap(), VoiceEvent::Participants(2));
    assert_eq!(session.participants(), 2);
}

#[tokio::test]
async fn end_emits_ended_and_closes_sink() {
    let t = FakeTransport::new();
    let session = t.join(&room()).await.unwrap();
    let ctl = t.session(&room()).unwrap();
    let mut events = session.events();
    let mut sink = session.audio_sink();
    ctl.end("kicked");
    assert_eq!(
        events.recv().await.unwrap(),
        VoiceEvent::Ended {
            reason: "kicked".into()
        }
    );
    assert_eq!(sink.send(frame()).await, Err(SinkClosed));
}

#[tokio::test(start_paused = true)]
async fn stalled_sink_times_out() {
    let t = FakeTransport::new();
    let session = t.join(&room()).await.unwrap();
    let ctl = t.session(&room()).unwrap();
    let mut sink = session.audio_sink();
    ctl.stall(true);
    let start = tokio::time::Instant::now();
    assert_eq!(sink.send(frame()).await, Err(SinkClosed));
    assert_eq!(start.elapsed(), SINK_SEND_TIMEOUT);
    assert_eq!(SINK_SEND_TIMEOUT, Duration::from_secs(2));
}

#[tokio::test]
async fn join_failure_is_returned_once() {
    let t = FakeTransport::new();
    t.fail_next_join(VoiceError::Forbidden);
    assert!(matches!(t.join(&room()).await, Err(VoiceError::Forbidden)));
    assert!(t.join(&room()).await.is_ok());
    t.set_members(&room(), Some(4));
    assert_eq!(t.members_in_call(&room()).await, Some(4));
}
