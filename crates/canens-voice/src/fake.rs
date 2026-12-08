// SPDX-License-Identifier: AGPL-3.0-or-later
//! In-memory [`VoiceTransport`] for tests.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use canens_audio::{AudioSink, Frame, SinkClosed};
use canens_core::RoomKey;
use tokio::sync::{broadcast, watch};

use crate::{TimedSink, VoiceError, VoiceEvent, VoiceSession, VoiceTransport};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Debug)]
struct Shared {
    frames: AtomicUsize,
    participants: AtomicUsize,
    ended: AtomicBool,
    stalled: watch::Sender<bool>,
    events: broadcast::Sender<VoiceEvent>,
}

#[derive(Debug, Default)]
struct State {
    fail_next: Option<VoiceError>,
    members: HashMap<RoomKey, usize>,
    sessions: HashMap<RoomKey, Arc<Shared>>,
}

/// A transport that joins instantly and records what happens.
#[derive(Debug, Default)]
pub struct FakeTransport {
    state: Mutex<State>,
}

impl FakeTransport {
    /// Creates a transport with no rooms configured.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Makes the next `join` fail with `err` (once).
    pub fn fail_next_join(&self, err: VoiceError) {
        lock(&self.state).fail_next = Some(err);
    }

    /// Sets what `members_in_call` reports for `room`.
    pub fn set_members(&self, room: &RoomKey, members: Option<usize>) {
        let mut state = lock(&self.state);
        match members {
            Some(n) => state.members.insert(room.clone(), n),
            None => state.members.remove(room),
        };
    }

    /// The test handle of the room's latest session, if one was joined.
    #[must_use]
    pub fn session(&self, room: &RoomKey) -> Option<FakeControl> {
        lock(&self.state)
            .sessions
            .get(room)
            .map(|shared| FakeControl(Arc::clone(shared)))
    }
}

#[async_trait]
impl VoiceTransport for FakeTransport {
    async fn join(&self, room: &RoomKey) -> Result<Box<dyn VoiceSession>, VoiceError> {
        let mut state = lock(&self.state);
        if let Some(err) = state.fail_next.take() {
            return Err(err);
        }
        let shared = Arc::new(Shared {
            frames: AtomicUsize::new(0),
            participants: AtomicUsize::new(0),
            ended: AtomicBool::new(false),
            stalled: watch::channel(false).0,
            events: broadcast::channel(16).0,
        });
        state.sessions.insert(room.clone(), Arc::clone(&shared));
        Ok(Box::new(FakeSession(shared)))
    }

    async fn members_in_call(&self, room: &RoomKey) -> Option<usize> {
        lock(&self.state).members.get(room).copied()
    }
}

struct FakeSession(Arc<Shared>);

#[async_trait]
impl VoiceSession for FakeSession {
    fn audio_sink(&self) -> Box<dyn AudioSink> {
        Box::new(TimedSink::new(FakeSink(Arc::clone(&self.0))))
    }

    fn participants(&self) -> usize {
        self.0.participants.load(Ordering::SeqCst)
    }

    fn events(&self) -> broadcast::Receiver<VoiceEvent> {
        self.0.events.subscribe()
    }

    async fn leave(self: Box<Self>) -> Result<(), VoiceError> {
        self.0.ended.store(true, Ordering::SeqCst);
        // Wake a stalled sink so it observes the end.
        self.0.stalled.send_replace(false);
        Ok(())
    }
}

struct FakeSink(Arc<Shared>);

#[async_trait]
impl AudioSink for FakeSink {
    async fn send(&mut self, _frame: Frame) -> Result<(), SinkClosed> {
        let mut stalled = self.0.stalled.subscribe();
        // Err means the sender is gone, which cannot happen while `self.0` lives.
        let _ = stalled.wait_for(|stuck| !*stuck).await;
        if self.0.ended.load(Ordering::SeqCst) {
            return Err(SinkClosed);
        }
        self.0.frames.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Test handle to a fake session.
#[derive(Debug, Clone)]
pub struct FakeControl(Arc<Shared>);

impl FakeControl {
    /// Frames accepted by the sink so far.
    #[must_use]
    pub fn frames(&self) -> usize {
        self.0.frames.load(Ordering::SeqCst)
    }

    /// Changes the participant count, emitting an event if it differs.
    pub fn set_participants(&self, n: usize) {
        if self.0.participants.swap(n, Ordering::SeqCst) != n {
            // No subscribers is fine.
            let _ = self.0.events.send(VoiceEvent::Participants(n));
        }
    }

    /// Ends the call: emits `Ended` and closes the sink.
    pub fn end(&self, reason: &str) {
        self.0.ended.store(true, Ordering::SeqCst);
        self.0.stalled.send_replace(false);
        let _ = self.0.events.send(VoiceEvent::Ended {
            reason: reason.to_owned(),
        });
    }

    /// While stalled, sink sends hang until released or timed out.
    pub fn stall(&self, on: bool) {
        self.0.stalled.send_replace(on);
    }
}
