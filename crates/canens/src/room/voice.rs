// SPDX-License-Identifier: AGPL-3.0-or-later

//! Life in a call: joining under the global limit, timers and leaving.

use std::future::pending;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use canens_audio::{Driver, DriverEvent, DriverHandle};
use canens_core::{PlayerEffect, PlayerInput, PlayerState, Reply};
use canens_voice::{VoiceError, VoiceEvent, VoiceSession};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{OwnedSemaphorePermit, TryAcquireError, broadcast, mpsc};
use tokio::time::Instant;

use super::actor::RoomActor;
use super::ports::GaugeShare;

/// A joined call with its playback driver.
pub(super) struct Call {
    /// Only touched when leaving; the mutex makes the actor `Sync`, which a
    /// session need not be.
    pub(super) session: Mutex<Box<dyn VoiceSession>>,
    pub(super) driver: DriverHandle,
    events: mpsc::Receiver<DriverEvent>,
    voice: broadcast::Receiver<VoiceEvent>,
    /// The call's permit of the global limit; dropped with the call, so it
    /// is released exactly once on every exit path, panics included.
    _permit: OwnedSemaphorePermit,
    /// Counts the call in the active-calls gauge while it exists.
    _active: GaugeShare,
    /// When the bot leaves for being alone, while nobody else is there.
    alone_deadline: Option<Instant>,
    /// When the bot leaves for idling, while nothing plays.
    idle_deadline: Option<Instant>,
}

/// Why the bot leaves a call on its own.
#[derive(Debug, Clone, Copy)]
pub(super) enum Timer {
    Alone,
    Idle,
}

/// What happened in the call.
pub(super) enum CallStep {
    Driver(Option<DriverEvent>),
    Voice(Result<VoiceEvent, RecvError>),
}

/// Text of the reply when the bot may not join.
const FORBIDDEN_HINT: &str = "Give the bot a power level that allows \
    `org.matrix.msc3401.call.member` state events.";

/// Text of the reply when the bot may not open a call.
const SLOT_FORBIDDEN_HINT: &str = "Give the bot a power level that allows \
    `m.rtc.slot` state events.";

/// How long leaving a call may take before the bot goes on without it.
const LEAVE_TIMEOUT: Duration = Duration::from_secs(5);

/// Waits until `deadline`; never finishes without one.
async fn until(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => pending().await,
    }
}

impl Call {
    /// The alone and idle deadlines, copied so a timer future need not
    /// borrow the call.
    pub(super) fn deadlines(&self) -> (Option<Instant>, Option<Instant>) {
        (self.alone_deadline, self.idle_deadline)
    }
}

/// Waits for the next driver or voice event of the call; never finishes
/// without one.
pub(super) async fn call_event(call: Option<&mut Call>) -> CallStep {
    let Some(call) = call else {
        return pending().await;
    };
    tokio::select! {
        biased;
        event = call.events.recv() => CallStep::Driver(event),
        event = call.voice.recv() => CallStep::Voice(event),
    }
}

/// Waits for a deadline of the call, if it has any. The room loop polls this
/// after everything else, so an event that is ready always wins.
pub(super) async fn call_timer(deadlines: (Option<Instant>, Option<Instant>)) -> Timer {
    let (alone, idle) = deadlines;
    tokio::select! {
        () = until(alone) => Timer::Alone,
        () = until(idle) => Timer::Idle,
    }
}

impl RoomActor {
    /// Joins the room's call unless the bot is in it already; returns
    /// whether it joined just now.
    pub(super) async fn ensure_call(&mut self) -> Result<bool, String> {
        if self.call.is_some() {
            return Ok(false);
        }
        let permit = Arc::clone(&self.deps.calls)
            .try_acquire_owned()
            .map_err(|e| match e {
                TryAcquireError::NoPermits | TryAcquireError::Closed => format!(
                    "the bot is already playing in {} calls; try again later",
                    self.deps.playback.max_active_calls
                ),
            })?;
        // An early return below drops the permit.
        let session = self.deps.voice.join(&self.room).await.map_err(|e| match e {
            VoiceError::Forbidden => FORBIDDEN_HINT.to_owned(),
            VoiceError::SlotForbidden => SLOT_FORBIDDEN_HINT.to_owned(),
            VoiceError::Failed(_) => {
                tracing::warn!(room = %self.room.as_str(), error = %e, "could not join the call");
                "could not join the call; try again later".to_owned()
            }
            other => other.to_string(),
        })?;
        let (driver, events) = Driver::spawn(
            self.deps.driver.clone(),
            Arc::clone(&self.deps.source),
            session.audio_sink(),
        );
        // The driver's gain starts at 100 %.
        let mut effects = vec![PlayerEffect::Volume(self.player.volume())];
        // A track left half done by an earlier exit goes on where it was.
        match (self.player.state(), self.queue.current()) {
            (PlayerState::Paused { entry, at }, Some(current)) if current.id == *entry => {
                effects.push(PlayerEffect::Start {
                    entry: current.clone(),
                    from: *at,
                });
                effects.push(PlayerEffect::Suspend);
            }
            _ => {}
        }
        driver.apply(effects);
        let participants = session.participants();
        let voice = session.events();
        self.call = Some(Call {
            session: Mutex::new(session),
            driver,
            events,
            voice,
            _permit: permit,
            _active: GaugeShare::new(self.deps.metrics.active_calls.clone(), 1),
            alone_deadline: (participants == 0)
                .then(|| Instant::now() + self.deps.playback.alone_timeout),
            idle_deadline: None,
        });
        if participants == 0 {
            self.deps
                .chat
                .notice(
                    &self.room,
                    Reply::Notice("Join the call to listen.".to_owned()),
                )
                .await;
        }
        Ok(true)
    }

    /// Whether the bot is in the call.
    pub(super) fn in_call(&self) -> bool {
        self.call.is_some()
    }

    /// Stops the driver and leaves the call, if the bot is in one. The
    /// call's permit is released at the end.
    pub(super) async fn leave_call(&mut self) {
        let Some(call) = self.call.take() else {
            return;
        };
        self.told = None;
        let Call {
            session,
            driver,
            events,
            voice,
            _permit: permit,
            ..
        } = call;
        // The driver must not wait on a full event channel while it stops.
        drop(events);
        drop(voice);
        driver.shutdown().await;
        let session = session.into_inner().unwrap_or_else(PoisonError::into_inner);
        match tokio::time::timeout(LEAVE_TIMEOUT, session.leave()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::warn!(room = %self.room.as_str(), error = %e, "could not leave the call");
            }
            Err(_) => {
                tracing::warn!(room = %self.room.as_str(), "leaving the call timed out");
            }
        }
        drop(permit);
    }

    /// Leaves the call but keeps the queue; the player pauses where it is,
    /// and joining again continues from there.
    pub(super) async fn exit_call(&mut self) {
        // Pause holds the position. A live stream cannot pause (it only
        // mutes), so it starts over later.
        let _ = self.player.handle(&mut self.queue, PlayerInput::Pause);
        if !matches!(
            self.player.state(),
            PlayerState::Paused { .. } | PlayerState::Idle | PlayerState::Halted
        ) {
            let _ = self.player.handle(&mut self.queue, PlayerInput::Stop);
        }
        self.leave_call().await;
    }

    /// Starts the idle timer while nothing plays and stops it while
    /// something does.
    pub(super) fn refresh_idle(&mut self) {
        let busy = matches!(
            self.player.state(),
            PlayerState::Loading { .. } | PlayerState::Playing { .. }
        );
        let timeout = self.deps.playback.idle_timeout;
        if let Some(call) = self.call.as_mut() {
            if busy {
                call.idle_deadline = None;
            } else if call.idle_deadline.is_none() {
                call.idle_deadline = Some(Instant::now() + timeout);
            }
        }
    }

    pub(super) async fn voice_event(&mut self, event: Result<VoiceEvent, RecvError>) {
        match event {
            Ok(VoiceEvent::Participants(n)) => self.set_participants(n),
            Err(RecvError::Lagged(_)) => {
                let n = self.call.as_ref().map(|call| {
                    let session = call.session.lock().unwrap_or_else(PoisonError::into_inner);
                    session.participants()
                });
                if let Some(n) = n {
                    self.set_participants(n);
                }
            }
            Ok(VoiceEvent::Ended { reason }) => {
                tracing::info!(room = %self.room.as_str(), %reason, "call ended");
                self.exit_call().await;
            }
            Err(RecvError::Closed) => self.exit_call().await,
        }
    }

    /// Starts or cancels the alone timer.
    fn set_participants(&mut self, n: usize) {
        let timeout = self.deps.playback.alone_timeout;
        if let Some(call) = self.call.as_mut() {
            if n > 0 {
                call.alone_deadline = None;
            } else if call.alone_deadline.is_none() {
                call.alone_deadline = Some(Instant::now() + timeout);
            }
        }
    }
}
