// SPDX-License-Identifier: AGPL-3.0-or-later

//! The sync loop: start it, wait for the first sync, watch it, restart it
//! after a failure, stop it.

use std::pin::Pin;
use std::time::Duration;

use futures_util::{Stream, StreamExt};

use matrix_sdk::Client;
use matrix_sdk_ui::sync_service::{State, SyncService};

use crate::{MatrixError, sdk_err};

/// How many timeline events each room gets in one sliding sync response. The
/// SDK default is 1, which would lose all but the last command of a burst.
const TIMELINE_LIMIT: u32 = 20;
/// First wait before a restart.
const RESTART_MIN: Duration = Duration::from_secs(1);
/// Longest wait before a restart.
const RESTART_MAX: Duration = Duration::from_secs(60);

/// A change in the health of the sync loop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncEvent {
    /// The loop syncs.
    Running,
    /// The server cannot be reached; the SDK retries by itself.
    Offline,
    /// The loop stopped and needs [`SyncLoop::restart`].
    Failed(String),
}

impl SyncEvent {
    /// The event for a service state; `None` for a state that says nothing
    /// new (the idle state before the first start).
    fn from_state(state: &State) -> Option<Self> {
        match state {
            State::Running => Some(Self::Running),
            State::Offline => Some(Self::Offline),
            State::Error(e) => Some(Self::Failed(e.to_string())),
            State::Terminated => Some(Self::Failed("the sync service stopped".to_owned())),
            State::Idle => None,
        }
    }
}

/// What to do after a [`SyncEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Verdict {
    /// Whether the bot can serve commands now.
    pub ready: bool,
    /// Restart the loop after this wait, if set.
    pub restart_in: Option<Duration>,
}

/// Decides how to react to sync events: readiness, and restarts with a
/// doubling wait that a running loop resets.
#[derive(Debug, Clone, Copy)]
pub struct Supervisor {
    next_wait: Duration,
}

impl Default for Supervisor {
    fn default() -> Self {
        Self {
            next_wait: RESTART_MIN,
        }
    }
}

impl Supervisor {
    /// Reacts to `event`.
    pub fn on_event(&mut self, event: &SyncEvent) -> Verdict {
        match event {
            SyncEvent::Running => {
                self.next_wait = RESTART_MIN;
                Verdict {
                    ready: true,
                    restart_in: None,
                }
            }
            SyncEvent::Offline => Verdict {
                ready: false,
                restart_in: None,
            },
            SyncEvent::Failed(_) => {
                let wait = self.next_wait;
                self.next_wait = (wait * 2).min(RESTART_MAX);
                Verdict {
                    ready: false,
                    restart_in: Some(wait),
                }
            }
        }
    }
}

/// A running sync loop of the bot's client.
pub struct SyncLoop {
    service: SyncService,
    watch: Pin<Box<dyn Stream<Item = State> + Send>>,
}

impl std::fmt::Debug for SyncLoop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncLoop").finish_non_exhaustive()
    }
}

impl SyncLoop {
    /// Builds the sync service on `client` and starts it.
    pub async fn start(client: &Client) -> Result<Self, MatrixError> {
        let service = SyncService::builder(client.clone())
            .with_offline_mode()
            .with_room_list_timeline_limit(TIMELINE_LIMIT)
            .build()
            .await
            .map_err(sdk_err)?;
        let watch = Box::pin(service.state());
        service.start().await;
        Ok(Self { service, watch })
    }

    /// Waits for the next change in the health of the loop. `None` means the
    /// service is gone.
    pub async fn next_event(&mut self) -> Option<SyncEvent> {
        loop {
            let state = self.watch.next().await?;
            if let Some(event) = SyncEvent::from_state(&state) {
                return Some(event);
            }
        }
    }

    /// Starts the loop again after it failed.
    pub async fn restart(&self) {
        self.service.start().await;
    }

    /// Waits until the service runs, for at most `limit`. A service that
    /// stops with an error is reported as one.
    pub async fn wait_running(&self, limit: Duration) -> Result<(), MatrixError> {
        let mut states = self.service.state();
        let wait = async {
            // The stream yields changes only, and `start` sets `Running` at once.
            let mut state = states.next_now();
            loop {
                match state {
                    State::Running => return Ok(()),
                    State::Error(e) => return Err(sdk_err(e)),
                    State::Terminated => {
                        return Err(sdk_err("the sync service stopped before it ran"));
                    }
                    State::Idle | State::Offline => {}
                }
                state = states
                    .next()
                    .await
                    .ok_or_else(|| sdk_err("the sync service ended before it ran"))?;
            }
        };
        tokio::time::timeout(limit, wait)
            .await
            .map_err(|_| sdk_err("the first sync did not finish in time"))?
    }

    /// Stops the sync loop.
    pub async fn stop(&self) {
        self.service.stop().await;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn failed() -> SyncEvent {
        SyncEvent::Failed("boom".to_owned())
    }

    #[test]
    fn failures_back_off_up_to_the_limit_and_running_resets() {
        let mut sup = Supervisor::default();
        let waits: Vec<_> = (0..8)
            .map(|_| sup.on_event(&failed()).restart_in.unwrap().as_secs())
            .collect();
        assert_eq!(waits, [1, 2, 4, 8, 16, 32, 60, 60]);
        assert_eq!(
            sup.on_event(&SyncEvent::Running),
            Verdict {
                ready: true,
                restart_in: None
            }
        );
        assert_eq!(sup.on_event(&failed()).restart_in, Some(RESTART_MIN));
    }

    #[test]
    fn offline_is_not_ready_and_needs_no_restart() {
        let mut sup = Supervisor::default();
        assert_eq!(
            sup.on_event(&SyncEvent::Offline),
            Verdict {
                ready: false,
                restart_in: None
            }
        );
    }

    #[test]
    fn states_map_to_events() {
        assert_eq!(SyncEvent::from_state(&State::Idle), None);
        assert_eq!(
            SyncEvent::from_state(&State::Running),
            Some(SyncEvent::Running)
        );
        assert_eq!(
            SyncEvent::from_state(&State::Offline),
            Some(SyncEvent::Offline)
        );
        assert!(matches!(
            SyncEvent::from_state(&State::Terminated),
            Some(SyncEvent::Failed(_))
        ));
    }
}
