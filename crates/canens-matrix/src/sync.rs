// SPDX-License-Identifier: AGPL-3.0-or-later

//! The sync loop: start it, wait for the first sync, stop it.

use std::time::Duration;

use matrix_sdk::Client;
use matrix_sdk_ui::sync_service::{State, SyncService};

use crate::{MatrixError, sdk_err};

/// A running sync loop of the bot's client.
pub struct SyncLoop {
    service: SyncService,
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
            .build()
            .await
            .map_err(sdk_err)?;
        service.start().await;
        Ok(Self { service })
    }

    /// Waits until the service runs, for at most `limit`. A service that
    /// stops with an error is reported as one.
    pub async fn wait_running(&self, limit: Duration) -> Result<(), MatrixError> {
        let mut states = self.service.state();
        let wait = async {
            while let Some(state) = states.next().await {
                match state {
                    State::Running => return Ok(()),
                    State::Error(e) => return Err(sdk_err(e)),
                    State::Terminated => {
                        return Err(sdk_err("the sync service stopped before it ran"));
                    }
                    State::Idle | State::Offline => {}
                }
            }
            Err(sdk_err("the sync service ended before it ran"))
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
