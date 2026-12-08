// SPDX-License-Identifier: AGPL-3.0-or-later

//! Secret storage recovery: recover an existing identity or create a key.

use std::path::{Path, PathBuf};

use matrix_sdk::Client;
use matrix_sdk::encryption::recovery::RecoveryState;

use crate::{MatrixError, write_secret_file};

/// What [`ensure_recovery`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryOutcome {
    /// Secrets were restored with the configured recovery key.
    Recovered,
    /// Recovery was already enabled; nothing changed.
    AlreadyEnabled,
    /// Recovery was enabled and the new key saved to `file`.
    Created {
        /// Path of the new `recovery-key.txt`.
        file: PathBuf,
    },
}

/// Recovers the identity with `key`, or enables recovery when it is off.
///
/// `data_dir` is the top-level data directory (`paths.data`, for example
/// `/data`), not the Matrix state directory: a newly created key is written
/// to `<data_dir>/recovery-key.txt` (mode 0600, never overwritten) and logged
/// once at `warn` with a request to save it.
pub async fn ensure_recovery(
    client: &Client,
    key: Option<&str>,
    data_dir: &Path,
) -> Result<RecoveryOutcome, MatrixError> {
    let recovery = client.encryption().recovery();
    if let Some(key) = key {
        recovery
            .recover(key)
            .await
            .map_err(|e| MatrixError::Recovery(e.to_string()))?;
        return Ok(RecoveryOutcome::Recovered);
    }
    if recovery.state() != RecoveryState::Disabled {
        return Ok(RecoveryOutcome::AlreadyEnabled);
    }
    let new_key = recovery
        .enable()
        .await
        .map_err(|e| MatrixError::Recovery(e.to_string()))?;
    tracing::warn!(
        "created a new recovery key: {new_key} -- save it now; it is the only way to restore \
         this bot's encryption identity"
    );
    tokio::fs::create_dir_all(data_dir).await?;
    let file = data_dir.join("recovery-key.txt");
    let path = file.clone();
    tokio::task::spawn_blocking(move || write_secret_file(&path, &new_key))
        .await
        .map_err(|_| MatrixError::Task)??;
    Ok(RecoveryOutcome::Created { file })
}
