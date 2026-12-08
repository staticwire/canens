// SPDX-License-Identifier: AGPL-3.0-or-later

//! Secret storage recovery: recover an existing identity or create a key.

use std::path::{Path, PathBuf};
use std::time::Duration;

use futures_util::StreamExt;
use matrix_sdk::Client;
use matrix_sdk::encryption::recovery::RecoveryState;

use crate::{MatrixError, write_secret_file};

/// How long to wait for the SDK to learn the recovery state at startup.
const STATE_TIMEOUT: Duration = Duration::from_secs(30);

/// What [`ensure_recovery`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryOutcome {
    /// Secrets were restored with the configured recovery key (state
    /// `Incomplete`: secret storage exists but this device lacked secrets).
    Recovered,
    /// Recovery was already enabled and this device holds all secrets (state
    /// `Enabled`); nothing changed.
    AlreadyEnabled,
    /// Recovery was off (state `Disabled`), so it was enabled and the new key
    /// saved to `file`.
    Created {
        /// Path of the new `recovery-key.txt`.
        file: PathBuf,
    },
}

/// What to do for a settled recovery state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    /// Nothing to do.
    Nothing,
    /// Create secret storage and a new key.
    Enable,
    /// Restore the secrets with the configured key.
    Recover,
    /// Secrets are missing and no key is configured.
    NeedKey,
    /// The state never became known.
    Unresolved,
}

/// Pure state-to-action decision.
fn decide(state: RecoveryState, has_key: bool) -> Action {
    match state {
        RecoveryState::Enabled => Action::Nothing,
        RecoveryState::Disabled => Action::Enable,
        RecoveryState::Incomplete if has_key => Action::Recover,
        RecoveryState::Incomplete => Action::NeedKey,
        RecoveryState::Unknown => Action::Unresolved,
    }
}

/// Waits (bounded) until the recovery state is no longer `Unknown`.
async fn settled_state(client: &Client) -> RecoveryState {
    let recovery = client.encryption().recovery();
    let state = recovery.state();
    if state != RecoveryState::Unknown {
        return state;
    }
    let mut stream = recovery.state_stream();
    let wait = async {
        while let Some(s) = stream.next().await {
            if s != RecoveryState::Unknown {
                return s;
            }
        }
        RecoveryState::Unknown
    };
    tokio::time::timeout(STATE_TIMEOUT, wait)
        .await
        .unwrap_or(RecoveryState::Unknown)
}

/// Recovers the identity with `key`, or enables recovery when it is off.
///
/// The recovery state is first settled (up to 30 s while `Unknown`). `Enabled`
/// returns [`RecoveryOutcome::AlreadyEnabled`]; `Disabled` enables recovery;
/// `Incomplete` restores the secrets with `key`, or fails when no key is
/// configured; a state still `Unknown` after the wait is an error.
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
    let state = settled_state(client).await;
    match decide(state, key.is_some()) {
        Action::Nothing => Ok(RecoveryOutcome::AlreadyEnabled),
        Action::Unresolved => Err(MatrixError::Recovery(
            "the recovery state could not be determined; check the homeserver connection".into(),
        )),
        Action::NeedKey => Err(MatrixError::Recovery(
            "secret storage exists but this device lacks its secrets; set matrix.recovery_key \
             to the account's recovery key"
                .into(),
        )),
        Action::Recover => {
            let key = key.unwrap_or_default();
            recovery
                .recover(key)
                .await
                .map_err(|e| MatrixError::Recovery(e.to_string()))?;
            Ok(RecoveryOutcome::Recovered)
        }
        Action::Enable => {
            let new_key = recovery
                .enable()
                .await
                .map_err(|e| MatrixError::Recovery(e.to_string()))?;
            let file = data_dir.join("recovery-key.txt");
            let written = write_key_file(data_dir, &file, new_key.clone()).await;
            tracing::warn!(
                "created a new recovery key: {new_key} -- save it now; it is the only way to \
                 restore this bot's encryption identity"
            );
            match written {
                Ok(()) => Ok(RecoveryOutcome::Created { file }),
                Err(e) => Err(MatrixError::Recovery(format!(
                    "recovery is enabled and the new key was logged above, but saving it to \
                     {} failed: {e}",
                    file.display()
                ))),
            }
        }
    }
}

/// Writes the new key to `file`, creating `data_dir` first.
async fn write_key_file(data_dir: &Path, file: &Path, key: String) -> Result<(), MatrixError> {
    crate::create_private_dir(data_dir).await?;
    let path = file.to_path_buf();
    tokio::task::spawn_blocking(move || write_secret_file(&path, &key))
        .await
        .map_err(|_| MatrixError::Task)??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decides_per_state() {
        use RecoveryState::*;
        assert_eq!(decide(Enabled, false), Action::Nothing);
        assert_eq!(decide(Enabled, true), Action::Nothing);
        assert_eq!(decide(Disabled, false), Action::Enable);
        assert_eq!(decide(Disabled, true), Action::Enable);
        assert_eq!(decide(Incomplete, true), Action::Recover);
        assert_eq!(decide(Incomplete, false), Action::NeedKey);
        assert_eq!(decide(Unknown, true), Action::Unresolved);
        assert_eq!(decide(Unknown, false), Action::Unresolved);
    }
}
