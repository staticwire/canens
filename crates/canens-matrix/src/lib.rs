// SPDX-License-Identifier: AGPL-3.0-or-later

//! Matrix client: login, sync and call signalling for Canens.

mod direct;
mod inbound;
mod invites;
mod outbound;
mod recovery;
mod render;
mod session;
mod sync;

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

pub use matrix_sdk::Client;
use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::encryption::EncryptionSettings;
use matrix_sdk::{SessionMeta, SessionTokens};
use url::Url;

pub use inbound::{
    InboundFilter, Incoming, addressed, power_level, power_level_with_creators, rules_from_json,
    spawn_inbound,
};
pub use invites::{InvitePolicy, spawn_invite_handler};
pub use outbound::{Outbox, notice_content};
pub use recovery::{RecoveryOutcome, ensure_recovery};
pub use render::{Rendered, render};
pub use session::{load_session, save_session, write_secret_file};
pub use sync::{Supervisor, SyncEvent, SyncLoop, Verdict};

/// Display name of the bot's device on the homeserver.
const DEVICE_NAME: &str = "Canens";

/// Errors of the Matrix client. Messages never contain secrets.
#[derive(Debug, thiserror::Error)]
pub enum MatrixError {
    /// Neither a saved session, a password nor an access token is available.
    #[error("no saved session, password or access token is configured")]
    NoCredentials,
    /// The homeserver or the SDK rejected a request.
    #[error("matrix request failed: {0}")]
    Sdk(String),
    /// The saved session file could not be parsed.
    #[error("saved session is invalid: {0}")]
    Session(String),
    /// A file operation failed.
    #[error("file operation failed: {0}")]
    Io(#[from] std::io::Error),
    /// Setting up or recovering encryption failed.
    #[error("encryption setup failed: {0}")]
    Recovery(String),
    /// The homeserver refused the request for lack of power (`M_FORBIDDEN`).
    #[error("the homeserver refused: not enough power in the room")]
    Forbidden,
    /// A background file task failed.
    #[error("background task failed")]
    Task,
}

/// Connection settings of the bot account.
#[derive(Clone)]
pub struct MatrixSettings {
    /// Client API base URL of the homeserver.
    pub homeserver: Url,
    /// Bot user name or full user ID.
    pub user: String,
    /// Account password, used for the first login.
    pub password: Option<String>,
    /// Access token, used instead of a password for the first login.
    pub access_token: Option<String>,
    /// Secret storage recovery key of an existing identity.
    pub recovery_key: Option<String>,
    /// Passphrase that encrypts the SQLite store.
    pub store_passphrase: Option<String>,
    /// Matrix state directory `<paths.data>/matrix`: holds `store/` and
    /// `session.json`. The recovery key goes to the parent data directory.
    pub data_dir: PathBuf,
}

impl fmt::Debug for MatrixSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redact = |o: &Option<String>| o.as_ref().map(|_| "<redacted>");
        f.debug_struct("MatrixSettings")
            .field("homeserver", &self.homeserver.as_str())
            .field("user", &self.user)
            .field("password", &redact(&self.password))
            .field("access_token", &redact(&self.access_token))
            .field("recovery_key", &redact(&self.recovery_key))
            .field("store_passphrase", &redact(&self.store_passphrase))
            .field("data_dir", &self.data_dir)
            .finish()
    }
}

/// How long the homeserver may hold back a command or a message with one answer.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(10);

fn sdk_err(e: impl fmt::Display) -> MatrixError {
    MatrixError::Sdk(e.to_string())
}

/// Waits for `request` at most [`ANSWER_TIMEOUT`].
async fn in_time<T>(
    request: impl Future<Output = matrix_sdk::Result<T>>,
) -> Result<T, MatrixError> {
    tokio::time::timeout(ANSWER_TIMEOUT, request)
        .await
        .map_err(|_| sdk_err("the homeserver did not answer in time"))?
        .map_err(sdk_err)
}

/// Builds the client, then restores the saved session or logs in once.
///
/// The SQLite store lives in `<data_dir>/store` and the session in
/// `<data_dir>/session.json` (mode 0600). Waits for the end-to-end
/// encryption initialisation tasks before returning.
pub async fn connect(s: &MatrixSettings) -> Result<Client, MatrixError> {
    create_private_dir(&s.data_dir.join("store")).await?;
    let client = Client::builder()
        .homeserver_url(s.homeserver.as_str())
        .sqlite_store(s.data_dir.join("store"), s.store_passphrase.as_deref())
        .with_encryption_settings(EncryptionSettings {
            auto_enable_cross_signing: true,
            ..EncryptionSettings::default()
        })
        .build()
        .await
        .map_err(sdk_err)?;

    let session_path = s.data_dir.join("session.json");
    let path = session_path.clone();
    let saved = tokio::task::spawn_blocking(move || load_session(&path))
        .await
        .map_err(|_| MatrixError::Task)??;
    if let Some(saved) = saved {
        client.restore_session(saved).await.map_err(sdk_err)?;
        tracing::info!("restored the saved matrix session");
    } else {
        let session = if let Some(password) = &s.password {
            client
                .matrix_auth()
                .login_username(&s.user, password)
                .initial_device_display_name(DEVICE_NAME)
                .send()
                .await
                .map_err(sdk_err)?;
            client
                .matrix_auth()
                .session()
                .ok_or_else(|| sdk_err("no session after login"))?
        } else if let Some(token) = &s.access_token {
            let session = session_for_token(&s.homeserver, token).await?;
            client
                .restore_session(session.clone())
                .await
                .map_err(sdk_err)?;
            session
        } else {
            return Err(MatrixError::NoCredentials);
        };
        tokio::task::spawn_blocking(move || save_session(&session_path, &session))
            .await
            .map_err(|_| MatrixError::Task)??;
        tracing::info!("logged in and saved the matrix session");
    }
    client
        .encryption()
        .wait_for_e2ee_initialization_tasks()
        .await;
    Ok(client)
}

/// Creates `dir` and its parents with mode 0700 (existing dirs are kept).
pub(crate) async fn create_private_dir(dir: &std::path::Path) -> std::io::Result<()> {
    let dir = dir.to_path_buf();
    tokio::task::spawn_blocking(move || {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
    })
    .await
    .map_err(std::io::Error::other)?
}

/// Resolves the user and device of an access token with `whoami`.
async fn session_for_token(homeserver: &Url, token: &str) -> Result<MatrixSession, MatrixError> {
    let mut base = homeserver.clone();
    if !base.path().ends_with('/') {
        let path = format!("{}/", base.path());
        base.set_path(&path);
    }
    let url = base
        .join("_matrix/client/v3/account/whoami")
        .map_err(sdk_err)?;
    let http = matrix_sdk::reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(sdk_err)?;
    let bytes = http
        .get(url)
        .bearer_auth(token)
        .send()
        .await
        .map_err(sdk_err)?
        .error_for_status()
        .map_err(sdk_err)?
        .bytes()
        .await
        .map_err(sdk_err)?;
    let body: serde_json::Value = serde_json::from_slice(&bytes).map_err(sdk_err)?;
    let field = |name: &str| body.get(name).and_then(|v| v.as_str()).map(str::to_owned);
    let user_id = field("user_id").ok_or_else(|| sdk_err("whoami returned no user_id"))?;
    let device_id =
        field("device_id").ok_or_else(|| sdk_err("the access token is not bound to a device"))?;
    Ok(MatrixSession {
        meta: SessionMeta {
            user_id: user_id.try_into().map_err(sdk_err)?,
            device_id: device_id.into(),
        },
        tokens: SessionTokens {
            access_token: token.to_owned(),
            refresh_token: None,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::create_private_dir;
    use std::os::unix::fs::PermissionsExt;

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn private_dirs_are_0700() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = tmp.path().join("matrix").join("store");
        create_private_dir(&store).await.expect("create");
        create_private_dir(&store).await.expect("idempotent");
        for d in [store.clone(), store.parent().expect("parent").to_path_buf()] {
            let mode = std::fs::metadata(&d).expect("meta").permissions().mode();
            assert_eq!(mode & 0o777, 0o700, "{}", d.display());
        }
    }
}
