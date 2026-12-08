// SPDX-License-Identifier: AGPL-3.0-or-later

//! Secret files: the saved session and the recovery key.

use std::fs::OpenOptions;
use std::io::{ErrorKind, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use matrix_sdk::authentication::matrix::MatrixSession;

use crate::MatrixError;

/// Creates `path` with mode 0600 and writes `contents`.
///
/// The file is created with `O_EXCL` and the mode set at creation, so an
/// existing file is never overwritten (`AlreadyExists`) and the secret is
/// never readable by others, not even briefly.
pub fn write_secret_file(path: &Path, contents: &str) -> std::io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(contents.as_bytes())?;
    file.sync_all()
}

/// Writes the session (it holds the access token) to `path` with mode 0600,
/// replacing an earlier file through a temporary sibling.
pub fn save_session(path: &Path, session: &MatrixSession) -> Result<(), MatrixError> {
    let json = serde_json::to_string(session).map_err(|e| MatrixError::Session(e.to_string()))?;
    let tmp = path.with_extension("json.tmp");
    match std::fs::remove_file(&tmp) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    write_secret_file(&tmp, &json)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Reads the saved session; `None` when the file does not exist.
pub fn load_session(path: &Path) -> Result<Option<MatrixSession>, MatrixError> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| MatrixError::Session(e.to_string())),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}
