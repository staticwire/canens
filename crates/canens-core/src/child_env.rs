// SPDX-License-Identifier: AGPL-3.0-or-later

//! The environment handed to child processes.
//!
//! The bot's own environment carries secrets (for example the Matrix password
//! or `YouTube` cookies), so children start from an empty environment and get
//! back only the variables listed here. Callers pass the variables in; this
//! module does no I/O.

use std::ffi::{OsStr, OsString};

/// Variables passed through unchanged, when the parent has them.
const ALLOWED: [&str; 12] = [
    "PATH",
    "LANG",
    "LC_ALL",
    "TZ",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
];

/// Whether a child process may inherit the variable `name`: the names in
/// the allowlist and the locale categories `LC_*`.
#[must_use]
pub fn is_inherited(name: &OsStr) -> bool {
    name.to_str()
        .is_some_and(|name| ALLOWED.contains(&name) || name.starts_with("LC_"))
}

/// Keeps the variables of `vars` a child process may inherit.
pub fn child_env(
    vars: impl IntoIterator<Item = (OsString, OsString)>,
) -> impl Iterator<Item = (OsString, OsString)> {
    vars.into_iter().filter(|(name, _)| is_inherited(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(name: &str, value: &str) -> (OsString, OsString) {
        (name.into(), value.into())
    }

    #[test]
    fn keeps_only_allowlisted_variables() {
        let vars = vec![
            pair("PATH", "/usr/bin"),
            pair("LANG", "C.UTF-8"),
            pair("LC_CTYPE", "C.UTF-8"),
            pair("https_proxy", "http://proxy.example.org:3128"),
            pair("SSL_CERT_FILE", "/etc/ssl/cert.pem"),
            pair("CANENS_MATRIX__PASSWORD", "secret"),
            pair("CANENS_YOUTUBE__COOKIES", "secret"),
            pair("HOME", "/var/lib/canens"),
            pair("XDG_CACHE_HOME", "/var/lib/canens/.cache"),
            pair("LD_PRELOAD", "/x.so"),
        ];
        let kept: Vec<String> = child_env(vars)
            .map(|(n, _)| n.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            kept,
            ["PATH", "LANG", "LC_CTYPE", "https_proxy", "SSL_CERT_FILE"]
        );
    }

    #[test]
    fn non_utf8_names_are_dropped() {
        use std::os::unix::ffi::OsStringExt;
        let name = OsString::from_vec(vec![b'L', b'C', b'_', 0xff]);
        assert!(!is_inherited(&name));
    }
}
