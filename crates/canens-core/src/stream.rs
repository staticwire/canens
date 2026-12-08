// SPDX-License-Identifier: AGPL-3.0-or-later

//! Description of how to obtain the audio of a track. Pure data.
//!
//! URLs, header values and command arguments can carry credentials or signed
//! links, so the `Debug` implementations here never print them.

use std::fmt;

/// An HTTP header sent when opening a stream.
#[derive(Clone, PartialEq, Eq)]
pub struct Header {
    /// Header name.
    pub name: String,
    /// Header value; redacted in `Debug` output.
    pub value: String,
}

impl fmt::Debug for Header {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Header")
            .field("name", &self.name)
            .field("value", &"<redacted>")
            .finish()
    }
}

/// Where the media bytes come from.
#[derive(Clone, PartialEq, Eq)]
pub enum StreamInput {
    /// ffmpeg opens the URL itself (`YouTube` media URLs).
    Url {
        /// Media URL.
        url: String,
        /// Extra request headers.
        headers: Vec<Header>,
    },
    /// The net layer fetches the URL through the guarded client and pipes it
    /// to ffmpeg.
    Fetched {
        /// Media URL.
        url: String,
        /// Whether the stream carries ICY metadata to demultiplex.
        icy: bool,
    },
    /// A process writes the media to stdout (yt-dlp fallback).
    Command {
        /// Program to run.
        program: String,
        /// Its arguments.
        args: Vec<String>,
    },
}

impl fmt::Debug for StreamInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Url { headers, .. } => f
                .debug_struct("Url")
                .field("url", &"<redacted>")
                .field("headers", headers)
                .finish(),
            Self::Fetched { icy, .. } => f
                .debug_struct("Fetched")
                .field("url", &"<redacted>")
                .field("icy", icy)
                .finish(),
            Self::Command { program, args } => f
                .debug_struct("Command")
                .field("program", program)
                .field("args", &format_args!("<{} redacted>", args.len()))
                .finish(),
        }
    }
}

/// A resolved, playable stream.
#[derive(Clone, PartialEq, Eq)]
pub struct StreamSpec {
    /// Where the media comes from.
    pub input: StreamInput,
    /// Whether the stream is live.
    pub live: bool,
    /// Whether restarting at an offset is possible.
    pub seekable: bool,
}

impl fmt::Debug for StreamSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamSpec")
            .field("input", &self.input)
            .field("live", &self.live)
            .field("seekable", &self.seekable)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dump(spec: &StreamSpec) -> String {
        format!("{spec:?} {:#?}", spec.input)
    }

    #[test]
    fn debug_never_prints_secrets() {
        let specs = [
            StreamInput::Url {
                url: "https://media.example.org/sig=SECRETURL".into(),
                headers: vec![Header {
                    name: "Cookie".into(),
                    value: "SECRETHEADER".into(),
                }],
            },
            StreamInput::Fetched {
                url: "https://radio.example.org/SECRETURL".into(),
                icy: true,
            },
            StreamInput::Command {
                program: "yt-dlp".into(),
                args: vec!["--cookies".into(), "SECRETARG".into()],
            },
        ];
        for input in specs {
            let text = dump(&StreamSpec {
                input,
                live: false,
                seekable: true,
            });
            assert!(!text.contains("SECRET"), "leaked: {text}");
            assert!(!text.contains("example.org"), "leaked: {text}");
        }
    }

    #[test]
    fn debug_keeps_non_secret_fields() {
        let text = format!(
            "{:?}",
            StreamInput::Url {
                url: "u".into(),
                headers: vec![Header {
                    name: "Cookie".into(),
                    value: "v".into(),
                }],
            }
        );
        assert!(text.contains("Cookie"));
        assert!(text.contains("<redacted>"));
    }
}
