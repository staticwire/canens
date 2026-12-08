// SPDX-License-Identifier: AGPL-3.0-or-later

//! Decoding of a stream into PCM frames with an ffmpeg child process.
//!
//! Arguments, headers and URLs can carry cookies or signed links, so nothing
//! here logs them, and errors never include them.
//!
//! Back-pressure: a reader task turns ffmpeg's stdout into frames and sends
//! them through a bounded channel. When the consumer stops calling
//! [`Decoder::next`], the channel fills, the reader stops reading, the pipe
//! fills and ffmpeg blocks; for `Fetched` inputs the feeder then blocks on
//! ffmpeg's stdin and stops reading the HTTP body.
//!
//! Timeouts: the first-byte and stall timeouts wrap the channel receive inside
//! [`Decoder::next`], so they only run while the consumer is polling. A
//! paused consumer finds buffered frames when it resumes and is never told
//! the stream stalled.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use canens_core::stream::{Header, StreamInput, StreamSpec};
use canens_net::{IcyDemux, NetPolicy};
use rustix::process::{Pid, Signal, kill_process};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::{Frame, Framer};

/// Frames buffered between the reader task and the consumer (0.5 s).
const CHANNEL_FRAMES: usize = 50;
/// Lines of ffmpeg stderr kept for error reports.
const STDERR_LINES: usize = 20;
/// Longest stderr line kept, in bytes.
const STDERR_LINE_BYTES: usize = 512;
/// Read size for ffmpeg stdout.
const READ_BYTES: usize = 64 * 1024;

/// Time limits of a decoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timeouts {
    /// Longest wait for the first frame while the consumer polls.
    pub first_byte: Duration,
    /// Longest wait for a later frame while the consumer polls.
    pub stall: Duration,
    /// Time between SIGTERM and SIGKILL when stopping.
    pub kill_grace: Duration,
}

/// How to run ffmpeg.
#[derive(Debug, Clone)]
pub struct FfmpegConfig {
    pub program: PathBuf,
    pub timeouts: Timeouts,
    /// Policy for `Fetched` inputs, which Canens downloads itself.
    pub net: NetPolicy,
}

/// Decoder errors. Display never includes a URL, header or argument.
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("failed to start the decoder")]
    Spawn,
    #[error("no audio before the first-byte timeout")]
    FirstByteTimeout,
    #[error("the stream stalled")]
    Stalled,
    /// ffmpeg failed. `stderr_tail` holds its last stderr lines with every
    /// `http://` and `https://` token removed.
    #[error("ffmpeg exited with code {code:?}")]
    Exit {
        code: Option<i32>,
        stderr_tail: String,
    },
    /// Fetching a `Fetched` input failed. The message never includes a URL.
    #[error("network error: {0}")]
    Net(String),
}

/// What the decoder produced next.
#[derive(Debug)]
pub enum DecodeEvent {
    Frame(Frame),
    /// A new ICY stream title of a `Fetched` input.
    IcyTitle(String),
    /// The stream ended normally. Also returned by every call after the end.
    Ended,
    Failed(DecodeError),
}

/// Messages from the reader and feeder tasks.
enum Msg {
    Frame(Frame),
    Title(String),
    Failed(DecodeError),
    /// ffmpeg closed its stdout.
    Eof,
}

type Tail = Arc<Mutex<VecDeque<String>>>;

/// A running ffmpeg decoder, with the process feeding it if any.
#[derive(Debug)]
pub struct Decoder {
    ffmpeg: Child,
    /// The `Command` input process, piped into ffmpeg's stdin.
    source: Option<Child>,
    rx: mpsc::Receiver<Msg>,
    reader: JoinHandle<()>,
    stderr: JoinHandle<()>,
    feeder: Option<JoinHandle<()>>,
    tail: Tail,
    timeouts: Timeouts,
    got_frame: bool,
    finished: bool,
}

impl std::fmt::Debug for Msg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Frame(_) => "Frame",
            Self::Title(_) => "Title",
            Self::Failed(_) => "Failed",
            Self::Eof => "Eof",
        })
    }
}

impl Decoder {
    /// Starts decoding `spec` from offset `from`. Fails only when a process
    /// cannot be spawned; everything else arrives through [`Decoder::next`].
    pub async fn start(
        cfg: &FfmpegConfig,
        spec: &StreamSpec,
        from: Duration,
    ) -> Result<Self, DecodeError> {
        let mut cmd = Command::new(&cfg.program);
        cmd.args(ffmpeg_args(&spec.input, from))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut source = None;
        match &spec.input {
            StreamInput::Url { .. } => {
                cmd.stdin(Stdio::null());
            }
            StreamInput::Fetched { .. } => {
                cmd.stdin(Stdio::piped());
            }
            StreamInput::Command { program, args } => {
                let mut child = Command::new(program)
                    .args(args)
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .kill_on_drop(true)
                    .spawn()
                    .map_err(|_| DecodeError::Spawn)?;
                let piped = child
                    .stdout
                    .take()
                    .and_then(|out| out.into_owned_fd().ok())
                    .map(Stdio::from);
                let Some(piped) = piped else {
                    terminate(&mut child, cfg.timeouts.kill_grace).await;
                    return Err(DecodeError::Spawn);
                };
                cmd.stdin(piped);
                source = Some(child);
            }
        }

        let Ok(mut ffmpeg) = cmd.spawn() else {
            if let Some(child) = source.as_mut() {
                terminate(child, cfg.timeouts.kill_grace).await;
            }
            return Err(DecodeError::Spawn);
        };
        let (Some(stdout), Some(stderr)) = (ffmpeg.stdout.take(), ffmpeg.stderr.take()) else {
            terminate(&mut ffmpeg, cfg.timeouts.kill_grace).await;
            if let Some(child) = source.as_mut() {
                terminate(child, cfg.timeouts.kill_grace).await;
            }
            return Err(DecodeError::Spawn);
        };

        let (tx, rx) = mpsc::channel(CHANNEL_FRAMES);
        let tail: Tail = Arc::default();
        let feeder = match (&spec.input, ffmpeg.stdin.take()) {
            (StreamInput::Fetched { url, icy }, Some(stdin)) => Some(tokio::spawn(feed(
                cfg.net,
                url.clone(),
                *icy,
                stdin,
                tx.clone(),
            ))),
            _ => None,
        };
        let reader = tokio::spawn(read_frames(stdout, tx));
        let stderr = tokio::spawn(collect_stderr(stderr, Arc::clone(&tail)));

        Ok(Self {
            ffmpeg,
            source,
            rx,
            reader,
            stderr,
            feeder,
            tail,
            timeouts: cfg.timeouts,
            got_frame: false,
            finished: false,
        })
    }

    /// PID of the ffmpeg process while it has not been reaped.
    #[must_use]
    pub fn pid(&self) -> Option<u32> {
        self.ffmpeg.id()
    }

    /// Waits for the next event. Nothing is read while this is not polled,
    /// and the timeouts only run while it is.
    pub async fn next(&mut self) -> DecodeEvent {
        if self.finished {
            return DecodeEvent::Ended;
        }
        let limit = if self.got_frame {
            self.timeouts.stall
        } else {
            self.timeouts.first_byte
        };
        match tokio::time::timeout(limit, self.rx.recv()).await {
            Ok(Some(Msg::Frame(frame))) => {
                self.got_frame = true;
                DecodeEvent::Frame(frame)
            }
            Ok(Some(Msg::Title(title))) => DecodeEvent::IcyTitle(title),
            Ok(Some(Msg::Failed(err))) => {
                self.finished = true;
                DecodeEvent::Failed(err)
            }
            // The reader also ends without `Eof` if it panicked; the exit
            // status decides either way.
            Ok(Some(Msg::Eof) | None) => {
                self.finished = true;
                self.exit_event().await
            }
            Err(_) => {
                self.finished = true;
                DecodeEvent::Failed(if self.got_frame {
                    DecodeError::Stalled
                } else {
                    DecodeError::FirstByteTimeout
                })
            }
        }
    }

    /// Stops both processes: SIGTERM, then SIGKILL after `kill_grace`. Every
    /// child is waited for, so none is left as a zombie.
    pub async fn stop(mut self) {
        if let Some(feeder) = self.feeder.take() {
            feeder.abort();
        }
        self.reader.abort();
        let grace = self.timeouts.kill_grace;
        let source = async {
            if let Some(child) = self.source.as_mut() {
                terminate(child, grace).await;
            }
        };
        tokio::join!(terminate(&mut self.ffmpeg, grace), source);
        self.stderr.abort();
    }

    /// Turns ffmpeg's exit into `Ended` or `Exit` once stdout is closed.
    async fn exit_event(&mut self) -> DecodeEvent {
        let grace = self.timeouts.kill_grace;
        // ffmpeg exits right after closing stdout; bound the wait anyway.
        let status = match tokio::time::timeout(self.timeouts.stall, self.ffmpeg.wait()).await {
            Ok(Ok(status)) => Some(status),
            Ok(Err(_)) => None,
            Err(_) => {
                terminate(&mut self.ffmpeg, grace).await;
                None
            }
        };
        if let Some(child) = self.source.as_mut() {
            terminate(child, grace).await;
        }
        if status.is_some_and(|s| s.success()) {
            return DecodeEvent::Ended;
        }
        // stderr reaches EOF once ffmpeg is gone; wait for the last lines.
        let _ = tokio::time::timeout(grace, &mut self.stderr).await;
        let stderr_tail = self
            .tail
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("\n");
        DecodeEvent::Failed(DecodeError::Exit {
            code: status.and_then(|s| s.code()),
            stderr_tail,
        })
    }
}

/// Builds ffmpeg's argument list. Never log it: it can carry secrets.
fn ffmpeg_args(input: &StreamInput, from: Duration) -> Vec<String> {
    let mut args: Vec<String> = ["-hide_banner", "-loglevel", "error"]
        .map(String::from)
        .to_vec();
    if matches!(input, StreamInput::Url { .. }) {
        args.push("-nostdin".into());
    }
    if !from.is_zero() {
        args.push("-ss".into());
        args.push(format!("{:.3}", from.as_secs_f64()));
    }
    let source = match input {
        StreamInput::Url { url, headers } => {
            args.extend(
                [
                    "-reconnect",
                    "1",
                    "-reconnect_streamed",
                    "1",
                    "-reconnect_delay_max",
                    "5",
                ]
                .map(String::from),
            );
            let headers = header_lines(headers);
            if !headers.is_empty() {
                args.push("-headers".into());
                args.push(headers);
            }
            url.clone()
        }
        StreamInput::Fetched { .. } | StreamInput::Command { .. } => "pipe:0".into(),
    };
    args.push("-i".into());
    args.push(source);
    args.extend(["-vn", "-ac", "2", "-ar", "48000", "-f", "s16le", "pipe:1"].map(String::from));
    args
}

/// `Name: value\r\n` lines for `-headers`. A header containing CR or LF is
/// dropped, so it cannot inject further headers.
fn header_lines(headers: &[Header]) -> String {
    let mut out = String::new();
    for h in headers {
        if !(h.name.contains(['\r', '\n']) || h.value.contains(['\r', '\n'])) {
            out.push_str(&h.name);
            out.push_str(": ");
            out.push_str(&h.value);
            out.push_str("\r\n");
        }
    }
    out
}

/// Reads ffmpeg's stdout into frames. Sending blocks while the channel is
/// full, which is what stops reading when the consumer pauses.
async fn read_frames(mut stdout: impl AsyncRead + Unpin, tx: mpsc::Sender<Msg>) {
    let mut framer = Framer::new();
    let mut buf = vec![0u8; READ_BYTES];
    loop {
        match stdout.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                for frame in framer.push(&buf[..n]) {
                    if tx.send(Msg::Frame(frame)).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
    if let Some(frame) = framer.flush()
        && tx.send(Msg::Frame(frame)).await.is_err()
    {
        return;
    }
    let _ = tx.send(Msg::Eof).await;
}

/// Downloads a `Fetched` input through the guarded client into ffmpeg's
/// stdin, splitting off ICY metadata. A failure is sent before stdin is
/// closed, so it reaches the consumer before ffmpeg's own end.
async fn feed(policy: NetPolicy, url: String, icy: bool, stdin: ChildStdin, tx: mpsc::Sender<Msg>) {
    if let Err(err) = fetch(&policy, &url, icy, stdin, &tx).await {
        let _ = tx.send(Msg::Failed(err)).await;
    }
}

async fn fetch(
    policy: &NetPolicy,
    url: &str,
    icy: bool,
    mut stdin: ChildStdin,
    tx: &mpsc::Sender<Msg>,
) -> Result<(), DecodeError> {
    let net = |e: canens_net::NetError| DecodeError::Net(e.to_string());
    let url = url::Url::parse(url).map_err(|_| DecodeError::Net("invalid url".into()))?;
    let client = canens_net::client(policy).map_err(net)?;
    let mut request = client.get(&url).map_err(net)?;
    if icy {
        request = request.header("Icy-MetaData", "1");
    }
    let mut response = request
        .send()
        .await
        .map_err(|e| net(canens_net::classify(e)))?;
    let status = response.status();
    if !status.is_success() {
        return Err(DecodeError::Net(format!("http status {}", status.as_u16())));
    }
    let metaint = response
        .headers()
        .get("icy-metaint")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    let mut demux = IcyDemux::new(metaint);
    let mut audio = Vec::new();
    let mut last_title: Option<String> = None;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| net(canens_net::classify(e)))?
    {
        audio.clear();
        for meta in demux.push(&chunk, &mut audio) {
            if let Some(title) = meta.stream_title
                && last_title.as_ref() != Some(&title)
            {
                last_title = Some(title.clone());
                if tx.send(Msg::Title(title)).await.is_err() {
                    return Ok(());
                }
            }
        }
        // A write error means ffmpeg is gone; its exit status tells why.
        if stdin.write_all(&audio).await.is_err() {
            return Ok(());
        }
    }
    let _ = stdin.shutdown().await;
    Ok(())
}

/// Keeps the last stderr lines, with URLs removed, until stderr closes.
async fn collect_stderr(stderr: impl AsyncRead + Unpin, tail: Tail) {
    let mut reader = BufReader::new(stderr);
    let mut line = Vec::new();
    loop {
        line.clear();
        match reader.read_until(b'\n', &mut line).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                let text = strip_urls(&String::from_utf8_lossy(&line));
                if text.is_empty() {
                    continue;
                }
                let mut tail = tail.lock().unwrap_or_else(PoisonError::into_inner);
                if tail.len() == STDERR_LINES {
                    tail.pop_front();
                }
                tail.push_back(text);
            }
        }
    }
}

/// Removes every whitespace-separated token containing `http://` or
/// `https://` and caps the line length.
fn strip_urls(line: &str) -> String {
    let mut out = line
        .split_whitespace()
        .filter(|token| {
            let lower = token.to_ascii_lowercase();
            !(lower.contains("http://") || lower.contains("https://"))
        })
        .collect::<Vec<_>>()
        .join(" ");
    if out.len() > STDERR_LINE_BYTES {
        let mut end = STDERR_LINE_BYTES;
        while !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
    }
    out
}

/// SIGTERM, then SIGKILL after `grace`; always reaps the child.
async fn terminate(child: &mut Child, grace: Duration) {
    if matches!(child.try_wait(), Ok(Some(_))) {
        return;
    }
    // The child is not reaped yet, so its PID cannot have been reused.
    if let Some(pid) = child
        .id()
        .and_then(|id| i32::try_from(id).ok())
        .and_then(Pid::from_raw)
    {
        let _ = kill_process(pid, Signal::TERM);
    }
    if tokio::time::timeout(grace, child.wait()).await.is_err() {
        // `kill` sends SIGKILL and waits.
        let _ = child.kill().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_urls_removes_every_url_token() {
        let line = "[http @ 0x1] HTTP error 403 'https://x.example.org/a?sig=S': Forbidden http://y.example.org\n";
        let out = strip_urls(line);
        assert_eq!(out, "[http @ 0x1] HTTP error 403 Forbidden");
        assert!(!strip_urls("HTTPS://A.EXAMPLE.ORG/x").contains("EXAMPLE"));
    }

    #[test]
    fn strip_urls_caps_long_lines() {
        let line = "é".repeat(STDERR_LINE_BYTES);
        assert!(strip_urls(&line).len() <= STDERR_LINE_BYTES);
    }

    fn url(headers: Vec<Header>) -> StreamInput {
        StreamInput::Url {
            url: "https://media.example.org/a".into(),
            headers,
        }
    }

    #[test]
    fn url_args_reconnect_and_send_headers() {
        let args = ffmpeg_args(
            &url(vec![
                Header {
                    name: "Cookie".into(),
                    value: "a=b".into(),
                },
                Header {
                    name: "X-Bad".into(),
                    value: "v\r\nInjected: 1".into(),
                },
            ]),
            Duration::ZERO,
        );
        let joined = args.join(" ");
        assert!(joined.starts_with("-hide_banner -loglevel error -nostdin -reconnect 1"));
        assert!(!args.contains(&"-ss".to_owned()));
        let i = args.iter().position(|a| a == "-headers").unwrap();
        assert_eq!(args[i + 1], "Cookie: a=b\r\n");
        assert!(
            joined.ends_with("-i https://media.example.org/a -vn -ac 2 -ar 48000 -f s16le pipe:1")
        );
    }

    #[test]
    fn piped_inputs_read_stdin_and_seek_before_input() {
        let input = StreamInput::Fetched {
            url: "https://radio.example.org/".into(),
            icy: true,
        };
        let args = ffmpeg_args(&input, Duration::from_millis(2500));
        assert!(!args.contains(&"-nostdin".to_owned()));
        assert!(!args.contains(&"-headers".to_owned()));
        let ss = args.iter().position(|a| a == "-ss").unwrap();
        let i = args.iter().position(|a| a == "-i").unwrap();
        assert_eq!(args[ss + 1], "2.500");
        assert!(ss < i);
        assert_eq!(args[i + 1], "pipe:0");
        assert!(!args.join(" ").contains("example.org"));
    }
}
