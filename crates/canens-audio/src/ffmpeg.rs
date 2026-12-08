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
//! Timeouts: the first-byte and stall timeouts run from the first poll of
//! [`Decoder::next`] after a frame, and only frames move them; ICY titles do
//! not. Frames already buffered are returned even when the deadline has
//! passed, so a paused consumer finds them when it resumes and is never told
//! the stream stalled.
//!
//! Child processes start from an empty environment plus the variables
//! [`canens_core::child_env`] allows; a `Command` input gets the temporary
//! directory as `HOME`.
//!
//! Dropping a [`Decoder`] aborts its tasks and kills its processes; [`Decoder::stop`]
//! additionally gives them a grace period and reaps them.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::process::{ExitStatus, Stdio};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use canens_core::stream::{Header, StreamInput, StreamSpec};
use canens_net::{IcyDemux, NetPolicy};
use rustix::process::{Pid, Signal, kill_process};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::mpsc::{self, error::TryRecvError};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};

use crate::{Frame, Framer};

/// Frames buffered between the reader task and the consumer (0.5 s).
const CHANNEL_FRAMES: usize = 50;
/// Lines of stderr kept for error reports.
const STDERR_LINES: usize = 20;
/// Longest stderr line kept, in bytes.
const STDERR_LINE_BYTES: usize = 512;
/// Read size for ffmpeg stdout.
const READ_BYTES: usize = 64 * 1024;
/// Protocols ffmpeg may open for a `Url` input: the network protocols
/// HLS needs, `crypto` for encrypted HLS segments and `httpproxy` for HTTPS
/// through a proxy. Never `file` or `data`, so a playlist cannot make ffmpeg
/// read local files.
const URL_PROTOCOLS: &str = "https,http,tls,tcp,crypto,httpproxy";
/// Protocols ffmpeg may open for inputs piped into its stdin.
const PIPE_PROTOCOLS: &str = "pipe";
/// Bytes ffmpeg may read from a pipe before it starts decoding. With the
/// default of 5 MB, recent ffmpeg buffers a piped WAV until that much has
/// arrived, so a slow stream starts late or not at all; MP3, AAC and Ogg
/// start just as fast with this limit.
const PIPE_PROBESIZE: &str = "65536";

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
    /// ffmpeg, or the `Command` input process feeding it, failed.
    /// `stderr_tail` holds the last stderr lines of the failed process with
    /// every token containing `://` removed.
    #[error("a decoder process exited with code {code:?}")]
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

type Tail = Arc<Mutex<VecDeque<String>>>;

/// How a process ended, as far as the stream is concerned.
#[derive(Debug, Clone, Copy)]
enum Outcome {
    Clean,
    Failed(Option<i32>),
}

impl Outcome {
    fn of(status: Option<ExitStatus>) -> Self {
        match status {
            Some(s) if s.success() => Self::Clean,
            Some(s) => Self::Failed(s.code()),
            None => Self::Failed(None),
        }
    }
}

/// Progress of the end of a stream after ffmpeg closed its stdout. Every
/// step stores its result here, so a cancelled [`Decoder::next`] resumes
/// where it stopped.
#[derive(Debug, Default)]
struct Exiting {
    /// Deadline of the step in progress, set when the step starts.
    deadline: Option<Instant>,
    ffmpeg: Option<Outcome>,
    /// The source did not exit in time and was sent SIGTERM by us.
    source_signalled: bool,
    source: Option<Outcome>,
}

impl Exiting {
    fn deadline(&mut self, limit: Duration) -> Instant {
        *self.deadline.get_or_insert_with(|| Instant::now() + limit)
    }
}

#[derive(Debug)]
enum Phase {
    Running,
    Exiting(Exiting),
    Done,
}

/// A stderr collector: the task and the lines it keeps.
#[derive(Debug)]
struct Stderr {
    /// `None` once the task has been joined.
    task: Option<JoinHandle<()>>,
    tail: Tail,
}

impl Stderr {
    fn spawn(stderr: impl AsyncRead + Unpin + Send + 'static) -> Self {
        let tail: Tail = Arc::default();
        let task = tokio::spawn(collect_stderr(stderr, Arc::clone(&tail)));
        Self {
            task: Some(task),
            tail,
        }
    }

    /// Waits until stderr closes or `deadline`. Cancel safe.
    async fn settle(&mut self, deadline: Instant) {
        if let Some(task) = self.task.as_mut()
            && timeout_at(deadline, task).await.is_ok()
        {
            self.task = None;
        }
    }

    fn abort(&self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }

    fn text(&self) -> String {
        self.tail
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// The `Command` input process, piped into ffmpeg's stdin.
#[derive(Debug)]
struct Source {
    child: Child,
    stderr: Stderr,
}

/// A running ffmpeg decoder, with the process feeding it if any.
///
/// Dropping it aborts its tasks and kills its processes without waiting;
/// [`Decoder::stop`] terminates them gracefully and reaps them.
#[derive(Debug)]
pub struct Decoder {
    ffmpeg: Child,
    stderr: Stderr,
    source: Option<Source>,
    rx: mpsc::Receiver<Msg>,
    reader: JoinHandle<()>,
    feeder: Option<JoinHandle<()>>,
    timeouts: Timeouts,
    got_frame: bool,
    /// When the frame being waited for is overdue. Set on the first poll
    /// after a frame, cleared by the next frame.
    deadline: Option<Instant>,
    phase: Phase,
}

impl Decoder {
    /// Starts decoding `spec` from offset `from`. Fails only when a process
    /// cannot be spawned; everything else arrives through [`Decoder::next`].
    pub async fn start(
        cfg: &FfmpegConfig,
        spec: &StreamSpec,
        from: Duration,
    ) -> Result<Self, DecodeError> {
        let mut cmd = child_command(&cfg.program);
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
                let home = std::env::temp_dir();
                let mut child = child_command(program)
                    .args(args)
                    .env("XDG_CACHE_HOME", home.join(".cache"))
                    .env("HOME", home)
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .kill_on_drop(true)
                    .spawn()
                    .map_err(|_| DecodeError::Spawn)?;
                let piped = child
                    .stdout
                    .take()
                    .and_then(|out| out.into_owned_fd().ok())
                    .map(Stdio::from);
                let (Some(piped), Some(stderr)) = (piped, child.stderr.take()) else {
                    terminate(&mut child, cfg.timeouts.kill_grace).await;
                    return Err(DecodeError::Spawn);
                };
                cmd.stdin(piped);
                source = Some(Source {
                    child,
                    stderr: Stderr::spawn(stderr),
                });
            }
        }

        let Ok(mut ffmpeg) = cmd.spawn() else {
            if let Some(source) = source.as_mut() {
                source.stderr.abort();
                terminate(&mut source.child, cfg.timeouts.kill_grace).await;
            }
            return Err(DecodeError::Spawn);
        };
        let (Some(stdout), Some(stderr)) = (ffmpeg.stdout.take(), ffmpeg.stderr.take()) else {
            terminate(&mut ffmpeg, cfg.timeouts.kill_grace).await;
            if let Some(source) = source.as_mut() {
                source.stderr.abort();
                terminate(&mut source.child, cfg.timeouts.kill_grace).await;
            }
            return Err(DecodeError::Spawn);
        };

        let (tx, rx) = mpsc::channel(CHANNEL_FRAMES);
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

        Ok(Self {
            ffmpeg,
            stderr: Stderr::spawn(stderr),
            source,
            rx,
            reader,
            feeder,
            timeouts: cfg.timeouts,
            got_frame: false,
            deadline: None,
            phase: Phase::Running,
        })
    }

    /// PID of the ffmpeg process while it has not been reaped.
    #[must_use]
    pub fn pid(&self) -> Option<u32> {
        self.ffmpeg.id()
    }

    /// Waits for the next event. Nothing is read while this is not polled.
    ///
    /// Cancel safe: dropping the future (for example in `tokio::select!`)
    /// loses no event. The timeout deadline survives the cancellation, and
    /// the end of the stream resumes where it stopped, so a failure is
    /// never turned into `Ended`.
    pub async fn next(&mut self) -> DecodeEvent {
        match self.phase {
            Phase::Done => return DecodeEvent::Ended,
            Phase::Exiting(_) => return self.finish().await,
            Phase::Running => {}
        }
        let msg = match self.rx.try_recv() {
            Ok(msg) => Some(msg),
            Err(TryRecvError::Disconnected) => None,
            Err(TryRecvError::Empty) => {
                let limit = if self.got_frame {
                    self.timeouts.stall
                } else {
                    self.timeouts.first_byte
                };
                let deadline = *self.deadline.get_or_insert_with(|| Instant::now() + limit);
                if let Ok(msg) = timeout_at(deadline, self.rx.recv()).await {
                    msg
                } else {
                    self.phase = Phase::Done;
                    return DecodeEvent::Failed(if self.got_frame {
                        DecodeError::Stalled
                    } else {
                        DecodeError::FirstByteTimeout
                    });
                }
            }
        };
        match msg {
            Some(Msg::Frame(frame)) => {
                self.got_frame = true;
                self.deadline = None;
                DecodeEvent::Frame(frame)
            }
            Some(Msg::Title(title)) => DecodeEvent::IcyTitle(title),
            Some(Msg::Failed(err)) => {
                self.phase = Phase::Done;
                DecodeEvent::Failed(err)
            }
            // The reader also ends without `Eof` if it panicked; the exit
            // statuses decide either way.
            Some(Msg::Eof) | None => {
                self.phase = Phase::Exiting(Exiting::default());
                self.finish().await
            }
        }
    }

    /// Stops both processes: SIGTERM, then SIGKILL after `kill_grace`. Every
    /// child is waited for, so none is left as a zombie.
    pub async fn stop(mut self) {
        self.abort_tasks();
        let grace = self.timeouts.kill_grace;
        let source = async {
            if let Some(source) = self.source.as_mut() {
                terminate(&mut source.child, grace).await;
            }
        };
        tokio::join!(terminate(&mut self.ffmpeg, grace), source);
    }

    fn abort_tasks(&self) {
        if let Some(feeder) = &self.feeder {
            feeder.abort();
        }
        self.reader.abort();
        self.stderr.abort();
        if let Some(source) = &self.source {
            source.stderr.abort();
        }
    }

    /// Turns the exit of ffmpeg and of the source into `Ended` or `Exit`
    /// once ffmpeg's stdout is closed. Cancel safe: each step records its
    /// result in the `Exiting` phase, and the phase becomes `Done` only once
    /// the event is produced.
    async fn finish(&mut self) -> DecodeEvent {
        let Phase::Exiting(exiting) = &mut self.phase else {
            return DecodeEvent::Ended;
        };
        let Timeouts {
            stall,
            kill_grace: grace,
            ..
        } = self.timeouts;

        // ffmpeg exits right after closing stdout; bound the wait anyway.
        let ffmpeg = if let Some(outcome) = exiting.ffmpeg {
            outcome
        } else {
            let deadline = exiting.deadline(stall);
            let outcome = match timeout_at(deadline, self.ffmpeg.wait()).await {
                Ok(Ok(status)) => Outcome::of(Some(status)),
                Ok(Err(_)) => Outcome::Failed(None),
                Err(_) => {
                    let _ = self.ffmpeg.start_kill();
                    let _ = self.ffmpeg.wait().await;
                    Outcome::Failed(None)
                }
            };
            exiting.ffmpeg = Some(outcome);
            exiting.deadline = None;
            outcome
        };

        // The source closed its stdout before ffmpeg saw EOF, so it should
        // be exiting too. If ffmpeg failed, its own report wins and the
        // source is not waited for.
        let source = match (self.source.as_mut(), exiting.source) {
            (None, _) => Outcome::Clean,
            (Some(_), Some(outcome)) => outcome,
            (Some(source), None) => {
                if matches!(ffmpeg, Outcome::Clean) && !exiting.source_signalled {
                    let deadline = exiting.deadline(stall);
                    match timeout_at(deadline, source.child.wait()).await {
                        Ok(Ok(status)) => exiting.source = Some(Outcome::of(Some(status))),
                        Ok(Err(_)) => exiting.source = Some(Outcome::Failed(None)),
                        Err(_) => exiting.source_signalled = true,
                    }
                } else {
                    exiting.source_signalled = true;
                }
                if exiting.source.is_none() {
                    // Our own SIGTERM is not a failure of the source.
                    terminate(&mut source.child, grace).await;
                    exiting.source = Some(Outcome::Clean);
                }
                exiting.deadline = None;
                exiting.source.unwrap_or(Outcome::Clean)
            }
        };

        let (code, stderr) = match (ffmpeg, source, self.source.as_mut()) {
            (Outcome::Failed(code), _, _) => (code, &mut self.stderr),
            (Outcome::Clean, Outcome::Failed(code), Some(source)) => (code, &mut source.stderr),
            _ => {
                self.phase = Phase::Done;
                return DecodeEvent::Ended;
            }
        };
        // stderr reaches EOF once the process is gone; wait for the last lines.
        let deadline = exiting.deadline(grace);
        stderr.settle(deadline).await;
        let stderr_tail = stderr.text();
        self.phase = Phase::Done;
        DecodeEvent::Failed(DecodeError::Exit { code, stderr_tail })
    }
}

impl Drop for Decoder {
    /// Aborts the tasks, which drops the HTTP connection of a `Fetched`
    /// input; the processes are killed by `kill_on_drop`.
    fn drop(&mut self) {
        self.abort_tasks();
    }
}

/// A command for `program` with an empty environment except the variables
/// [`canens_core::child_env`] allows, so the bot's secrets stay out of it.
fn child_command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut cmd = Command::new(program);
    cmd.env_clear()
        .envs(canens_core::child_env(std::env::vars_os()));
    cmd
}

/// Builds ffmpeg's argument list. Never log it: it can carry secrets.
fn ffmpeg_args(input: &StreamInput, from: Duration) -> Vec<String> {
    let mut args: Vec<String> = ["-hide_banner", "-loglevel", "error"]
        .map(String::from)
        .to_vec();
    if matches!(input, StreamInput::Url { .. }) {
        args.push("-nostdin".into());
    }
    // A URL input is seekable, so `-ss` goes before `-i` and ffmpeg seeks in
    // the source. A pipe cannot seek: there `-ss` goes after `-i`, so ffmpeg
    // decodes from the start and discards until `from`, which works the same
    // in every ffmpeg version.
    let seek = (!from.is_zero()).then(|| format!("{:.3}", from.as_secs_f64()));
    let pipe = !matches!(input, StreamInput::Url { .. });
    if let (Some(at), false) = (&seek, pipe) {
        args.push("-ss".into());
        args.push(at.clone());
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
    args.push("-protocol_whitelist".into());
    args.push(
        match input {
            StreamInput::Url { .. } => URL_PROTOCOLS,
            StreamInput::Fetched { .. } | StreamInput::Command { .. } => PIPE_PROTOCOLS,
        }
        .into(),
    );
    if pipe {
        args.push("-probesize".into());
        args.push(PIPE_PROBESIZE.into());
    }
    args.push("-i".into());
    args.push(source);
    if let (Some(at), true) = (seek, pipe) {
        args.push("-ss".into());
        args.push(at);
    }
    args.extend(["-vn", "-ac", "2", "-ar", "48000", "-f", "s16le", "pipe:1"].map(String::from));
    args
}

/// `Name: value\r\n` lines for `-headers`. A header whose name is not an
/// HTTP token or whose value is not visible ASCII (which excludes CR and LF)
/// is dropped, so it cannot inject further headers.
fn header_lines(headers: &[Header]) -> String {
    let mut out = String::new();
    for h in headers {
        if http::HeaderName::from_bytes(h.name.as_bytes()).is_ok()
            && http::HeaderValue::from_str(&h.value).is_ok()
        {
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

/// Removes every whitespace-separated token containing `://` (a URL of any
/// scheme) and caps the line length.
fn strip_urls(line: &str) -> String {
    let mut out = line
        .split_whitespace()
        .filter(|token| !token.contains("://"))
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
        assert_eq!(
            strip_urls("open rtmp://live.example.org/k ftp://f.example.org/x failed"),
            "open failed"
        );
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
                Header {
                    name: "Bad Name".into(),
                    value: "v".into(),
                },
                Header {
                    name: "X-Injected: 1\r\nX-More".into(),
                    value: "v".into(),
                },
                Header {
                    name: "X-Control".into(),
                    value: "a\u{7f}b".into(),
                },
                Header {
                    name: String::new(),
                    value: "v".into(),
                },
            ]),
            Duration::ZERO,
        );
        let joined = args.join(" ");
        assert!(joined.starts_with("-hide_banner -loglevel error -nostdin -reconnect 1"));
        assert!(!args.contains(&"-ss".to_owned()));
        assert!(!args.contains(&"-probesize".to_owned()));
        let i = args.iter().position(|a| a == "-headers").unwrap();
        assert_eq!(args[i + 1], "Cookie: a=b\r\n");
        assert!(
            joined.ends_with("-i https://media.example.org/a -vn -ac 2 -ar 48000 -f s16le pipe:1")
        );
    }

    #[test]
    fn piped_inputs_read_stdin_and_seek_after_input() {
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
        assert!(ss > i);
        assert_eq!(args[i + 1], "pipe:0");
        let p = args.iter().position(|a| a == "-probesize").unwrap();
        assert!(p < i);
        assert_eq!(args[p + 1], "65536");
        assert!(!args.join(" ").contains("example.org"));
    }

    /// The value of `-protocol_whitelist`, which must come before `-i`.
    fn whitelist(args: &[String]) -> &str {
        let w = args
            .iter()
            .position(|a| a == "-protocol_whitelist")
            .expect("no protocol whitelist");
        let i = args.iter().position(|a| a == "-i").unwrap();
        assert!(w < i, "whitelist after -i: {args:?}");
        &args[w + 1]
    }

    #[test]
    fn protocols_are_restricted_per_input() {
        let args = ffmpeg_args(&url(vec![]), Duration::ZERO);
        let net = whitelist(&args);
        assert_eq!(net, "https,http,tls,tcp,crypto,httpproxy");
        assert!(!net.split(',').any(|p| p == "file" || p == "data"));
        let fetched = StreamInput::Fetched {
            url: "https://radio.example.org/".into(),
            icy: false,
        };
        let command = StreamInput::Command {
            program: "yt-dlp".into(),
            args: vec![],
        };
        for input in [fetched, command] {
            assert_eq!(whitelist(&ffmpeg_args(&input, Duration::ZERO)), "pipe");
        }
    }
}
