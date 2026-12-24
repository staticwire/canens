// SPDX-License-Identifier: AGPL-3.0-or-later

//! Chat command parsing and per-command permission requirements.

use std::collections::BTreeSet;
use std::fmt;
use std::time::Duration;

use crate::ids::UserId;
use crate::perms::{Need, Permission};
use crate::queue::{Queue, QueueError, Repeat};

/// A parsed chat command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Add a track or playlist to the end of the queue.
    Play(String),
    /// Add a track or playlist at the front of the queue.
    PlayNext(String),
    /// Start a track or playlist right away.
    PlayNow(String),
    /// Pick a search result by a number sent without the prefix or by a
    /// reaction. [`parse`] never returns it.
    Pick {
        /// Position in the list, counted from 1.
        number: usize,
        /// The message that the reaction is on; `None` for a number.
        list: Option<String>,
    },
    /// Pause playback.
    Pause,
    /// Resume playback.
    Resume,
    /// Skip the current track, or jump to the given queue position.
    Skip(Option<usize>),
    /// Go back to the previously played track.
    Previous,
    /// Seek within the current track.
    Seek(SeekTo),
    /// Stop playback and clear the queue.
    Stop,
    /// Join the voice session.
    Join,
    /// Leave the voice session.
    Leave,
    /// Show or set the volume.
    Volume(Option<u8>),
    /// Show the current track.
    NowPlaying,
    /// Show the queue, optionally a given page.
    Queue(Option<usize>),
    /// Remove tracks from the queue.
    Remove(RemoveSpec),
    /// Move a track from one position to another.
    Move(usize, usize),
    /// Swap two tracks.
    Swap(usize, usize),
    /// Shuffle the queue.
    Shuffle,
    /// Reverse the queue.
    Reverse,
    /// Clear the queue.
    Clear,
    /// Set the repeat mode.
    Repeat(Repeat),
    /// Show the play history.
    History,
    /// Save the queue as a personal playlist.
    Save(String),
    /// Load a personal playlist into the queue.
    Load(String),
    /// List personal playlists.
    Playlists,
    /// Delete a personal playlist.
    DelPlaylist(String),
    /// Show or change a room setting.
    Settings(Option<String>, Option<String>),
    /// Inspect or change room permission rules.
    Perm(Vec<String>),
    /// Sign the bot in to a service on a web page; `None` when the service is missing or unknown.
    Login(Option<LoginService>),
    /// Show help, optionally for one topic.
    Help(Option<String>),
}

/// Target of a `seek` command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeekTo {
    /// An absolute position in the track.
    Absolute(Duration),
    /// Forward from the current position.
    Forward(Duration),
    /// Backward from the current position.
    Back(Duration),
}

/// What a `remove` command targets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoveSpec {
    /// One queue position (1-based).
    Pos(usize),
    /// An inclusive range of queue positions (1-based).
    Range(usize, usize),
    /// Every track requested by a user.
    User(UserId),
    /// Duplicate tracks.
    Dupes,
}

/// Why a message addressed to the bot could not be parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    /// The prefix was not followed by a command.
    Empty,
    /// The command word is not known.
    Unknown(String),
    /// A required argument is missing.
    MissingArg(&'static str),
    /// An argument is malformed.
    BadArg {
        /// Which argument.
        arg: &'static str,
        /// What is wrong with it.
        reason: String,
    },
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("no command given"),
            Self::Unknown(word) => write!(f, "unknown command `{word}`"),
            Self::MissingArg(arg) => write!(f, "missing argument: {arg}"),
            Self::BadArg { arg, reason } => write!(f, "invalid {arg}: {reason}"),
        }
    }
}

impl std::error::Error for ParseError {}

/// Parses a chat message.
///
/// Returns `None` when the message is not addressed to the bot, i.e. it
/// starts with neither `prefix` nor `bot_mention`.
#[must_use]
pub fn parse(
    body: &str,
    prefix: &str,
    bot_mention: Option<&str>,
) -> Option<Result<Command, ParseError>> {
    let rest = addressed_text(body.trim_start(), prefix, bot_mention)?;
    Some(parse_command(rest.trim()))
}

/// Strips the command prefix or the bot mention, if the text starts with one.
fn addressed_text<'a>(body: &'a str, prefix: &str, bot_mention: Option<&str>) -> Option<&'a str> {
    if !prefix.is_empty()
        && let Some(rest) = body.strip_prefix(prefix)
    {
        return Some(rest);
    }
    let mention = bot_mention.filter(|m| !m.is_empty())?;
    let head = body.get(..mention.len())?;
    if !head.eq_ignore_ascii_case(mention) {
        return None;
    }
    let rest = &body[mention.len()..];
    // Only `<mention>:` and `<mention>,` address the bot; plain prose that
    // happens to start with the bot's name must not trigger a command.
    rest.strip_prefix([':', ','])
}

fn parse_command(text: &str) -> Result<Command, ParseError> {
    let (word, arg) = match text.split_once(char::is_whitespace) {
        Some((word, arg)) => (word, arg.trim()),
        None => (text, ""),
    };
    if word.is_empty() {
        return Err(ParseError::Empty);
    }
    let opt = |s: &str| (!s.is_empty()).then(|| s.to_owned());
    let text_arg = |name: &'static str| {
        if arg.is_empty() {
            Err(ParseError::MissingArg(name))
        } else {
            Ok(arg.to_owned())
        }
    };
    let lowered = word.to_lowercase();
    let Some(name) = canonical_name(&lowered) else {
        return Err(ParseError::Unknown(word.to_owned()));
    };
    match name {
        "play" => text_arg("url or search query").map(Command::Play),
        "playnext" => text_arg("url or search query").map(Command::PlayNext),
        "playnow" => text_arg("url or search query").map(Command::PlayNow),
        "pause" => Ok(Command::Pause),
        "resume" => Ok(Command::Resume),
        "skip" => match arg {
            "" => Ok(Command::Skip(None)),
            _ => parse_position("position", arg).map(|n| Command::Skip(Some(n))),
        },
        "previous" => Ok(Command::Previous),
        "seek" => {
            if arg.is_empty() {
                return Err(ParseError::MissingArg("position"));
            }
            parse_seek(arg).map(Command::Seek)
        }
        "stop" => Ok(Command::Stop),
        "join" => Ok(Command::Join),
        "leave" => Ok(Command::Leave),
        "volume" => match arg {
            "" => Ok(Command::Volume(None)),
            _ => parse_volume(arg).map(|v| Command::Volume(Some(v))),
        },
        "nowplaying" => Ok(Command::NowPlaying),
        "queue" => match arg {
            "" => Ok(Command::Queue(None)),
            _ => parse_position("page", arg).map(|n| Command::Queue(Some(n))),
        },
        "remove" => parse_remove(arg).map(Command::Remove),
        "move" => parse_two_positions(arg).map(|(a, b)| Command::Move(a, b)),
        "swap" => parse_two_positions(arg).map(|(a, b)| Command::Swap(a, b)),
        "shuffle" => Ok(Command::Shuffle),
        "reverse" => Ok(Command::Reverse),
        "clear" => Ok(Command::Clear),
        "repeat" => parse_repeat(arg).map(Command::Repeat),
        "history" => Ok(Command::History),
        "save" => text_arg("playlist name").map(Command::Save),
        "load" => text_arg("playlist name").map(Command::Load),
        "playlists" => Ok(Command::Playlists),
        "delplaylist" => text_arg("playlist name").map(Command::DelPlaylist),
        "settings" => {
            let (key, value) = match arg.split_once(char::is_whitespace) {
                Some((key, value)) => (key, value.trim()),
                None => (arg, ""),
            };
            Ok(Command::Settings(opt(key), opt(value)))
        }
        "perm" => Ok(Command::Perm(
            arg.split_whitespace().map(str::to_owned).collect(),
        )),
        "help" => Ok(Command::Help(opt(arg))),
        "login" => Ok(Command::Login(match arg.to_lowercase().as_str() {
            "youtube" => Some(LoginService::Youtube),
            _ => None,
        })),
        _ => Err(ParseError::Unknown(word.to_owned())),
    }
}

/// Service that `login` signs the bot in to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoginService {
    /// `YouTube`, for the `YouTube` source.
    Youtube,
}

/// One chat command word: the single source for the parser and for help.
#[derive(Debug, Clone, Copy)]
pub struct CommandInfo {
    /// Canonical command word.
    pub name: &'static str,
    /// Accepted short forms.
    pub aliases: &'static [&'static str],
    /// Arguments, for example `<link or search>`.
    pub usage: &'static str,
    /// One-line description.
    pub summary: &'static str,
    /// Who may run it.
    pub access: &'static str,
}

const fn info(
    name: &'static str,
    aliases: &'static [&'static str],
    usage: &'static str,
    summary: &'static str,
    access: &'static str,
) -> CommandInfo {
    CommandInfo {
        name,
        aliases,
        usage,
        summary,
        access,
    }
}

/// Every command the parser accepts.
pub const COMMANDS: &[CommandInfo] = &[
    info(
        "play",
        &["p"],
        "<link or search>",
        "add to the end of the queue",
        "queue.add",
    ),
    info(
        "playnext",
        &["insert"],
        "<link or search>",
        "add to the front of the queue",
        "queue.manage_all",
    ),
    info(
        "playnow",
        &[],
        "<link or search>",
        "start right away",
        "queue.manage_all",
    ),
    info("pause", &[], "", "pause playback", "playback.control_own"),
    info("resume", &[], "", "resume playback", "playback.control_own"),
    info(
        "skip",
        &["s"],
        "[position]",
        "skip the current track or jump ahead",
        "playback.control_own",
    ),
    info(
        "previous",
        &["back"],
        "",
        "go back to the previous track",
        "playback.control_own",
    ),
    info(
        "seek",
        &[],
        "<time|+time|-time>",
        "seek within the track",
        "playback.control_own",
    ),
    info(
        "stop",
        &[],
        "",
        "stop and keep the queue empty",
        "playback.control",
    ),
    info("join", &[], "", "join the voice call", "session.join"),
    info("leave", &[], "", "leave the voice call", "session.leave"),
    info(
        "volume",
        &["vol"],
        "[0-150]",
        "show or set the volume",
        "anyone to show, playback.volume to set",
    ),
    info(
        "nowplaying",
        &["np"],
        "",
        "show the current track",
        "anyone",
    ),
    info("queue", &["q"], "[page]", "show the queue", "anyone"),
    info(
        "remove",
        &["rm"],
        "<pos|from-to|@user|dupes>",
        "remove tracks",
        "queue.manage_own, queue.manage_all for others",
    ),
    info(
        "move",
        &[],
        "<from> <to>",
        "move a track",
        "queue.manage_all",
    ),
    info(
        "swap",
        &[],
        "<a> <b>",
        "swap two tracks",
        "queue.manage_all",
    ),
    info("shuffle", &[], "", "shuffle the queue", "queue.manage_all"),
    info("reverse", &[], "", "reverse the queue", "queue.manage_all"),
    info("clear", &[], "", "clear the queue", "queue.manage_all"),
    info(
        "repeat",
        &[],
        "<off|track|queue>",
        "set the repeat mode",
        "playback.control",
    ),
    info("history", &[], "", "show recently played tracks", "anyone"),
    info(
        "save",
        &[],
        "<name>",
        "save the queue as your playlist",
        "anyone",
    ),
    info(
        "load",
        &[],
        "<name>",
        "add your playlist to the queue",
        "queue.add",
    ),
    info("playlists", &[], "", "list your playlists", "anyone"),
    info(
        "delplaylist",
        &[],
        "<name>",
        "delete your playlist",
        "anyone",
    ),
    info(
        "settings",
        &[],
        "[key [value]]",
        "show or change room settings",
        "anyone to show, settings to change",
    ),
    info(
        "perm",
        &[],
        "[args]",
        "inspect or change permission rules",
        "anyone to show, settings to change",
    ),
    info("help", &[], "[command]", "show help", "anyone"),
    info(
        "login",
        &[],
        "<youtube>",
        "sign the bot in to a service, in a direct chat",
        "bot admins",
    ),
];

/// Resolves a lowercase command word or alias to its canonical name.
#[must_use]
pub fn canonical_name(word: &str) -> Option<&'static str> {
    COMMANDS
        .iter()
        .find(|c| c.name == word || c.aliases.contains(&word))
        .map(|c| c.name)
}

fn bad(arg: &'static str, reason: impl Into<String>) -> ParseError {
    ParseError::BadArg {
        arg,
        reason: reason.into(),
    }
}

/// Parses a non-empty run of ASCII digits.
fn parse_number(arg: &'static str, s: &str) -> Result<u64, ParseError> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad(arg, format!("`{s}` is not a non-negative number")));
    }
    s.parse()
        .map_err(|_| bad(arg, format!("`{s}` is too large")))
}

/// Parses a 1-based queue position or page number.
fn parse_position(arg: &'static str, s: &str) -> Result<usize, ParseError> {
    let n = parse_number(arg, s)?;
    if n == 0 {
        return Err(bad(arg, "must be at least 1"));
    }
    usize::try_from(n).map_err(|_| bad(arg, format!("`{s}` is too large")))
}

fn parse_two_positions(arg: &str) -> Result<(usize, usize), ParseError> {
    let mut parts = arg.split_whitespace();
    let (Some(a), Some(b)) = (parts.next(), parts.next()) else {
        return Err(ParseError::MissingArg("two positions"));
    };
    if parts.next().is_some() {
        return Err(bad("position", "expected exactly two positions"));
    }
    Ok((
        parse_position("position", a)?,
        parse_position("position", b)?,
    ))
}

fn parse_volume(arg: &str) -> Result<u8, ParseError> {
    let n = parse_number("volume", arg)?;
    u8::try_from(n)
        .ok()
        .filter(|v| *v <= 150)
        .ok_or_else(|| bad("volume", "must be between 0 and 150"))
}

fn parse_repeat(arg: &str) -> Result<Repeat, ParseError> {
    match arg.to_lowercase().as_str() {
        "" => Err(ParseError::MissingArg("repeat mode (off, track or queue)")),
        "off" => Ok(Repeat::Off),
        "track" => Ok(Repeat::Track),
        "queue" => Ok(Repeat::Queue),
        _ => Err(bad("repeat mode", "expected off, track or queue")),
    }
}

fn parse_remove(arg: &str) -> Result<RemoveSpec, ParseError> {
    if arg.is_empty() {
        return Err(ParseError::MissingArg("position, range, user or `dupes`"));
    }
    if arg.eq_ignore_ascii_case("dupes") {
        return Ok(RemoveSpec::Dupes);
    }
    if arg.starts_with('@') {
        return UserId::parse(arg)
            .map(RemoveSpec::User)
            .map_err(|e| bad("user", e.to_string()));
    }
    if let Some((from, to)) = arg.split_once('-') {
        let from = parse_position("range", from.trim())?;
        let to = parse_position("range", to.trim())?;
        if from > to {
            return Err(bad("range", "the start is after the end"));
        }
        return Ok(RemoveSpec::Range(from, to));
    }
    parse_position("position", arg).map(RemoveSpec::Pos)
}

fn parse_seek(arg: &str) -> Result<SeekTo, ParseError> {
    if let Some(rest) = arg.strip_prefix('+') {
        parse_clock(rest).map(SeekTo::Forward)
    } else if let Some(rest) = arg.strip_prefix('-') {
        parse_clock(rest).map(SeekTo::Back)
    } else {
        parse_clock(arg).map(SeekTo::Absolute)
    }
}

/// Largest accepted seek value (24 hours), so later arithmetic cannot overflow.
const MAX_SEEK_SECS: u64 = 24 * 60 * 60;

/// Parses `N`, `m:ss` or `h:mm:ss`. Only the leading field may exceed 59.
fn parse_clock(s: &str) -> Result<Duration, ParseError> {
    const ARG: &str = "time";
    let fields = s
        .split(':')
        .map(|f| parse_number(ARG, f.trim()))
        .collect::<Result<Vec<_>, _>>()?;
    if fields.len() > 3 {
        return Err(bad(ARG, "expected N, m:ss or h:mm:ss"));
    }
    if fields.iter().skip(1).any(|f| *f >= 60) {
        return Err(bad(ARG, "minutes and seconds must be below 60"));
    }
    let total = fields
        .iter()
        .try_fold(0_u64, |acc, f| acc.checked_mul(60)?.checked_add(*f))
        .ok_or_else(|| bad(ARG, "value is too large"))?;
    if total > MAX_SEEK_SECS {
        return Err(bad(ARG, "value is too large"));
    }
    Ok(Duration::from_secs(total))
}

/// Returns what the actor must hold to run `cmd` against `queue`.
///
/// Fails when the command targets something that does not exist, so the
/// returned [`Need::OwnOrAll`] never has an empty owner set. A member only
/// affects their own tracks; touching anyone else's needs the `all` permission.
pub fn required(cmd: &Command, queue: &Queue, _actor: &UserId) -> Result<Need, QueueError> {
    let playback = |owners| Need::OwnOrAll {
        own: Permission::PlaybackControlOwn,
        all: Permission::PlaybackControl,
        owners,
    };
    let current_owners = || {
        queue
            .current()
            .map(|e| BTreeSet::from([e.requested_by.clone()]))
            .ok_or(QueueError::Empty)
    };
    Ok(match cmd {
        Command::Play(_) | Command::Pick { .. } | Command::Load(_) => {
            Need::Perm(Permission::QueueAdd)
        }
        Command::PlayNext(_)
        | Command::PlayNow(_)
        | Command::Shuffle
        | Command::Reverse
        | Command::Clear
        | Command::Move(..)
        | Command::Swap(..)
        | Command::Remove(RemoveSpec::User(_) | RemoveSpec::Dupes) => {
            Need::Perm(Permission::QueueManageAll)
        }
        Command::Remove(RemoveSpec::Pos(pos)) => queue_owners(queue, *pos, *pos)?,
        Command::Remove(RemoveSpec::Range(from, to)) => queue_owners(queue, *from, *to)?,
        Command::Pause | Command::Resume | Command::Seek(_) | Command::Skip(None) => {
            playback(current_owners()?)
        }
        Command::Skip(Some(n)) => {
            let mut owners = current_owners()?;
            // The target position must exist; the entries before it are jumped over.
            queue.owners_in(*n, *n)?;
            if *n > 1 {
                owners.extend(queue.owners_in(1, *n - 1)?);
            }
            playback(owners)
        }
        Command::Previous => {
            let last = queue.history().last().ok_or(QueueError::NoHistory)?;
            // Going back also displaces the current track, if any.
            let mut owners = BTreeSet::from([last.requested_by.clone()]);
            owners.extend(queue.current().map(|e| e.requested_by.clone()));
            playback(owners)
        }
        Command::Volume(Some(_)) => Need::Perm(Permission::PlaybackVolume),
        Command::Repeat(_) | Command::Stop => Need::Perm(Permission::PlaybackControl),
        Command::Join => Need::Perm(Permission::SessionJoin),
        Command::Leave => Need::Perm(Permission::SessionLeave),
        // Showing the rules is open to members; changing them is not.
        Command::Perm(args) if args.is_empty() => Need::None,
        Command::Settings(Some(_), Some(_)) | Command::Perm(_) => Need::Perm(Permission::Settings),
        Command::Login(_) => Need::BotAdmin,
        Command::NowPlaying
        | Command::Queue(_)
        | Command::History
        | Command::Volume(None)
        | Command::Settings(..)
        | Command::Help(_)
        | Command::Playlists
        | Command::Save(_)
        | Command::DelPlaylist(_) => Need::None,
    })
}

fn queue_owners(queue: &Queue, from: usize, to: usize) -> Result<Need, QueueError> {
    Ok(Need::OwnOrAll {
        own: Permission::QueueManageOwn,
        all: Permission::QueueManageAll,
        owners: queue.owners_in(from, to)?,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use time::OffsetDateTime;

    use super::*;
    use crate::limits::Limits;
    use crate::perms::{Actor, Denied, Permission, RoomRules, check};
    use crate::track::{Source, TrackRef};

    fn uid(name: &str) -> UserId {
        UserId::parse(&format!("@{name}:example.org")).unwrap()
    }

    fn p(body: &str) -> Result<Command, ParseError> {
        parse(body, "!", None).unwrap()
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn parses_login() {
        assert_eq!(
            p("!login YouTube"),
            Ok(Command::Login(Some(LoginService::Youtube)))
        );
        assert_eq!(p("!login"), Ok(Command::Login(None)));
        assert_eq!(p("!login spotify"), Ok(Command::Login(None)));
    }

    #[test]
    fn parses_aliases() {
        assert_eq!(p("!p url"), Ok(Command::Play("url".into())));
        assert_eq!(p("!insert url"), Ok(Command::PlayNext("url".into())));
        assert_eq!(p("!s"), Ok(Command::Skip(None)));
        assert_eq!(p("!s 3"), Ok(Command::Skip(Some(3))));
        assert_eq!(p("!back"), Ok(Command::Previous));
        assert_eq!(p("!vol 80"), Ok(Command::Volume(Some(80))));
        assert_eq!(p("!vol"), Ok(Command::Volume(None)));
        assert_eq!(p("!np"), Ok(Command::NowPlaying));
        assert_eq!(p("!q 2"), Ok(Command::Queue(Some(2))));
        assert_eq!(p("!q"), Ok(Command::Queue(None)));
        assert_eq!(p("!rm 3-5"), Ok(Command::Remove(RemoveSpec::Range(3, 5))));
    }

    #[test]
    fn command_word_is_case_insensitive_and_args_trimmed() {
        assert_eq!(
            p("!PLAY   Some Song  "),
            Ok(Command::Play("Some Song".into()))
        );
        assert_eq!(p("!Pause"), Ok(Command::Pause));
    }

    #[test]
    fn mention_prefix() {
        let m = Some("canens");
        assert_eq!(
            parse("canens: play url", "!", m),
            Some(Ok(Command::Play("url".into())))
        );
        assert_eq!(parse("canens, np", "!", m), Some(Ok(Command::NowPlaying)));
        assert_eq!(parse("CANENS:np", "!", m), Some(Ok(Command::NowPlaying)));
        assert_eq!(parse("canens:", "!", m), Some(Err(ParseError::Empty)));
        assert_eq!(parse("canens np", "!", m), None);
        assert_eq!(parse("canens", "!", m), None);
        assert_eq!(parse("canens is great", "!", m), None);
        assert_eq!(parse("canensfoo np", "!", m), None);
        assert_eq!(parse("canens: play url", "!", None), None);
    }

    #[test]
    fn not_addressed_returns_none() {
        assert_eq!(parse("hello", "!", None), None);
        assert_eq!(parse("hello", "!", Some("canens")), None);
        assert_eq!(parse("", "!", None), None);
        assert_eq!(parse("hi !play x", "!", None), None);
    }

    #[test]
    fn empty_after_prefix() {
        assert_eq!(p("!"), Err(ParseError::Empty));
        assert_eq!(p("!   "), Err(ParseError::Empty));
    }

    #[test]
    fn unicode_does_not_panic() {
        assert!(matches!(p("!плей ✓"), Err(ParseError::Unknown(_))));
        assert!(matches!(p("!play ✓"), Ok(Command::Play(_))));
        assert!(parse("ёё: ✓", "!", Some("ёё")).is_some());
    }

    #[test]
    fn unknown_command() {
        assert_eq!(
            p("!frobnicate"),
            Err(ParseError::Unknown("frobnicate".into()))
        );
    }

    #[test]
    fn play_family_requires_argument() {
        for cmd in [
            "play",
            "p",
            "playnext",
            "insert",
            "playnow",
            "save",
            "load",
            "delplaylist",
        ] {
            assert!(
                matches!(p(&format!("!{cmd}")), Err(ParseError::MissingArg(_))),
                "{cmd}"
            );
            assert!(
                matches!(p(&format!("!{cmd}   ")), Err(ParseError::MissingArg(_))),
                "{cmd}"
            );
        }
        assert_eq!(p("!playnow x"), Ok(Command::PlayNow("x".into())));
        assert_eq!(p("!save mix"), Ok(Command::Save("mix".into())));
        assert_eq!(p("!load mix"), Ok(Command::Load("mix".into())));
        assert_eq!(
            p("!delplaylist mix"),
            Ok(Command::DelPlaylist("mix".into()))
        );
    }

    #[test]
    fn seek_formats() {
        assert_eq!(
            p("!seek 1:30"),
            Ok(Command::Seek(SeekTo::Absolute(secs(90))))
        );
        assert_eq!(
            p("!seek 1:02:03"),
            Ok(Command::Seek(SeekTo::Absolute(secs(3723))))
        );
        assert_eq!(p("!seek 45"), Ok(Command::Seek(SeekTo::Absolute(secs(45)))));
        assert_eq!(p("!seek +15"), Ok(Command::Seek(SeekTo::Forward(secs(15)))));
        assert_eq!(p("!seek -10"), Ok(Command::Seek(SeekTo::Back(secs(10)))));
        assert_eq!(
            p("!seek 90:00"),
            Ok(Command::Seek(SeekTo::Absolute(secs(5400))))
        );
        assert!(matches!(p("!seek 1:99"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!seek 1:60:00"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!seek abc"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!seek 1::2"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!seek 1:2:3:4"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!seek +"), Err(ParseError::BadArg { .. })));
        assert_eq!(
            p("!seek 24:00:00"),
            Ok(Command::Seek(SeekTo::Absolute(secs(86400))))
        );
        for s in ["!seek 24:00:01", "!seek +86401", "!seek -999999999999"] {
            assert!(matches!(p(s), Err(ParseError::BadArg { .. })), "{s}");
        }
        assert!(matches!(p("!seek"), Err(ParseError::MissingArg(_))));
    }

    #[test]
    fn volume_range() {
        assert_eq!(p("!volume 0"), Ok(Command::Volume(Some(0))));
        assert_eq!(p("!volume 150"), Ok(Command::Volume(Some(150))));
        assert!(matches!(p("!volume 151"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!volume abc"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!volume -5"), Err(ParseError::BadArg { .. })));
    }

    #[test]
    fn remove_specs() {
        assert_eq!(
            p("!remove @a:example.org"),
            Ok(Command::Remove(RemoveSpec::User(uid("a"))))
        );
        assert_eq!(p("!remove dupes"), Ok(Command::Remove(RemoveSpec::Dupes)));
        assert_eq!(p("!remove 4"), Ok(Command::Remove(RemoveSpec::Pos(4))));
        assert_eq!(
            p("!remove 3-3"),
            Ok(Command::Remove(RemoveSpec::Range(3, 3)))
        );
        assert!(matches!(p("!remove 7-3"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!remove 0"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!remove 0-2"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!remove @bad"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!remove x"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!remove"), Err(ParseError::MissingArg(_))));
    }

    #[test]
    fn skip_zero_bad() {
        assert!(matches!(p("!skip 0"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!skip x"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!skip -1"), Err(ParseError::BadArg { .. })));
    }

    #[test]
    fn queue_page_must_be_positive() {
        assert!(matches!(p("!queue 0"), Err(ParseError::BadArg { .. })));
        assert_eq!(p("!queue 1"), Ok(Command::Queue(Some(1))));
    }

    #[test]
    fn move_and_swap_need_two_positive_ints() {
        assert_eq!(p("!move 3 1"), Ok(Command::Move(3, 1)));
        assert_eq!(p("!swap 2   5"), Ok(Command::Swap(2, 5)));
        assert!(matches!(p("!move 3"), Err(ParseError::MissingArg(_))));
        assert!(matches!(p("!move"), Err(ParseError::MissingArg(_))));
        assert!(matches!(p("!swap 0 1"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!swap a b"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!swap 1 2 3"), Err(ParseError::BadArg { .. })));
    }

    #[test]
    fn repeat_modes() {
        assert_eq!(p("!repeat off"), Ok(Command::Repeat(Repeat::Off)));
        assert_eq!(p("!repeat Track"), Ok(Command::Repeat(Repeat::Track)));
        assert_eq!(p("!repeat queue"), Ok(Command::Repeat(Repeat::Queue)));
        assert!(matches!(p("!repeat all"), Err(ParseError::BadArg { .. })));
        assert!(matches!(p("!repeat"), Err(ParseError::MissingArg(_))));
    }

    #[test]
    fn settings_perm_help_forms() {
        assert_eq!(p("!settings"), Ok(Command::Settings(None, None)));
        assert_eq!(
            p("!settings queue_limit"),
            Ok(Command::Settings(Some("queue_limit".into()), None))
        );
        assert_eq!(
            p("!settings queue_limit   50 "),
            Ok(Command::Settings(
                Some("queue_limit".into()),
                Some("50".into())
            ))
        );
        assert_eq!(
            p("!perm allow queue.add everyone"),
            Ok(Command::Perm(vec![
                "allow".into(),
                "queue.add".into(),
                "everyone".into()
            ]))
        );
        assert_eq!(p("!help"), Ok(Command::Help(None)));
        assert_eq!(p("!help play"), Ok(Command::Help(Some("play".into()))));
    }

    // ---- permission requirements ----

    fn track(locator: &str) -> TrackRef {
        TrackRef {
            source: Source::Youtube,
            locator: locator.to_owned(),
            title: None,
            artist: None,
            duration: Some(secs(180)),
            is_live: false,
            original_url: None,
        }
    }

    fn push(q: &mut Queue, who: &str, locator: &str) {
        q.push_back(
            vec![track(locator)],
            &uid(who),
            OffsetDateTime::UNIX_EPOCH,
            &Limits::default(),
        );
    }

    /// Current A1, upcoming A2, B1, A3.
    fn mixed_queue() -> Queue {
        let mut q = Queue::new();
        push(&mut q, "a", "A1");
        push(&mut q, "a", "A2");
        push(&mut q, "b", "B1");
        push(&mut q, "a", "A3");
        q.advance();
        q
    }

    fn actor(name: &str, power_level: i64) -> Actor {
        Actor {
            user: uid(name),
            power_level,
            is_bot_admin: false,
        }
    }

    fn verdict(cmd: &str, q: &Queue, who: &Actor) -> Result<(), Denied> {
        let need = required(&p(cmd).unwrap(), q, &who.user).unwrap();
        check(who, &need, &RoomRules::default())
    }

    fn owners(names: &[&str]) -> BTreeSet<UserId> {
        names.iter().map(|n| uid(n)).collect()
    }

    #[test]
    fn member_cannot_skip_over_foreign() {
        let q = mixed_queue();
        let a = actor("a", 0);
        let need = required(&Command::Skip(Some(3)), &q, &a.user).unwrap();
        assert_eq!(
            need,
            Need::OwnOrAll {
                own: Permission::PlaybackControlOwn,
                all: Permission::PlaybackControl,
                owners: owners(&["a", "b"]),
            }
        );
        assert_eq!(
            check(&a, &need, &RoomRules::default()),
            Err(Denied::Missing(Permission::PlaybackControl))
        );
    }

    #[test]
    fn skip_n_counts_only_jumped_over_tracks() {
        let q = mixed_queue();
        // skip 2 jumps over current A1 and position 1 (A2) only.
        assert_eq!(verdict("!skip 2", &q, &actor("a", 0)), Ok(()));
        assert!(verdict("!skip 3", &q, &actor("a", 0)).is_err());
    }

    #[test]
    fn member_can_skip_own_current() {
        let q = mixed_queue();
        assert_eq!(verdict("!skip", &q, &actor("a", 0)), Ok(()));
        assert!(verdict("!skip", &q, &actor("b", 0)).is_err());
    }

    #[test]
    fn member_cannot_pause_foreign_current() {
        let q = mixed_queue();
        let b = actor("b", 0);
        for cmd in ["!pause", "!resume", "!seek 10"] {
            assert!(verdict(cmd, &q, &b).is_err(), "{cmd}");
            assert_eq!(verdict(cmd, &q, &actor("a", 0)), Ok(()), "{cmd}");
        }
    }

    #[test]
    fn member_remove_range_with_foreign_denied() {
        let q = mixed_queue();
        let a = actor("a", 0);
        assert!(verdict("!remove 1-3", &q, &a).is_err());
        assert!(verdict("!remove 2", &q, &a).is_err());
        assert_eq!(verdict("!remove 1", &q, &a), Ok(()));
        assert_eq!(verdict("!remove 3", &q, &a), Ok(()));
        assert_eq!(verdict("!remove 2", &q, &actor("m", 50)), Ok(()));
    }

    #[test]
    fn playnext_needs_manage_all() {
        let q = mixed_queue();
        for cmd in [
            "!playnext x",
            "!playnow x",
            "!shuffle",
            "!reverse",
            "!clear",
            "!move 1 2",
            "!swap 1 2",
            "!remove dupes",
            "!remove @a:example.org",
        ] {
            let need = required(&p(cmd).unwrap(), &q, &uid("a")).unwrap();
            assert_eq!(need, Need::Perm(Permission::QueueManageAll), "{cmd}");
            assert!(verdict(cmd, &q, &actor("a", 0)).is_err(), "{cmd}");
            assert_eq!(verdict(cmd, &q, &actor("m", 50)), Ok(()), "{cmd}");
        }
    }

    #[test]
    fn moderator_skip_over_foreign_ok() {
        let q = mixed_queue();
        assert_eq!(verdict("!skip 3", &q, &actor("m", 50)), Ok(()));
        assert_eq!(verdict("!pause", &q, &actor("m", 50)), Ok(()));
    }

    #[test]
    fn previous_checks_owner_of_last_history_entry() {
        let mut q = mixed_queue(); // current A1, no history
        q.advance(); // history [A1], current A2
        // Last history entry and current track are both a's.
        assert_eq!(verdict("!previous", &q, &actor("a", 0)), Ok(()));
        assert!(verdict("!previous", &q, &actor("b", 0)).is_err());
        q.advance(); // history [A1, A2], current B1
        // Last history entry is a's, but B's current track would be displaced.
        assert!(verdict("!previous", &q, &actor("a", 0)).is_err());
        assert!(verdict("!previous", &q, &actor("b", 0)).is_err());
        q.advance(); // history [.., B1], current A3
        assert!(verdict("!previous", &q, &actor("a", 0)).is_err());
        assert!(verdict("!previous", &q, &actor("b", 0)).is_err());
        q.advance(); // history [.., A3], no current track
        assert_eq!(verdict("!previous", &q, &actor("a", 0)), Ok(()));
        assert!(verdict("!previous", &q, &actor("b", 0)).is_err());
    }

    #[test]
    fn nonexistent_targets_are_queue_errors() {
        let empty = Queue::new();
        let a = uid("a");
        for cmd in [
            Command::Pause,
            Command::Resume,
            Command::Skip(None),
            Command::Seek(SeekTo::Forward(secs(1))),
        ] {
            assert_eq!(
                required(&cmd, &empty, &a),
                Err(QueueError::Empty),
                "{cmd:?}"
            );
        }
        assert_eq!(
            required(&Command::Previous, &empty, &a),
            Err(QueueError::NoHistory)
        );
        assert_eq!(
            required(&Command::Remove(RemoveSpec::Pos(1)), &empty, &a),
            Err(QueueError::Empty)
        );
        let q = mixed_queue();
        assert_eq!(
            required(&Command::Skip(Some(9)), &q, &a),
            Err(QueueError::OutOfRange { pos: 9, len: 3 })
        );
        assert_eq!(
            required(&Command::Remove(RemoveSpec::Range(2, 9)), &q, &a),
            Err(QueueError::OutOfRange { pos: 9, len: 3 })
        );
        assert_eq!(
            required(&Command::Remove(RemoveSpec::Range(3, 2)), &q, &a),
            Err(QueueError::BadRange)
        );
        assert!(required(&Command::Skip(Some(0)), &q, &a).is_err());
        // Current exists but the queue is otherwise empty: skip n is out of range.
        let mut solo = Queue::new();
        push(&mut solo, "a", "A1");
        solo.advance();
        assert!(required(&Command::Skip(Some(1)), &solo, &a).is_err());
        assert!(required(&Command::Skip(None), &solo, &a).is_ok());
    }

    #[test]
    fn simple_requirements() {
        let q = mixed_queue();
        let a = uid("a");
        let perm = |c: &Command| required(c, &q, &a).unwrap();
        assert_eq!(
            perm(&Command::Play("x".into())),
            Need::Perm(Permission::QueueAdd)
        );
        assert_eq!(
            perm(&Command::Load("x".into())),
            Need::Perm(Permission::QueueAdd)
        );
        assert_eq!(
            perm(&Command::Pick {
                number: 1,
                list: None
            }),
            Need::Perm(Permission::QueueAdd)
        );
        assert_eq!(
            perm(&Command::Repeat(Repeat::Off)),
            Need::Perm(Permission::PlaybackControl)
        );
        assert_eq!(
            perm(&Command::Stop),
            Need::Perm(Permission::PlaybackControl)
        );
        assert_eq!(
            perm(&Command::Volume(Some(10))),
            Need::Perm(Permission::PlaybackVolume)
        );
        assert_eq!(perm(&Command::Join), Need::Perm(Permission::SessionJoin));
        assert_eq!(perm(&Command::Leave), Need::Perm(Permission::SessionLeave));
        assert_eq!(
            perm(&Command::Settings(Some("k".into()), Some("v".into()))),
            Need::Perm(Permission::Settings)
        );
        assert_eq!(
            perm(&Command::Perm(vec!["clear".into()])),
            Need::Perm(Permission::Settings)
        );
        for c in [
            Command::NowPlaying,
            Command::Queue(None),
            Command::History,
            Command::Volume(None),
            Command::Settings(None, None),
            Command::Settings(Some("k".into()), None),
            Command::Perm(vec![]),
            Command::Help(None),
            Command::Playlists,
            Command::Save("x".into()),
            Command::DelPlaylist("x".into()),
        ] {
            assert_eq!(perm(&c), Need::None, "{c:?}");
        }
    }

    #[test]
    fn help_access_matches_required() {
        let mut q = Queue::new();
        for (who, loc) in [("a", "A1"), ("a", "A2"), ("b", "B1"), ("a", "A3")] {
            push(&mut q, who, loc);
        }
        q.advance();
        q.advance();
        let samples: &[(&str, &[&str])] = &[
            ("play", &["x"]),
            ("playnext", &["x"]),
            ("playnow", &["x"]),
            ("pause", &[""]),
            ("resume", &[""]),
            ("skip", &["", "2"]),
            ("previous", &[""]),
            ("seek", &["5"]),
            ("stop", &[""]),
            ("join", &[""]),
            ("leave", &[""]),
            ("volume", &["", "50"]),
            ("nowplaying", &[""]),
            ("queue", &[""]),
            ("remove", &["1", "1-2", "@b:example.org", "dupes"]),
            ("move", &["1 2"]),
            ("swap", &["1 2"]),
            ("shuffle", &[""]),
            ("reverse", &[""]),
            ("clear", &[""]),
            ("repeat", &["off"]),
            ("history", &[""]),
            ("save", &["x"]),
            ("load", &["x"]),
            ("playlists", &[""]),
            ("delplaylist", &["x"]),
            ("settings", &["", "k v"]),
            ("perm", &["", "clear"]),
            ("help", &[""]),
            ("login", &["youtube"]),
        ];
        let covered: Vec<&str> = samples.iter().map(|(n, _)| *n).collect();
        for c in COMMANDS {
            assert!(covered.contains(&c.name), "{} has no sample", c.name);
        }
        for (name, args) in samples {
            let info = COMMANDS.iter().find(|c| c.name == *name).unwrap();
            // `all` of an own-or-all need may be left implicit in the text.
            let mut needed = BTreeSet::new();
            let mut optional = BTreeSet::new();
            let mut anyone = false;
            for arg in *args {
                let cmd = p(format!("!{name} {arg}").trim()).unwrap();
                match required(&cmd, &q, &uid("a")).unwrap() {
                    Need::None => anyone = true,
                    Need::BotAdmin => {}
                    Need::Perm(x) => {
                        needed.insert(x.as_str());
                    }
                    Need::OwnOrAll { own, all, .. } => {
                        needed.insert(own.as_str());
                        optional.insert(all.as_str());
                    }
                }
            }
            let words: Vec<&str> = info
                .access
                .split(|c: char| !(c.is_ascii_alphanumeric() || c == '.' || c == '_'))
                .collect();
            let listed: BTreeSet<&str> = Permission::ALL
                .iter()
                .map(|x| x.as_str())
                .filter(|x| words.contains(x))
                .collect();
            let allowed: BTreeSet<&str> = needed.union(&optional).copied().collect();
            assert!(
                needed.is_subset(&listed) && listed.is_subset(&allowed),
                "access of {name}: {}",
                info.access
            );
            assert_eq!(words.contains(&"anyone"), anyone, "access of {name}");
        }
    }
}
