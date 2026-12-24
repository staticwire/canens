// SPDX-License-Identifier: AGPL-3.0-or-later

//! Help text, generated from the command table of the parser.

use std::fmt::Write as _;

use crate::command::{COMMANDS, CommandInfo, canonical_name};

/// Builds the help text: an overview, or details of one command.
///
/// `topic` may be a command word or alias. `prefix` is the room's command
/// prefix.
#[must_use]
pub fn help(topic: Option<&str>, prefix: &str) -> String {
    let found = topic
        .map(|t| t.trim().to_lowercase())
        .filter(|t| !t.is_empty());
    if let Some(word) = found {
        let info = canonical_name(&word).and_then(|n| COMMANDS.iter().find(|c| c.name == n));
        return match info {
            Some(info) => detail(info, prefix),
            None => format!("Unknown command. Try `{prefix}help` for the list."),
        };
    }
    let mut out = format!("Commands (prefix `{prefix}`):\n");
    for c in COMMANDS {
        let mut line = format!("{prefix}{}", c.name);
        if !c.aliases.is_empty() {
            let aliases: Vec<_> = c.aliases.iter().map(|a| format!("{prefix}{a}")).collect();
            let _ = write!(line, " ({})", aliases.join(", "));
        }
        if !c.usage.is_empty() {
            let _ = write!(line, " {}", c.usage);
        }
        let _ = writeln!(out, "{line} - {}", c.summary);
    }
    let _ = write!(out, "Details: {prefix}help <command>");
    out
}

fn detail(c: &CommandInfo, prefix: &str) -> String {
    let mut out = format!("{prefix}{}", c.name);
    if !c.usage.is_empty() {
        let _ = write!(out, " {}", c.usage);
    }
    let _ = write!(out, "\n{}.", c.summary);
    if !c.aliases.is_empty() {
        let aliases: Vec<_> = c.aliases.iter().map(|a| format!("{prefix}{a}")).collect();
        let _ = write!(out, "\nAliases: {}.", aliases.join(", "));
    }
    let _ = write!(out, "\nAllowed for: {}.", c.access);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::{ParseError, parse};

    #[test]
    fn help_lists_every_command() {
        let text = help(None, "!");
        for c in COMMANDS {
            for word in std::iter::once(&c.name).chain(c.aliases) {
                assert!(text.contains(&format!("!{word}")), "{word} missing");
                // The parser must accept every listed word.
                let parsed = parse(&format!("!{word} 1"), "!", None).unwrap();
                assert!(
                    !matches!(parsed, Err(ParseError::Unknown(_))),
                    "{word} is not parsed"
                );
            }
        }
        assert!(text.contains("!help <command>"));
    }

    #[test]
    fn help_topic_shows_aliases_and_permission() {
        let t = help(Some("S"), "!");
        assert!(t.contains("!skip") && t.contains("!s") && t.contains("playback.control_own"));
        assert!(help(Some("nope"), "!").starts_with("Unknown command"));
    }

    #[test]
    fn help_says_that_play_takes_a_link_or_a_search() {
        for command in ["play", "playnext", "playnow"] {
            let text = help(Some(command), "!");
            let usage = format!("!{command} <link or search>");
            assert!(text.contains(&usage), "{text}");
        }
    }
}
