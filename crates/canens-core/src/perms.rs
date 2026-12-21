// SPDX-License-Identifier: AGPL-3.0-or-later

//! Permission model: who may do what in a room.

use std::collections::BTreeSet;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::command::ParseError;
use crate::ids::UserId;

/// Type of the room state event (state key `""`) that holds [`RoomRules`].
pub const PERMS_EVENT_TYPE: &str = "io.github.staticwire.canens.permissions";

/// Power level at or above which a room member counts as a moderator.
pub const MODERATOR_PL: i64 = 50;

/// An action that may be gated by room rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Permission {
    /// Add tracks to the queue.
    QueueAdd,
    /// Remove or reorder one's own tracks.
    QueueManageOwn,
    /// Remove or reorder anyone's tracks.
    QueueManageAll,
    /// Skip or pause while only one's own tracks are affected.
    PlaybackControlOwn,
    /// Control playback regardless of track owners.
    PlaybackControl,
    /// Change the volume.
    PlaybackVolume,
    /// Bring the bot into a voice session.
    SessionJoin,
    /// Make the bot leave a voice session.
    SessionLeave,
    /// Change room settings.
    Settings,
}

impl Permission {
    /// Every permission, in declaration order.
    pub const ALL: [Self; 9] = [
        Self::QueueAdd,
        Self::QueueManageOwn,
        Self::QueueManageAll,
        Self::PlaybackControlOwn,
        Self::PlaybackControl,
        Self::PlaybackVolume,
        Self::SessionJoin,
        Self::SessionLeave,
        Self::Settings,
    ];

    /// Returns the dotted wire name, e.g. `queue.add`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::QueueAdd => "queue.add",
            Self::QueueManageOwn => "queue.manage_own",
            Self::QueueManageAll => "queue.manage_all",
            Self::PlaybackControlOwn => "playback.control_own",
            Self::PlaybackControl => "playback.control",
            Self::PlaybackVolume => "playback.volume",
            Self::SessionJoin => "session.join",
            Self::SessionLeave => "session.leave",
            Self::Settings => "settings",
        }
    }

    fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|p| p.as_str() == name)
    }

    /// Whether ordinary members hold this permission when no rule applies.
    const fn default_for_member(self) -> bool {
        matches!(
            self,
            Self::QueueAdd | Self::QueueManageOwn | Self::PlaybackControlOwn | Self::SessionJoin
        )
    }
}

impl Serialize for Permission {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Permission {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        Self::from_name(&name)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown permission {name:?}")))
    }
}

/// Whom a rule applies to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Subject {
    /// One specific user.
    User(UserId),
    /// Everyone with at least this power level.
    MinPowerLevel(i64),
    /// All room members.
    Everyone,
}

/// Whether a rule grants or removes a permission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Effect {
    /// The permission is granted.
    Allow,
    /// The permission is withheld.
    Deny,
}

/// A single permission rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rule {
    /// The permission this rule is about.
    pub permission: Permission,
    /// Whom it applies to.
    pub subject: Subject,
    /// Grant or withhold.
    pub effect: Effect,
}

/// Per-room rules, the content of the room state event.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomRules {
    /// The rules, in no particular order.
    pub rules: Vec<Rule>,
}

/// Who is trying to do something.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Actor {
    /// The acting user.
    pub user: UserId,
    /// The user's power level in the room.
    pub power_level: i64,
    /// Whether the user is a bot admin from configuration.
    pub is_bot_admin: bool,
}

/// What an operation requires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Need {
    /// No permission required.
    None,
    /// A single permission.
    Perm(Permission),
    /// A bot admin from configuration; room rules do not grant it.
    BotAdmin,
    /// `own` suffices when the actor owns every affected track, otherwise `all`.
    OwnOrAll {
        /// Permission sufficient when only the actor's own tracks are affected.
        own: Permission,
        /// Permission required when anyone else's track is affected.
        all: Permission,
        /// Owners of the affected tracks. Empty means nothing to affect; the
        /// caller handles that case as a queue error before checking rights.
        owners: BTreeSet<UserId>,
    },
}

/// The actor lacks what an operation requires.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Denied {
    /// A permission is missing.
    #[error("permission denied: missing `{}`", .0.as_str())]
    Missing(Permission),
    /// Only bot admins may do this.
    #[error("permission denied: only bot admins can do this")]
    NotBotAdmin,
}

/// Returns whether `actor` holds `perm` under `rules`.
///
/// Bot admins always pass. Otherwise the most specific matching rule for the
/// permission decides (`User` over `MinPowerLevel`, a higher threshold over a
/// lower one, both over `Everyone`) and `Deny` wins ties. With no matching
/// rule, moderators hold everything and members hold the member defaults.
#[must_use]
pub fn allowed(actor: &Actor, perm: Permission, rules: &RoomRules) -> bool {
    if actor.is_bot_admin {
        return true;
    }
    let specificity = |subject: &Subject| match subject {
        Subject::User(id) => (id == &actor.user).then_some((2, 0)),
        Subject::MinPowerLevel(n) => (*n <= actor.power_level).then_some((1, *n)),
        Subject::Everyone => Some((0, 0)),
    };
    let mut best: Option<((u8, i64), bool)> = None;
    for rule in rules.rules.iter().filter(|r| r.permission == perm) {
        let Some(level) = specificity(&rule.subject) else {
            continue;
        };
        let allow = rule.effect == Effect::Allow;
        best = match best {
            Some((b, _)) if b > level => best,
            Some((b, prev)) if b == level => Some((b, prev && allow)),
            _ => Some((level, allow)),
        };
    }
    match best {
        Some((_, allow)) => allow,
        None => actor.power_level >= MODERATOR_PL || perm.default_for_member(),
    }
}

/// Checks that `actor` satisfies `need`.
pub fn check(actor: &Actor, need: &Need, rules: &RoomRules) -> Result<(), Denied> {
    let require = |perm| {
        if allowed(actor, perm, rules) {
            Ok(())
        } else {
            Err(Denied::Missing(perm))
        }
    };
    match need {
        Need::None => Ok(()),
        Need::Perm(perm) => require(*perm),
        Need::BotAdmin if actor.is_bot_admin => Ok(()),
        Need::BotAdmin => Err(Denied::NotBotAdmin),
        Need::OwnOrAll { own, all, owners } => {
            if owners.iter().all(|o| o == &actor.user) && allowed(actor, *own, rules) {
                Ok(())
            } else {
                require(*all)
            }
        }
    }
}

/// A `perm` command, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermOp {
    /// Show the current rules.
    Show,
    /// Add a rule, replacing one with the same permission and subject.
    Set {
        /// The permission the rule is about.
        permission: Permission,
        /// Whom it applies to.
        subject: Subject,
        /// Grant or withhold.
        effect: Effect,
    },
    /// Remove every rule about a permission.
    Reset(Permission),
    /// Remove every rule.
    Clear,
}

fn parse_permission(word: &str) -> Result<Permission, ParseError> {
    Permission::from_name(&word.to_lowercase()).ok_or_else(|| ParseError::BadArg {
        arg: "permission",
        reason: format!("unknown permission `{word}`"),
    })
}

fn parse_subject(word: &str) -> Result<Subject, ParseError> {
    let bad = |reason: String| ParseError::BadArg {
        arg: "subject",
        reason,
    };
    if word.eq_ignore_ascii_case("everyone") {
        return Ok(Subject::Everyone);
    }
    if word.starts_with('@') {
        return UserId::parse(word)
            .map(Subject::User)
            .map_err(|e| bad(e.to_string()));
    }
    let level = word
        .get(..3)
        .filter(|head| head.eq_ignore_ascii_case("pl:"))
        .and_then(|_| word[3..].parse::<i64>().ok())
        .ok_or_else(|| bad("expected @user:server, pl:<level> or everyone".to_owned()))?;
    Ok(Subject::MinPowerLevel(level))
}

/// Parses the arguments of the `perm` command:
/// `allow|deny <permission> <@user:server|pl:N|everyone>`, `reset <permission>`,
/// `clear`, or nothing to show the rules.
pub fn parse_perm_args(args: &[String]) -> Result<PermOp, ParseError> {
    let too_many = || ParseError::BadArg {
        arg: "perm",
        reason: "too many arguments".to_owned(),
    };
    let Some((verb, rest)) = args.split_first() else {
        return Ok(PermOp::Show);
    };
    match verb.to_lowercase().as_str() {
        "allow" | "deny" => {
            let effect = if verb.eq_ignore_ascii_case("allow") {
                Effect::Allow
            } else {
                Effect::Deny
            };
            let [permission, subject, extra @ ..] = rest else {
                return Err(ParseError::MissingArg("permission and subject"));
            };
            if !extra.is_empty() {
                return Err(too_many());
            }
            Ok(PermOp::Set {
                permission: parse_permission(permission)?,
                subject: parse_subject(subject)?,
                effect,
            })
        }
        "reset" => match rest {
            [] => Err(ParseError::MissingArg("permission")),
            [permission] => parse_permission(permission).map(PermOp::Reset),
            _ => Err(too_many()),
        },
        "clear" if rest.is_empty() => Ok(PermOp::Clear),
        "clear" => Err(too_many()),
        _ => Err(ParseError::BadArg {
            arg: "perm",
            reason: format!("unknown action `{verb}`; expected allow, deny, reset or clear"),
        }),
    }
}

impl RoomRules {
    /// Applies a change. `Show` changes nothing.
    pub fn apply(&mut self, op: &PermOp) {
        match op {
            PermOp::Show => {}
            PermOp::Set {
                permission,
                subject,
                effect,
            } => {
                self.rules
                    .retain(|r| !(r.permission == *permission && r.subject == *subject));
                self.rules.push(Rule {
                    permission: *permission,
                    subject: subject.clone(),
                    effect: *effect,
                });
            }
            PermOp::Reset(permission) => self.rules.retain(|r| r.permission != *permission),
            PermOp::Clear => self.rules.clear(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn uid(s: &str) -> UserId {
        UserId::parse(s).unwrap()
    }

    fn actor(name: &str, power_level: i64) -> Actor {
        Actor {
            user: uid(&format!("@{name}:example.org")),
            power_level,
            is_bot_admin: false,
        }
    }

    fn rule(permission: Permission, subject: Subject, effect: Effect) -> Rule {
        Rule {
            permission,
            subject,
            effect,
        }
    }

    fn rules(rules: Vec<Rule>) -> RoomRules {
        RoomRules { rules }
    }

    #[test]
    fn member_defaults() {
        let a = actor("a", 0);
        let none = RoomRules::default();
        assert!(allowed(&a, Permission::QueueAdd, &none));
        assert!(allowed(&a, Permission::QueueManageOwn, &none));
        assert!(allowed(&a, Permission::PlaybackControlOwn, &none));
        assert!(allowed(&a, Permission::SessionJoin, &none));
        assert!(!allowed(&a, Permission::QueueManageAll, &none));
        assert!(!allowed(&a, Permission::PlaybackControl, &none));
        assert!(!allowed(&a, Permission::PlaybackVolume, &none));
        assert!(!allowed(&a, Permission::SessionLeave, &none));
        assert!(!allowed(&a, Permission::Settings, &none));
    }

    #[test]
    fn moderator_has_all() {
        let m = actor("m", MODERATOR_PL);
        let none = RoomRules::default();
        for p in Permission::ALL {
            assert!(allowed(&m, p, &none), "{p:?}");
        }
    }

    #[test]
    fn bot_admin_overrides_deny() {
        let mut a = actor("a", 0);
        a.is_bot_admin = true;
        let r = rules(vec![rule(
            Permission::Settings,
            Subject::Everyone,
            Effect::Deny,
        )]);
        assert!(allowed(&a, Permission::Settings, &r));
    }

    #[test]
    fn user_rule_beats_everyone_deny() {
        let a = actor("a", 0);
        let r = rules(vec![
            rule(Permission::QueueAdd, Subject::Everyone, Effect::Deny),
            rule(
                Permission::QueueAdd,
                Subject::User(a.user.clone()),
                Effect::Allow,
            ),
        ]);
        assert!(allowed(&a, Permission::QueueAdd, &r));
        assert!(!allowed(&actor("b", 0), Permission::QueueAdd, &r));
    }

    #[test]
    fn deny_wins_at_same_specificity() {
        let a = actor("a", 20);
        let r = rules(vec![
            rule(
                Permission::PlaybackVolume,
                Subject::MinPowerLevel(10),
                Effect::Allow,
            ),
            rule(
                Permission::PlaybackVolume,
                Subject::MinPowerLevel(10),
                Effect::Deny,
            ),
        ]);
        assert!(!allowed(&a, Permission::PlaybackVolume, &r));
    }

    #[test]
    fn higher_pl_threshold_more_specific() {
        let r = rules(vec![
            rule(
                Permission::PlaybackVolume,
                Subject::MinPowerLevel(10),
                Effect::Deny,
            ),
            rule(
                Permission::PlaybackVolume,
                Subject::MinPowerLevel(30),
                Effect::Allow,
            ),
        ]);
        assert!(allowed(&actor("a", 30), Permission::PlaybackVolume, &r));
        assert!(!allowed(&actor("b", 20), Permission::PlaybackVolume, &r));
        // Below every threshold: no rule matches, defaults apply.
        assert!(!allowed(&actor("c", 5), Permission::PlaybackVolume, &r));
    }

    #[test]
    fn rules_for_other_permissions_do_not_affect_defaults() {
        let r = rules(vec![rule(
            Permission::Settings,
            Subject::Everyone,
            Effect::Allow,
        )]);
        assert!(allowed(&actor("a", 0), Permission::QueueAdd, &r));
        assert!(allowed(&actor("a", 0), Permission::Settings, &r));
    }

    #[test]
    fn need_none_always_ok() {
        assert_eq!(
            check(&actor("a", 0), &Need::None, &RoomRules::default()),
            Ok(())
        );
    }

    #[test]
    fn need_perm_denied_names_permission() {
        let err = check(
            &actor("a", 0),
            &Need::Perm(Permission::Settings),
            &RoomRules::default(),
        )
        .unwrap_err();
        assert_eq!(err, Denied::Missing(Permission::Settings));
        assert!(err.to_string().contains("settings"));
    }

    fn own_or_all(owners: &[&UserId]) -> Need {
        Need::OwnOrAll {
            own: Permission::QueueManageOwn,
            all: Permission::QueueManageAll,
            owners: owners.iter().map(|u| (*u).clone()).collect(),
        }
    }

    #[test]
    fn own_or_all_own_only_ok() {
        let a = actor("a", 0);
        let need = own_or_all(&[&a.user]);
        assert_eq!(check(&a, &need, &RoomRules::default()), Ok(()));
    }

    #[test]
    fn own_or_all_mixed_denied() {
        let a = actor("a", 0);
        let b = uid("@b:example.org");
        let need = own_or_all(&[&a.user, &b]);
        assert_eq!(
            check(&a, &need, &RoomRules::default()),
            Err(Denied::Missing(Permission::QueueManageAll))
        );
    }

    #[test]
    fn own_or_all_foreign_denied_but_moderator_ok() {
        let b = uid("@b:example.org");
        let need = own_or_all(&[&b]);
        assert!(check(&actor("a", 0), &need, &RoomRules::default()).is_err());
        assert!(check(&actor("m", 50), &need, &RoomRules::default()).is_ok());
    }

    #[test]
    fn own_or_all_own_without_own_permission_denied() {
        let a = actor("a", 0);
        let need = own_or_all(&[&a.user]);
        let r = rules(vec![rule(
            Permission::QueueManageOwn,
            Subject::Everyone,
            Effect::Deny,
        )]);
        assert_eq!(
            check(&a, &need, &r),
            Err(Denied::Missing(Permission::QueueManageAll))
        );
    }

    #[test]
    fn rules_json_roundtrip() {
        let json = r#"{"rules":[{"permission":"playback.volume","subject":{"min_power_level":10},"effect":"allow"}]}"#;
        let parsed: RoomRules = serde_json::from_str(json).unwrap();
        assert_eq!(
            parsed,
            rules(vec![rule(
                Permission::PlaybackVolume,
                Subject::MinPowerLevel(10),
                Effect::Allow
            )])
        );
        assert_eq!(serde_json::to_string(&parsed).unwrap(), json);
    }

    #[test]
    fn subject_json_forms() {
        let user: Subject = serde_json::from_str(r#"{"user":"@a:example.org"}"#).unwrap();
        assert_eq!(user, Subject::User(uid("@a:example.org")));
        let everyone: Subject = serde_json::from_str(r#""everyone""#).unwrap();
        assert_eq!(everyone, Subject::Everyone);
    }

    #[test]
    fn unknown_permission_rejected() {
        let json = r#"{"permission":"queue.explode","subject":"everyone","effect":"allow"}"#;
        assert!(serde_json::from_str::<Rule>(json).is_err());
    }

    #[test]
    fn permission_strings_roundtrip() {
        for p in Permission::ALL {
            let s = serde_json::to_string(&p).unwrap();
            assert_eq!(s, format!("\"{}\"", p.as_str()));
            assert_eq!(serde_json::from_str::<Permission>(&s).unwrap(), p);
        }
    }

    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(str::to_owned).collect()
    }

    #[test]
    fn perm_args_forms() {
        assert_eq!(parse_perm_args(&[]), Ok(PermOp::Show));
        assert_eq!(
            parse_perm_args(&args("allow queue.add @u:example.org")),
            Ok(PermOp::Set {
                permission: Permission::QueueAdd,
                subject: Subject::User(uid("@u:example.org")),
                effect: Effect::Allow,
            })
        );
        assert_eq!(
            parse_perm_args(&args("deny playback.volume pl:50")),
            Ok(PermOp::Set {
                permission: Permission::PlaybackVolume,
                subject: Subject::MinPowerLevel(50),
                effect: Effect::Deny,
            })
        );
        assert_eq!(
            parse_perm_args(&args("allow settings everyone")),
            Ok(PermOp::Set {
                permission: Permission::Settings,
                subject: Subject::Everyone,
                effect: Effect::Allow,
            })
        );
        assert_eq!(
            parse_perm_args(&args("reset settings")),
            Ok(PermOp::Reset(Permission::Settings))
        );
        assert_eq!(parse_perm_args(&args("clear")), Ok(PermOp::Clear));
    }

    #[test]
    fn perm_args_errors() {
        for bad in [
            "allow",
            "allow queue.add",
            "allow queue.explode everyone",
            "allow queue.add pl:x",
            "allow queue.add someone",
            "allow queue.add everyone extra",
            "reset",
            "clear now",
            "grant queue.add everyone",
        ] {
            assert!(parse_perm_args(&args(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn apply_set_replaces_same_subject() {
        let mut r = RoomRules::default();
        let set = |effect| PermOp::Set {
            permission: Permission::PlaybackVolume,
            subject: Subject::Everyone,
            effect,
        };
        r.apply(&set(Effect::Allow));
        r.apply(&set(Effect::Deny));
        r.apply(&PermOp::Set {
            permission: Permission::Settings,
            subject: Subject::Everyone,
            effect: Effect::Allow,
        });
        assert_eq!(r.rules.len(), 2);
        assert_eq!(r.rules[0].effect, Effect::Deny);
        r.apply(&PermOp::Reset(Permission::PlaybackVolume));
        assert_eq!(r.rules.len(), 1);
        r.apply(&PermOp::Show);
        assert_eq!(r.rules.len(), 1);
        r.apply(&PermOp::Clear);
        assert_eq!(r.rules, Vec::new());
    }
}
