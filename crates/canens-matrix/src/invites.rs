// SPDX-License-Identifier: AGPL-3.0-or-later

//! Room invites: accept only the ones the policy allows.

use canens_core::UserId;
use matrix_sdk::ruma::events::room::member::{MembershipState, StrippedRoomMemberEvent};
use matrix_sdk::{Client, Room};

/// Who may invite the bot into a room.
#[derive(Debug, Clone, Default)]
pub struct InvitePolicy {
    /// Bot administrators.
    pub admins: Vec<UserId>,
    /// Individual users that may invite the bot.
    pub allow_users: Vec<UserId>,
    /// Servers whose users may invite the bot (exact server part).
    pub allow_servers: Vec<String>,
}

impl InvitePolicy {
    /// Whether an invite from `inviter` is accepted.
    #[must_use]
    pub fn accepts(&self, inviter: &UserId) -> bool {
        if self.admins.contains(inviter) || self.allow_users.contains(inviter) {
            return true;
        }
        let server = inviter
            .as_str()
            .split_once(':')
            .map_or("", |(_, server)| server);
        self.allow_servers.iter().any(|s| s == server)
    }

    fn is_empty(&self) -> bool {
        self.admins.is_empty() && self.allow_users.is_empty() && self.allow_servers.is_empty()
    }
}

/// Registers the invite handler: joins rooms the policy accepts and leaves
/// the rest. Logs never include room names or contents.
pub fn spawn_invite_handler(client: &Client, policy: InvitePolicy) {
    if policy.is_empty() {
        tracing::warn!("no admins or allow lists are configured: every room invite is declined");
    }
    client.add_event_handler(
        move |ev: StrippedRoomMemberEvent, room: Room, client: Client| {
            let policy = policy.clone();
            async move {
                let is_invite_for_us = ev.content.membership == MembershipState::Invite
                    && client.user_id().is_some_and(|me| me == ev.state_key);
                if !is_invite_for_us {
                    return;
                }
                let accepted =
                    UserId::parse(ev.sender.as_str()).is_ok_and(|id| policy.accepts(&id));
                tokio::spawn(async move {
                    if accepted {
                        match room.join().await {
                            Ok(()) => {
                                tracing::info!(inviter = %ev.sender, "accepted a room invite");
                            }
                            Err(e) => tracing::warn!(error = %e, "joining an invited room failed"),
                        }
                    } else {
                        match room.leave().await {
                            Ok(()) => {
                                tracing::info!(inviter = %ev.sender, "declined a room invite");
                            }
                            Err(e) => tracing::warn!(error = %e, "declining a room invite failed"),
                        }
                    }
                });
            }
        },
    );
}
