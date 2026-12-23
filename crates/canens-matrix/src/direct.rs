// SPDX-License-Identifier: AGPL-3.0-or-later

//! Private direct chats between the bot and one user.

use std::collections::{HashMap, HashSet};
use std::future::ready;
use std::sync::Arc;

use canens_core::{RoomKey, UserId};
use futures_util::StreamExt;
use matrix_sdk::config::RequestConfig;
use matrix_sdk::ruma::api::client::room::create_room::v3::{Request, RoomPreset};
use matrix_sdk::ruma::api::client::state::get_state_event_for_key;
use matrix_sdk::ruma::api::error::ErrorKind;
use matrix_sdk::ruma::events::room::encryption::RoomEncryptionEventContent;
use matrix_sdk::ruma::events::room::history_visibility::{
    HistoryVisibility, RoomHistoryVisibilityEventContent,
};
use matrix_sdk::ruma::events::room::member::MembershipState;
use matrix_sdk::ruma::events::{InitialStateEvent, MessageLikeEventType, StateEventType};
use matrix_sdk::ruma::{OwnedRoomId, OwnedUserId, UserId as SdkUserId};
use matrix_sdk::{Client, Room, RoomState};
use tokio::sync::OwnedMutexGuard;

use crate::inbound::is_private;
use crate::outbound::Outbox;
use crate::{MatrixError, in_time, sdk_err};

/// What decides whether a room serves as the direct chat with a user.
#[derive(Debug)]
struct Candidate {
    /// The bot created the room and no sync has returned its state yet.
    unsynced: bool,
    /// The bot can write to the user there, see [`is_usable`], and nobody else can read the
    /// room, see [`is_private`].
    private: bool,
    /// Membership of the user; `None` when the user was never in the room or it is not private.
    membership: Option<MembershipState>,
}

impl Candidate {
    fn serves(&self) -> bool {
        (self.unsynced || self.private)
            && matches!(
                self.membership,
                Some(MembershipState::Join | MembershipState::Invite)
            )
    }
}

/// The request for an encrypted room with `user` that passes [`is_private`].
fn direct_room_request(user: OwnedUserId) -> Request {
    let encryption = RoomEncryptionEventContent::with_recommended_defaults();
    // `Joined` would keep the room key from a user who has not accepted the invite yet.
    let history = RoomHistoryVisibilityEventContent::new(HistoryVisibility::Invited);
    let mut request = Request::new();
    request.is_direct = true;
    request.invite = vec![user];
    request.preset = Some(RoomPreset::TrustedPrivateChat);
    request.initial_state = vec![
        InitialStateEvent::with_empty_state_key(encryption).to_raw_any(),
        InitialStateEvent::with_empty_state_key(history).to_raw_any(),
    ];
    request
}

/// Creates the direct chat with `user`, records it in `created` and marks it in `m.direct`.
async fn create_direct_room(
    client: Client,
    user: UserId,
    user_id: OwnedUserId,
    mut created: OwnedMutexGuard<HashMap<UserId, OwnedRoomId>>,
) -> Result<OwnedRoomId, MatrixError> {
    // Repeating a request whose answer was lost would create one more room.
    let id = client
        .send(direct_room_request(user_id.clone()))
        .with_request_config(RequestConfig::new().disable_retry())
        .await
        .map_err(sdk_err)?
        .room_id;
    created.insert(user, id.clone());
    drop(created);
    // Without the mark the next run finds the room by its creator.
    if let Err(e) = in_time(client.account().mark_as_dm(&id, &[user_id])).await {
        tracing::warn!(error = %e, "cannot mark a room as a direct chat");
    }
    Ok(id)
}

/// Whether the homeserver refuses the bot a room, unlike an error that can pass.
fn is_refusal(e: &matrix_sdk::Error) -> bool {
    matches!(
        e.client_api_error_kind(),
        Some(ErrorKind::Forbidden | ErrorKind::NotFound)
    )
}

/// Whether nobody but the bot and `user` created `room` and the bot can write there.
async fn is_usable(room: &Room, user: &SdkUserId) -> bool {
    let me = room.own_user_id();
    !room.is_tombstoned()
        && room
            .creators()
            .is_some_and(|creators| creators.iter().all(|c| c == me || c == user))
        && room
            .power_levels_or_default()
            .await
            .user_can_send_message(me, MessageLikeEventType::RoomEncrypted)
}

/// Reads what [`Candidate`] needs. Only a room that can serve is asked for its members.
async fn candidate(room: &Room, user: &SdkUserId, created: bool) -> matrix_sdk::Result<Candidate> {
    let unsynced = created && !room.is_state_partially_or_fully_synced();
    let private = !unsynced && is_usable(room, user).await && is_private(room).await?;
    let membership = if unsynced || private {
        // Fetches the member list when the store does not hold all of it.
        room.get_member(user).await?.map(|m| m.membership().clone())
    } else {
        None
    };
    Ok(Candidate {
        unsynced,
        private,
        membership,
    })
}

/// Refuses a created room that the homeserver left without encryption.
///
/// The SDK encrypts messages only in a room that it knows as encrypted, so this waits until it
/// does.
async fn require_encryption(room: &Room) -> Result<(), MatrixError> {
    let encrypted = in_time(async {
        // Subscribed before the state is read, so that no update in between is lost.
        let updates = room.subscribe_info();
        if room.latest_encryption_state().await?.is_encrypted() {
            return Ok(true);
        }
        // Syncs can return a room without this event while the homeserver still creates it.
        let event = get_state_event_for_key::v3::Request::new(
            room.room_id().to_owned(),
            StateEventType::RoomEncryption,
            String::new(),
        );
        match room.client().send(event).await {
            Ok(_) => Ok(updates
                .any(|info| ready(info.encryption_state().is_encrypted()))
                .await),
            Err(e) if e.client_api_error_kind() == Some(&ErrorKind::NotFound) => Ok(false),
            Err(e) => Err(e.into()),
        }
    })
    .await?;
    if encrypted {
        Ok(())
    } else {
        Err(sdk_err(
            "the homeserver created a direct chat without encryption",
        ))
    }
}

/// Whether `room` serves as the direct chat with `user`. `created` marks a room of this run.
async fn serves(room: &Room, user: &SdkUserId, created: bool) -> Result<bool, MatrixError> {
    if created {
        require_encryption(room).await?;
    }
    in_time(async {
        match candidate(room, user, created).await {
            Err(e) if is_refusal(&e) => Ok(false),
            found => Ok(found?.serves()),
        }
    })
    .await
}

impl Outbox {
    /// Returns the private direct chat with `user` and creates one when there is none.
    ///
    /// The user is a member of the room or invited to it. While a room that could serve cannot be
    /// checked, or the homeserver creates rooms without encryption, no room is created.
    pub async fn direct_room(&self, user: &UserId) -> Result<RoomKey, MatrixError> {
        let user_id = OwnedUserId::try_from(user.as_str()).map_err(sdk_err)?;
        if self.client.user_id() == Some(&*user_id) {
            return Err(sdk_err("the bot has no direct chat with itself"));
        }
        let mut created = Arc::clone(&self.created).lock_owned().await;
        if let Some(id) = created.get(user)
            && self.client.get_room(id).is_none()
            && let Err(e) = self.client.join_room_by_id(id).await
        {
            if !is_refusal(&e) {
                return Err(sdk_err(e));
            }
            tracing::warn!(error = %e, "a created direct chat is gone");
            created.remove(user);
        }
        // The SDK lists a created room as a direct chat only after a sync.
        let known = created
            .get(user)
            .and_then(|id| self.client.get_room(id))
            .filter(|room| room.state() == RoomState::Joined);
        // Finds a chat whose mark in `m.direct` is missing.
        let own = self.client.joined_rooms().into_iter().filter(|room| {
            room.creators()
                .is_some_and(|creators| creators.iter().any(|c| c == room.own_user_id()))
        });
        let rooms = known
            .into_iter()
            .chain(self.client.get_dm_rooms(&user_id))
            .chain(own);
        let mut seen = HashSet::new();
        let mut failed = None;
        for room in rooms {
            let id = room.room_id();
            if !seen.insert(id.to_owned()) {
                continue;
            }
            match serves(&room, &user_id, created.get(user).is_some_and(|c| c == id)).await {
                Ok(true) => return RoomKey::parse(id.as_str()).map_err(sdk_err),
                Ok(false) => {}
                // The first error is the one of the created room, when that fails.
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        if let Some(e) = failed {
            return Err(e);
        }
        // In a task of its own, so that a caller that gives up does not lose the new room.
        let creation = create_direct_room(self.client.clone(), user.clone(), user_id, created);
        let id = tokio::spawn(creation)
            .await
            .map_err(|_| MatrixError::Task)??;
        // The bot is in the room already; joining it makes the room known to the SDK.
        let room = self.client.join_room_by_id(&id).await.map_err(sdk_err)?;
        require_encryption(&room).await?;
        RoomKey::parse(id.as_str()).map_err(sdk_err)
    }
}

#[cfg(test)]
mod tests {
    use matrix_sdk::ruma::user_id;
    use serde_json::json;

    use super::*;

    fn candidate(private: bool, membership: Option<MembershipState>) -> Candidate {
        Candidate {
            unsynced: false,
            private,
            membership,
        }
    }

    #[test]
    fn private_room_with_the_user_serves() {
        assert!(candidate(true, Some(MembershipState::Join)).serves());
        assert!(candidate(true, Some(MembershipState::Invite)).serves());
    }

    #[test]
    fn room_that_is_not_private_does_not_serve() {
        assert!(!candidate(false, Some(MembershipState::Join)).serves());
        assert!(!candidate(false, Some(MembershipState::Invite)).serves());
    }

    #[test]
    fn room_without_the_user_does_not_serve() {
        for gone in [
            Some(MembershipState::Leave),
            Some(MembershipState::Ban),
            Some(MembershipState::Knock),
            None,
        ] {
            assert!(!candidate(true, gone.clone()).serves(), "{gone:?}");
            let unsynced = Candidate {
                unsynced: true,
                ..candidate(false, gone.clone())
            };
            assert!(!unsynced.serves(), "{gone:?}");
        }
    }

    #[test]
    fn created_room_serves_before_its_state_is_synced() {
        let created = Candidate {
            unsynced: true,
            ..candidate(false, Some(MembershipState::Invite))
        };
        assert!(created.serves());
    }

    #[test]
    fn request_opens_a_private_encrypted_chat() {
        let alice = user_id!("@alice:example.org");
        let request = direct_room_request(alice.to_owned());
        assert!(request.is_direct);
        assert_eq!(request.invite, [alice]);
        assert_eq!(
            serde_json::to_value(&request.preset).unwrap(),
            "trusted_private_chat"
        );
        // Any other state event, such as a join rule, would override the preset.
        assert_eq!(
            serde_json::to_value(&request.initial_state).unwrap(),
            json!([
                {
                    "type": "m.room.encryption",
                    "state_key": "",
                    "content": {
                        "algorithm": "m.megolm.v1.aes-sha2",
                        "rotation_period_ms": 604_800_000,
                        "rotation_period_msgs": 100,
                    },
                },
                {
                    "type": "m.room.history_visibility",
                    "state_key": "",
                    "content": {"history_visibility": "invited"},
                },
            ])
        );
    }
}
