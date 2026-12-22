// SPDX-License-Identifier: AGPL-3.0-or-later

//! Private direct chats between the bot and one user.

use std::collections::HashMap;
use std::sync::Arc;

use canens_core::{RoomKey, UserId};
use matrix_sdk::config::RequestConfig;
use matrix_sdk::ruma::api::client::room::create_room::v3::{Request, RoomPreset};
use matrix_sdk::ruma::events::InitialStateEvent;
use matrix_sdk::ruma::events::room::encryption::RoomEncryptionEventContent;
use matrix_sdk::ruma::events::room::history_visibility::{
    HistoryVisibility, RoomHistoryVisibilityEventContent,
};
use matrix_sdk::ruma::events::room::member::MembershipState;
use matrix_sdk::ruma::{OwnedRoomId, OwnedUserId};
use matrix_sdk::{Client, RoomState};
use tokio::sync::OwnedMutexGuard;

use crate::inbound::is_private;
use crate::outbound::Outbox;
use crate::{MatrixError, sdk_err};

/// What decides whether a room serves as the direct chat with a user.
#[derive(Debug)]
struct Candidate {
    /// The bot created the room and no sync has returned its state yet.
    unsynced: bool,
    /// Nobody else can read the room, see [`is_private`].
    private: bool,
    /// Membership of the user; `None` when the user was never in the room.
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
    if let Err(e) = client.account().mark_as_dm(&id, &[user_id]).await {
        tracing::warn!(error = %e, "cannot mark a room as a direct chat");
    }
    Ok(id)
}

impl Outbox {
    /// Returns the private direct chat with `user` and creates one when there is none.
    ///
    /// The user is a member of the room or invited to it.
    pub async fn direct_room(&self, user: &UserId) -> Result<RoomKey, MatrixError> {
        let user_id = OwnedUserId::try_from(user.as_str()).map_err(sdk_err)?;
        let created = Arc::clone(&self.created).lock_owned().await;
        if let Some(id) = created.get(user)
            && self.client.get_room(id).is_none()
        {
            self.client.join_room_by_id(id).await.map_err(sdk_err)?;
        }
        // The SDK lists a created room as a direct chat only after a sync.
        let known = created
            .get(user)
            .and_then(|id| self.client.get_room(id))
            .filter(|room| room.state() == RoomState::Joined);
        for room in known.into_iter().chain(self.client.get_dm_rooms(&user_id)) {
            // Fetches the member list when the store does not hold all of it.
            let member = room.get_member(&user_id).await.map_err(sdk_err)?;
            let candidate = Candidate {
                unsynced: !room.is_state_partially_or_fully_synced(),
                private: is_private(&room),
                membership: member.map(|m| m.membership().clone()),
            };
            if candidate.serves() {
                return RoomKey::parse(room.room_id().as_str()).map_err(sdk_err);
            }
        }
        // In a task of its own, so that a caller that gives up does not lose the new room.
        let creation = create_direct_room(self.client.clone(), user.clone(), user_id, created);
        let id = tokio::spawn(creation)
            .await
            .map_err(|_| MatrixError::Task)??;
        // The bot is in the room already; joining it makes the room known to the SDK.
        self.client.join_room_by_id(&id).await.map_err(sdk_err)?;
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
