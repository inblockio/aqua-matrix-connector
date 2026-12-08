//! `delete_message`: the redaction the bridge sends and the checks on the
//! event it removes. Only the bridge's own messages are ever redacted: the
//! homeserver would let a room admin (or the room's creator) redact anyone's
//! event, so the daemon refuses on its own, before anything is sent.

use anyhow::{anyhow, Context, Result};
use matrix_sdk::ruma::events::room::message::Relation;
use matrix_sdk::ruma::events::{AnySyncMessageLikeEvent, AnySyncTimelineEvent};
use matrix_sdk::ruma::{EventId, OwnedEventId, RoomId, UserId};
use matrix_sdk::Client;

/// Whether `original` may be redacted by the bridge (`own`): a message event
/// (`m.room.message` of any kind, or an own `m.room.encrypted` event the
/// bridge can no longer decrypt) sent by the bridge itself, not yet redacted
/// and not itself an edit. State events, reactions and everything sent by
/// somebody else are refused. The sender is checked first, so the answer for
/// another user's event never depends on its content or state.
pub fn check_deletable(own: &UserId, original: &AnySyncTimelineEvent) -> Result<(), String> {
    let id = original.event_id();
    if original.sender() != own {
        return Err(format!(
            "REFUSED: event {id} was sent by {}, not by the bridge ({own}); the bridge only deletes its own messages",
            original.sender()
        ));
    }
    let AnySyncTimelineEvent::MessageLike(msg) = original else {
        return Err(format!(
            "REFUSED: event {id} is an {} event, not a message; only messages are deleted",
            original.event_type()
        ));
    };
    if !matches!(
        msg,
        AnySyncMessageLikeEvent::RoomMessage(_) | AnySyncMessageLikeEvent::RoomEncrypted(_)
    ) {
        return Err(format!(
            "REFUSED: event {id} is an {} event, not a message; only messages are deleted",
            original.event_type()
        ));
    }
    if original.is_redacted() {
        return Err(format!(
            "ALREADY DELETED: event {id} was redacted before; nothing to do"
        ));
    }
    if let AnySyncMessageLikeEvent::RoomMessage(m) = msg {
        if let Some(Relation::Replacement(r)) =
            m.as_original().and_then(|o| o.content.relates_to.as_ref())
        {
            return Err(format!(
                "REFUSED: event {id} is itself an edit of {}; delete that original event id instead",
                r.event_id
            ));
        }
    }
    Ok(())
}

/// Defence in depth on top of the per-room lookup: when the event the
/// homeserver returned names a room (`room_id`), it must be the one the
/// delete was addressed to.
pub fn check_event_room(claimed: Option<&str>, room_id: &str) -> Result<(), String> {
    match claimed {
        Some(c) if c != room_id => Err(format!(
            "REFUSED: the event belongs to room {c}, not to the conversation {room_id} the delete named"
        )),
        _ => Ok(()),
    }
}

/// The redaction reason as sent: trimmed, empty = none.
pub fn redaction_reason(reason: Option<&str>) -> Option<&str> {
    reason.map(str::trim).filter(|r| !r.is_empty())
}

/// Load `original` from `room_id` on the live Client (the homeserver answers
/// per room, so an event from another room is not found), apply
/// [`check_deletable`] and [`check_event_room`], and only then redact it.
/// Returns the id of the redaction event.
pub async fn delete_own_message(
    client: &Client,
    room_id: &str,
    original: &EventId,
    reason: Option<&str>,
) -> Result<OwnedEventId> {
    let rid =
        <&RoomId>::try_from(room_id).map_err(|e| anyhow!("invalid room id {room_id}: {e}"))?;
    let room = client
        .get_room(rid)
        .ok_or_else(|| anyhow!("room {room_id} is not known to the bridge"))?;
    let own = client
        .user_id()
        .ok_or_else(|| anyhow!("the bridge Client is not logged in"))?;
    let ev = room.event(original, None).await.with_context(|| {
        format!(
            "cannot load event {original} from room {room_id} (unknown id, or not in that room)"
        )
    })?;
    let claimed_room = ev.raw().get_field::<String>("room_id").ok().flatten();
    check_event_room(claimed_room.as_deref(), room_id).map_err(anyhow::Error::msg)?;
    let parsed = ev
        .raw()
        .deserialize()
        .with_context(|| format!("event {original} could not be parsed"))?;
    check_deletable(own, &parsed).map_err(anyhow::Error::msg)?;
    let resp = room
        .redact(original, redaction_reason(reason), None)
        .await
        .with_context(|| format!("the homeserver refused to redact {original}"))?;
    Ok(resp.event_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use matrix_sdk::ruma::user_id;
    use serde_json::{json, Value};

    const OWN: &str = "@bridge:x";

    fn event(v: Value) -> AnySyncTimelineEvent {
        serde_json::from_value(v).unwrap()
    }

    fn message(sender: &str, content: Value) -> AnySyncTimelineEvent {
        event(json!({
            "type": "m.room.message",
            "event_id": "$orig:x",
            "sender": sender,
            "origin_server_ts": 1,
            "content": content,
        }))
    }

    fn text(body: &str) -> Value {
        json!({"msgtype": "m.text", "body": body})
    }

    fn redacted(sender: &str, ty: &str) -> AnySyncTimelineEvent {
        event(json!({
            "type": ty,
            "event_id": "$orig:x",
            "sender": sender,
            "origin_server_ts": 1,
            "content": {},
            "unsigned": {"redacted_because": {
                "type": "m.room.redaction",
                "event_id": "$red:x",
                "sender": sender,
                "origin_server_ts": 2,
                "content": {"reason": "outdated"},
                "redacts": "$orig:x",
            }},
        }))
    }

    fn check(ev: &AnySyncTimelineEvent) -> Result<(), String> {
        check_deletable(user_id!("@bridge:x"), ev)
    }

    #[test]
    fn the_bridges_own_messages_may_be_deleted() {
        assert_eq!(check(&message(OWN, text("hello"))), Ok(()));
        // a file, an image and a notice are messages too
        assert_eq!(
            check(&message(
                OWN,
                json!({"msgtype": "m.file", "body": "r.pdf", "url": "mxc://x/y"})
            )),
            Ok(())
        );
        assert_eq!(
            check(&message(OWN, json!({"msgtype": "m.notice", "body": "n"}))),
            Ok(())
        );
        // an own message the bridge cannot decrypt any more is still its own
        let enc = event(json!({
            "type": "m.room.encrypted",
            "event_id": "$orig:x",
            "sender": OWN,
            "origin_server_ts": 1,
            "content": {"algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "abc",
                        "session_id": "s", "sender_key": "k", "device_id": "D"},
        }));
        assert_eq!(check(&enc), Ok(()));
    }

    #[test]
    fn someone_elses_message_is_never_deleted_even_with_power_to() {
        let e = check(&message("@tim:x", text("hello"))).unwrap_err();
        assert!(e.starts_with("REFUSED"), "{e}");
        assert!(e.contains("@tim:x") && e.contains("not by the bridge"), "{e}");
        assert!(e.contains("only deletes its own"), "{e}");
        // an encrypted message from someone else: the sender decides, not the content
        let enc = event(json!({
            "type": "m.room.encrypted",
            "event_id": "$orig:x",
            "sender": "@tim:x",
            "origin_server_ts": 1,
            "content": {"algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "abc",
                        "session_id": "s", "sender_key": "k", "device_id": "D"},
        }));
        assert!(check(&enc).unwrap_err().starts_with("REFUSED"));
        // someone else's already redacted message: still not ours, no "already deleted"
        let e = check(&redacted("@tim:x", "m.room.message")).unwrap_err();
        assert!(e.starts_with("REFUSED") && e.contains("@tim:x"), "{e}");
        // a server whose name only looks like ours
        let e = check(&message("@bridge:y", text("hello"))).unwrap_err();
        assert!(e.starts_with("REFUSED"), "{e}");
    }

    #[test]
    fn an_already_redacted_event_answers_clearly() {
        for ty in ["m.room.message", "m.room.encrypted"] {
            let e = check(&redacted(OWN, ty)).unwrap_err();
            assert!(e.starts_with("ALREADY DELETED"), "{ty}: {e}");
            assert!(e.contains("$orig:x") && e.contains("nothing to do"), "{ty}: {e}");
        }
    }

    #[test]
    fn only_messages_are_deleted_never_state_or_other_events() {
        let state = event(json!({
            "type": "m.room.name",
            "event_id": "$orig:x",
            "sender": OWN,
            "origin_server_ts": 1,
            "state_key": "",
            "content": {"name": "Room"},
        }));
        let e = check(&state).unwrap_err();
        assert!(e.starts_with("REFUSED") && e.contains("not a message"), "{e}");
        let member = event(json!({
            "type": "m.room.member",
            "event_id": "$orig:x",
            "sender": OWN,
            "origin_server_ts": 1,
            "state_key": OWN,
            "content": {"membership": "join"},
        }));
        assert!(check(&member).unwrap_err().starts_with("REFUSED"));
        let reaction = event(json!({
            "type": "m.reaction",
            "event_id": "$orig:x",
            "sender": OWN,
            "origin_server_ts": 1,
            "content": {"m.relates_to": {"rel_type": "m.annotation", "event_id": "$o:x", "key": "x"}},
        }));
        let e = check(&reaction).unwrap_err();
        assert!(e.starts_with("REFUSED") && e.contains("not a message"), "{e}");
    }

    #[test]
    fn an_edit_points_at_the_original_to_delete_instead() {
        let edit = message(
            OWN,
            json!({
                "msgtype": "m.text",
                "body": "* v2",
                "m.new_content": {"msgtype": "m.text", "body": "v2"},
                "m.relates_to": {"rel_type": "m.replace", "event_id": "$first:x"},
            }),
        );
        let e = check(&edit).unwrap_err();
        assert!(e.starts_with("REFUSED") && e.contains("$first:x"), "{e}");
        assert!(e.contains("delete that original event id"), "{e}");
    }

    #[test]
    fn an_event_the_homeserver_places_in_another_room_is_refused() {
        assert_eq!(check_event_room(None, "!daily:x"), Ok(()));
        assert_eq!(check_event_room(Some("!daily:x"), "!daily:x"), Ok(()));
        let e = check_event_room(Some("!other:x"), "!daily:x").unwrap_err();
        assert!(e.starts_with("REFUSED") && e.contains("!other:x") && e.contains("!daily:x"), "{e}");
    }

    #[test]
    fn the_reason_is_passed_on_trimmed_and_empty_means_none() {
        assert_eq!(redaction_reason(None), None);
        assert_eq!(redaction_reason(Some("  ")), None);
        assert_eq!(
            redaction_reason(Some(" outdated, withdrawn ")),
            Some("outdated, withdrawn")
        );
    }
}
