//! How far back the backfill reads, against the fake homeserver.

use std::ops::RangeInclusive;

use serde_json::{json, Value};

use super::members_tests::Rig;
use super::*;

const OWN: &str = "@bridge:x";
const DAILY: &str = "!daily:x";

fn message(n: u64) -> Value {
    json!({"type": "m.room.message", "sender": "@tim:x", "event_id": format!("$n{n}"),
        "origin_server_ts": n, "room_id": DAILY,
        "content": {"msgtype": "m.text", "body": format!("number {n}")}})
}

/// Messages `range`, newest first, as a backward page holds them.
fn page(range: RangeInclusive<u64>) -> Vec<Value> {
    range.rev().map(message).collect()
}

/// A rig whose inbox already holds message `n`.
async fn knowing(tag: &str, n: u64) -> Rig {
    let rig = Rig::new(tag, DAILY).await;
    let ev: OriginalSyncRoomMessageEvent = serde_json::from_value(message(n)).unwrap();
    assert!(ingest_event(&rig.engine, OWN, &ev, DAILY, true));
    rig
}

/// Serve `pages`, run the backfill: (added, pages read, incomplete rooms).
async fn run(rig: &Rig, pages: Vec<Vec<Value>>, limit: Duration) -> (usize, usize, Vec<String>) {
    rig.server.lock().unwrap().pages = pages;
    let done = backfill_client(&rig.client, OWN, &rig.engine, limit).await;
    let reads = rig.server.lock().unwrap().page_reads;
    (done.added, reads, done.incomplete)
}

fn has(rig: &Rig, range: RangeInclusive<u64>) -> bool {
    range
        .into_iter()
        .all(|n| rig.engine.has_event(&format!("$n{n}")))
}

#[tokio::test]
async fn forty_five_missed_messages_come_from_two_pages() {
    let rig = knowing("pages45", 1).await;
    let pages = vec![page(17..=46), page(1..=16), page(0..=0)];
    assert_eq!(
        run(&rig, pages, BACKFILL_TIMEOUT).await,
        (45, 2, Vec::new())
    );
    assert!(has(&rig, 2..=46));
    // offering all of it again changes nothing
    let again = backfill_client(&rig.client, OWN, &rig.engine, BACKFILL_TIMEOUT).await;
    assert_eq!(again.added, 0);
}

#[tokio::test]
async fn exactly_one_full_page_missed_reads_on_to_the_known_one() {
    let rig = knowing("pages30", 1).await;
    let pages = vec![page(2..=31), page(1..=1), page(0..=0)];
    assert_eq!(
        run(&rig, pages, BACKFILL_TIMEOUT).await,
        (30, 2, Vec::new())
    );
}

#[tokio::test]
async fn a_known_event_on_the_first_page_ends_the_search() {
    let rig = knowing("first", 10).await;
    let pages = vec![page(10..=12), page(1..=9)];
    assert_eq!(run(&rig, pages, BACKFILL_TIMEOUT).await, (2, 1, Vec::new()));
}

#[tokio::test]
async fn an_event_the_audit_knows_ends_the_search() {
    let rig = knowing("audit", 1).await;
    rig.engine
        .audit(json!({"event": "sent", "room": false, "event_id": "$n20"}));
    let pages = vec![page(31..=40), page(20..=30), page(1..=19)];
    let (_, reads, incomplete) = run(&rig, pages, BACKFILL_TIMEOUT).await;
    assert_eq!((reads, incomplete), (2, Vec::new()));
}

#[tokio::test]
async fn a_room_nothing_is_known_of_gets_one_page() {
    let rig = Rig::new("newroom", DAILY).await;
    let pages = vec![page(16..=45), page(1..=15)];
    assert_eq!(
        run(&rig, pages, BACKFILL_TIMEOUT).await,
        (30, 1, Vec::new())
    );
}

#[tokio::test]
async fn the_start_of_the_room_ends_the_search_without_a_warning() {
    let rig = knowing("start", 100).await;
    let pages = vec![page(3..=4), page(1..=2)];
    assert_eq!(run(&rig, pages, BACKFILL_TIMEOUT).await, (4, 2, Vec::new()));
}

#[tokio::test]
async fn the_page_limit_keeps_what_was_read_and_names_the_room() {
    let rig = knowing("limit", 1000).await;
    let pages = (1..=BACKFILL_MAX_PAGES as u64 + 5)
        .rev()
        .map(|n| page(n..=n))
        .collect();
    assert_eq!(
        run(&rig, pages, BACKFILL_TIMEOUT).await,
        (
            BACKFILL_MAX_PAGES,
            BACKFILL_MAX_PAGES,
            vec![DAILY.to_string()]
        )
    );
}

#[tokio::test]
async fn a_timeout_keeps_the_pages_already_read() {
    let rig = knowing("timeout", 1).await;
    rig.server.lock().unwrap().stalled_page = Some(1);
    let pages = vec![page(17..=46), page(1..=16)];
    assert_eq!(
        run(&rig, pages, Duration::from_secs(3)).await,
        (30, 2, vec![DAILY.to_string()])
    );
    assert!(has(&rig, 17..=46));
}

/// An event the client has no key for.
fn sealed(id: &str) -> Value {
    json!({"type": "m.room.encrypted", "sender": "@tim:x", "event_id": id,
        "origin_server_ts": 5, "room_id": DAILY,
        "content": {"algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "AAAA",
            "device_id": "D", "sender_key": "K", "session_id": "S"}})
}

#[tokio::test]
async fn a_page_of_undecryptable_and_other_events_does_not_end_the_search() {
    let rig = knowing("utd", 1).await;
    let reaction = json!({"type": "m.reaction", "sender": "@tim:x", "event_id": "$r",
        "origin_server_ts": 6, "room_id": DAILY,
        "content": {"m.relates_to": {"rel_type": "m.annotation", "event_id": "$n1", "key": "+"}}});
    let pages = vec![page(10..=11), vec![sealed("$lost"), reaction], page(1..=3)];
    assert_eq!(run(&rig, pages, BACKFILL_TIMEOUT).await, (4, 3, Vec::new()));
}

#[tokio::test]
async fn a_known_event_ends_the_search_even_without_its_key() {
    let rig = knowing("newstore", 1).await;
    let pages = vec![vec![sealed("$new"), sealed("$n1")], vec![sealed("$old")]];
    assert_eq!(run(&rig, pages, BACKFILL_TIMEOUT).await, (0, 1, Vec::new()));
}
