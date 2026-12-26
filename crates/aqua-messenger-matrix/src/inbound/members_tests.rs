//! `members` of a listed room, with the real matrix-sdk sync dispatch against
//! a fake homeserver on localhost.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use aqua_messenger::allowlist::AllowList;
use aqua_messenger::proto::Request;
use aqua_messenger::Profile;
use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::{SessionMeta, SessionTokens};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::inproc::LiveClient;

const OWN: &str = "@bridge:x";
const DAILY: &str = "!daily:x";
const OTHER: &str = "!other:x";
const LIST: &str = "[[rooms]]\nname = \"daily\"\nroom_id = \"!daily:x\"\n";

#[derive(Default)]
pub(super) struct Server {
    syncs: VecDeque<Value>,
    /// (user, membership), the same for every room.
    members: Vec<(&'static str, &'static str)>,
    refuse_members: bool,
    member_reads: usize,
    history: Vec<Value>,
    /// History pages, newest first; when set, `history` is not used.
    pub(super) pages: Vec<Vec<Value>>,
    /// A page (index) that is answered far too late.
    pub(super) stalled_page: Option<usize>,
    pub(super) page_reads: usize,
}

fn respond(server: &Mutex<Server>, path: &str, query: &str) -> (u16, Value, Duration) {
    let mut s = server.lock().unwrap();
    let mut delay = Duration::ZERO;
    let body = if path.ends_with("/versions") {
        json!({"versions": ["v1.1", "v1.11"]})
    } else if path.ends_with("/sync") {
        s.syncs.pop_front().unwrap_or(json!({"next_batch": "idle"}))
    } else if path.ends_with("/members") {
        s.member_reads += 1;
        delay = Duration::from_millis(200);
        if s.refuse_members {
            return (403, json!({"errcode": "M_FORBIDDEN", "error": "no"}), delay);
        }
        let chunk: Vec<Value> = s.members.iter().map(|(u, m)| member(u, m)).collect();
        json!({"chunk": chunk})
    } else if path.ends_with("/messages") {
        s.page_reads += 1;
        // the token of page N is "pN"
        let page = query
            .split('&')
            .find_map(|q| q.strip_prefix("from=p"))
            .and_then(|n| n.parse::<usize>().ok())
            .unwrap_or(0);
        if s.stalled_page == Some(page) {
            delay = Duration::from_secs(60);
        }
        match s.pages.get(page) {
            Some(chunk) if page + 1 < s.pages.len() => {
                json!({"start": "a", "end": format!("p{}", page + 1), "chunk": chunk})
            }
            Some(chunk) => json!({"start": "a", "chunk": chunk}),
            None => json!({"start": "a", "chunk": s.history}),
        }
    } else {
        json!({})
    };
    (200, body, delay)
}

async fn fake_homeserver(server: Arc<Mutex<Server>>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let server = server.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let (head_end, len, path) = loop {
                        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            let head = String::from_utf8_lossy(&buf[..i]).to_string();
                            let len = head
                                .lines()
                                .filter_map(|l| l.split_once(':'))
                                .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                                .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                                .unwrap_or(0);
                            let target = head.split_whitespace().nth(1).unwrap_or("");
                            let (path, query) = target.split_once('?').unwrap_or((target, ""));
                            let path = (path.to_string(), query.to_string());
                            if buf.len() >= i + 4 + len {
                                break (i + 4, len, path);
                            }
                        }
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    buf.drain(..head_end + len);
                    let (status, body, delay) = respond(&server, &path.0, &path.1);
                    tokio::time::sleep(delay).await;
                    let body = body.to_string();
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    if sock.write_all(resp.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    url
}

fn member(user: &str, membership: &str) -> Value {
    json!({"type": "m.room.member", "state_key": user, "sender": user,
        "event_id": format!("$m-{membership}-{}", &user[1..]), "origin_server_ts": 1,
        "room_id": DAILY, "content": {"membership": membership}})
}

fn message(id: &str) -> Value {
    json!({"type": "m.room.message", "sender": "@tim:x", "event_id": id, "origin_server_ts": 2,
        "room_id": DAILY, "content": {"msgtype": "m.text", "body": "do it"}})
}

/// A sync answer with `events` in the timeline of `room`.
fn sync_of(room: &str, events: Vec<Value>) -> Value {
    json!({"rooms": {"join": {room: {"timeline": {"events": events}}}}})
}

pub(super) struct Rig {
    pub(super) server: Arc<Mutex<Server>>,
    pub(super) client: Client,
    pub(super) engine: Arc<Engine<LiveClient>>,
    allow: PathBuf,
}

impl Rig {
    /// A client in `room` with both handlers registered; three members.
    pub(super) async fn new(tag: &str, room: &str) -> Rig {
        let server = Arc::new(Mutex::new(Server {
            members: vec![(OWN, "join"), ("@tim:x", "join"), ("@front:x", "join")],
            ..Server::default()
        }));
        let url = fake_homeserver(server.clone()).await;
        // No event cache, as in the agent's own client.
        let client = Client::builder()
            .homeserver_url(url)
            .with_event_cache(false)
            .build()
            .await
            .unwrap();
        client
            .restore_session(MatrixSession {
                meta: SessionMeta {
                    user_id: OWN.try_into().unwrap(),
                    device_id: "DEV".into(),
                },
                tokens: SessionTokens {
                    access_token: "t".into(),
                    refresh_token: None,
                },
            })
            .await
            .unwrap();
        let base = std::env::var_os("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let dir = base
            .join(".cache")
            .join(format!("msgr-members-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let allow = dir.join("allowlist.toml");
        std::fs::write(&allow, LIST).unwrap();
        let engine = Arc::new(Engine::new(
            Profile::host(),
            &dir,
            AllowList::new(allow.clone()),
            LiveClient::default(),
        ));
        register_member_handler(&client, engine.clone());
        message_handler(&client, OWN.into(), engine.clone());
        let rig = Rig {
            server,
            client,
            engine,
            allow,
        };
        rig.sync(sync_of(room, vec![member(OWN, "join")])).await;
        // what the survey records
        rig.engine.note_joined_room(room, SeenRoom::default());
        rig
    }

    async fn sync(&self, mut answer: Value) {
        // the SDK skips an answer whose token it has seen
        static BATCH: AtomicUsize = AtomicUsize::new(0);
        answer["next_batch"] = json!(format!("b{}", BATCH.fetch_add(1, Ordering::SeqCst)));
        self.server.lock().unwrap().syncs.push_back(answer);
        self.client
            .sync_once(SyncSettings::default().timeout(Duration::ZERO))
            .await
            .unwrap();
    }

    fn set_members(&self, members: &[(&'static str, &'static str)]) {
        self.server.lock().unwrap().members = members.to_vec();
    }

    async fn rooms(&self) -> Value {
        let r = self.engine.handle(Request::ListRecipients).await;
        serde_json::to_value(r).unwrap()["data"]["rooms"].clone()
    }

    async fn members(&self) -> Value {
        self.rooms().await[0]["members"].clone()
    }

    /// The `members` a session sees as soon as the next message is in the inbox.
    fn at_delivery(&self) -> tokio::task::JoinHandle<Value> {
        let engine = self.engine.clone();
        tokio::spawn(async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                while engine.inbox_len() == 0 {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .expect("nothing delivered");
            let r = engine.handle(Request::ListRecipients).await;
            serde_json::to_value(r).unwrap()["data"]["rooms"][0]["members"].clone()
        })
    }
}

#[tokio::test]
async fn joined_and_invited_are_listed_and_the_one_who_left_is_not() {
    let rig = Rig::new("three", DAILY).await;
    assert_eq!(rig.members().await, json!([OWN, "@front:x", "@tim:x"]));
    assert!(rig.rooms().await[0]["members_at_ms"].as_u64().unwrap() > 0);
    rig.set_members(&[
        (OWN, "join"),
        ("@tim:x", "join"),
        ("@front:x", "leave"),
        ("@mallory:x", "invite"),
        ("@bad:x", "ban"),
        ("@knock:x", "knock"),
    ]);
    // a membership event alone brings the new list
    rig.sync(sync_of(DAILY, vec![member("@mallory:x", "invite")]))
        .await;
    assert_eq!(rig.members().await, json!([OWN, "@mallory:x", "@tim:x"]));
}

#[tokio::test]
async fn a_newcomer_shows_before_the_message_that_follows() {
    let rig = Rig::new("order", DAILY).await;
    rig.set_members(&[(OWN, "join"), ("@tim:x", "join"), ("@mallory:x", "join")]);
    let seen = rig.at_delivery();
    rig.sync(sync_of(
        DAILY,
        vec![member("@mallory:x", "join"), message("$1")],
    ))
    .await;
    assert_eq!(seen.await.unwrap(), json!([OWN, "@mallory:x", "@tim:x"]));
}

#[tokio::test]
async fn a_failed_read_gives_null_and_the_next_message_reads_again() {
    let rig = Rig::new("failed", DAILY).await;
    rig.server.lock().unwrap().refuse_members = true;
    rig.sync(sync_of(DAILY, vec![member("@mallory:x", "join")]))
        .await;
    let room = rig.rooms().await[0].clone();
    assert_eq!(room["members"], Value::Null);
    assert_eq!(room["members_at_ms"], Value::Null);
    rig.server.lock().unwrap().refuse_members = false;
    let seen = rig.at_delivery();
    rig.sync(sync_of(DAILY, vec![message("$1")])).await;
    assert_eq!(seen.await.unwrap(), json!([OWN, "@front:x", "@tim:x"]));
}

#[tokio::test]
async fn a_list_without_the_own_account_is_not_certain() {
    let rig = Rig::new("own", DAILY).await;
    rig.set_members(&[("@tim:x", "join")]);
    rig.sync(sync_of(DAILY, vec![member("@tim:x", "join")]))
        .await;
    assert_eq!(rig.members().await, Value::Null);
}

#[tokio::test]
async fn a_room_listed_later_gets_its_list_without_a_restart() {
    let rig = Rig::new("later", OTHER).await;
    // unlisted: never read, not in the answer
    assert_eq!(rig.server.lock().unwrap().member_reads, 0);
    assert!(!rig.rooms().await.to_string().contains(OTHER));
    std::fs::write(
        &rig.allow,
        format!("{LIST}[[rooms]]\nname = \"other\"\nroom_id = \"{OTHER}\"\n"),
    )
    .unwrap();
    std::fs::File::options()
        .write(true)
        .open(&rig.allow)
        .unwrap()
        .set_modified(std::time::SystemTime::now() + Duration::from_secs(10))
        .unwrap();
    assert_eq!(rig.rooms().await[1]["members"], Value::Null);
    rig.sync(sync_of(OTHER, vec![message("$1")])).await;
    assert_eq!(rig.engine.inbox_len(), 1);
    assert_eq!(
        rig.rooms().await[1]["members"],
        json!([OWN, "@front:x", "@tim:x"])
    );
    // the read after a connect does the same without a message
    rig.engine.forget_all_members();
    read_all_listed_members(&rig.client, &*rig.engine).await;
    assert_eq!(
        rig.rooms().await[1]["members"],
        json!([OWN, "@front:x", "@tim:x"])
    );
}

#[tokio::test]
async fn backfill_reads_the_list_after_the_history() {
    let rig = Rig::new("backfill", DAILY).await;
    rig.sync(sync_of(DAILY, vec![member("@tim:x", "join")]))
        .await;
    // the newcomer's event has not reached the sync loop yet
    rig.set_members(&[(OWN, "join"), ("@tim:x", "join"), ("@mallory:x", "join")]);
    rig.server.lock().unwrap().history = vec![message("$old")];
    let seen = rig.at_delivery();
    let done = backfill_client(&rig.client, OWN, &rig.engine, BACKFILL_TIMEOUT).await;
    assert_eq!(done.added, 1);
    assert_eq!(seen.await.unwrap(), json!([OWN, "@mallory:x", "@tim:x"]));
}

#[tokio::test]
async fn a_change_while_unlisted_drops_the_old_list() {
    let rig = Rig::new("relisted", DAILY).await;
    assert_ne!(rig.members().await, Value::Null);
    let relist = |text: &str, secs: u64| {
        std::fs::write(&rig.allow, text).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&rig.allow)
            .unwrap()
            .set_modified(std::time::SystemTime::now() + Duration::from_secs(secs))
            .unwrap();
    };
    relist("", 10);
    rig.sync(sync_of(DAILY, vec![member("@mallory:x", "join")]))
        .await;
    relist(LIST, 20);
    assert_eq!(rig.members().await, Value::Null);
}
