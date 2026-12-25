//! Engine policy through both backends (in-process `Engine` and the unix
//! socket), against a mock Matrix transport. State dirs live under
//! `~/.cache` (disk), never `/tmp` (RAM-backed tmpfs on the dev host).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aqua_messenger::allowlist::{AllowList, Recipient};
use aqua_messenger::inbox::{InboxPolicy, MediaRef, NewEntry};
use aqua_messenger::mcp::{call_tool, SocketBackend};
use aqua_messenger::proto::Request;
use aqua_messenger::{
    jsonrpc, server, Dest, Engine, FetchRequest, Fetched, Mention, Profile, ReplyRef, Sent, Transport,
};
use async_trait::async_trait;
use serde_json::{json, Value};

#[derive(Default)]
struct Mock {
    /// (destination, text, reply)
    sent: Mutex<Vec<(Dest, String, Option<ReplyRef>)>>,
    fetches: AtomicUsize,
    payload: Vec<u8>,
    fail_sends: bool,
}

#[async_trait]
impl Transport for Mock {
    async fn send_text(
        &self,
        to: &Dest,
        md: &str,
        reply: Option<&ReplyRef>,
    ) -> Result<Sent, String> {
        if self.fail_sends {
            return Err("homeserver said no".into());
        }
        let mut s = self.sent.lock().unwrap();
        s.push((to.clone(), md.into(), reply.cloned()));
        Ok(Sent {
            event_id: format!("$ev{}", s.len()),
            thread_root: reply.and_then(|r| r.thread_root.clone()),
        })
    }
    async fn send_file(
        &self,
        to: &Dest,
        path: &Path,
        caption: &str,
        reply: Option<&ReplyRef>,
    ) -> Result<Sent, String> {
        self.send_text(to, &format!("FILE {} {caption}", path.display()), reply)
            .await
    }
    async fn send_mention(&self, to: &Dest, md: &str, m: &Mention) -> Result<Sent, String> {
        self.send_text(to, &format!("MENTION {} {md}", m.mxid), None)
            .await
    }
    async fn edit_text(
        &self,
        to: &Dest,
        event_id: &str,
        md: &str,
        mention: Option<&Mention>,
    ) -> Result<Sent, String> {
        if event_id.starts_with("$foreign") {
            return Err(format!(
                "REFUSED: event {event_id} was sent by someone else"
            ));
        }
        let m = mention.map(|m| format!("MENTION {} ", m.mxid)).unwrap_or_default();
        self.send_text(to, &format!("EDIT {event_id} {m}{md}"), None)
            .await
    }
    async fn delete_message(
        &self,
        to: &Dest,
        event_id: &str,
        reason: Option<&str>,
    ) -> Result<Sent, String> {
        if event_id.starts_with("$foreign") {
            return Err(format!(
                "REFUSED: event {event_id} was sent by someone else, not by the bridge"
            ));
        }
        if event_id.starts_with("$gone") {
            return Err(format!(
                "ALREADY DELETED: event {event_id} was redacted before; nothing to do"
            ));
        }
        let r = reason.map(|r| format!(" [{r}]")).unwrap_or_default();
        self.send_text(to, &format!("DELETE {event_id}{r}"), None)
            .await
    }
    async fn fetch(&self, req: FetchRequest) -> Result<Fetched, String> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        assert!(req.media.is_some());
        Ok(Fetched {
            bytes: self.payload.clone(),
            mimetype: Some("application/pdf".into()),
        })
    }
}

fn dir(tag: &str) -> PathBuf {
    let base = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let d = base
        .join(".cache")
        .join(format!("msgr-engine-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

const OWNER: &str = "@owner:localhost";

fn embedded(tag: &str, mock: Mock) -> (Arc<Engine<Mock>>, PathBuf) {
    let d = dir(tag);
    let owner = Recipient {
        name: "owner".into(),
        mxid: OWNER.into(),
        note: None,
    };
    let allow = AllowList::owner_only(owner, None, "Marina");
    (
        Arc::new(Engine::new(
            Profile::embedded_agent("Marina", "owner"),
            &d,
            allow,
            mock,
        )),
        d,
    )
}

async fn tool(e: &Engine<Mock>, name: &str, args: Value) -> (String, bool) {
    let desc = jsonrpc::describe(e.profile());
    call_tool(e, &desc, name, &args).await
}

fn attachment_entry(id: &str, size: Option<u64>) -> NewEntry {
    NewEntry {
        event_id: id.into(),
        room_id: "!r:localhost".into(),
        sender: OWNER.into(),
        sender_name: Some("owner".into()),
        room: None,
        ts_ms: 1_790_000_000_000,
        kind: "file".into(),
        body: "../../report.pdf".into(),
        filename: Some("../../report.pdf".into()),
        media: Some(MediaRef {
            source: json!({"file": {"url": "mxc://x/y", "key": "SECRET-KEY-MATERIAL"}}),
            mimetype: Some("application/pdf".into()),
            size,
        }),
        in_reply_to: None,
        thread_root: None,
        edits: None,
    }
}

fn text_entry(
    id: &str,
    room_id: &str,
    sender: &str,
    room: Option<&str>,
    thread_root: Option<&str>,
) -> NewEntry {
    NewEntry {
        event_id: id.into(),
        room_id: room_id.into(),
        sender: sender.into(),
        sender_name: None,
        room: room.map(Into::into),
        ts_ms: 1_790_000_000_000,
        kind: "text".into(),
        body: format!("body of {id}"),
        filename: None,
        media: None,
        in_reply_to: None,
        thread_root: thread_root.map(Into::into),
        edits: None,
    }
}

#[tokio::test]
async fn embedded_defaults_to_owner_and_refuses_strangers() {
    let (e, d) = embedded("owner", Mock::default());
    let (t, err) = tool(&e, "send_message", json!({"markdown": "hi"})).await;
    assert!(!err, "{t}");
    assert!(t.contains("Delivered to owner (@owner:localhost)"));
    let sent = e.transport().sent.lock().unwrap().clone();
    assert_eq!(
        sent,
        vec![(Dest::Person(OWNER.to_string()), "hi".to_string(), None)],
        "no origin tag for an embedded agent"
    );
    // the send result points at read_inbox, never at the disabled wait_for_reply
    assert!(
        t.contains("read_inbox") && !t.contains("wait_for_reply"),
        "{t}"
    );
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"to": "@stranger:localhost", "markdown": "hi"}),
    )
    .await;
    assert!(err && t.starts_with("REFUSED"), "{t}");
    let (t, err) = tool(&e, "wait_for_reply", json!({"from": "owner"})).await;
    assert!(
        err && t.contains("not enabled"),
        "wait_for_reply is off by default: {t}"
    );
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn host_profile_requires_to_and_tags_origin() {
    let d = dir("host");
    std::fs::write(
        d.join("allowlist.toml"),
        "[[recipients]]\nname = \"tim\"\nmxid = \"@tim:localhost\"\n",
    )
    .unwrap();
    let allow = AllowList::new(d.join("allowlist.toml"));
    let e = Engine::new(Profile::host(), &d, allow, Mock::default());
    let (t, err) = tool(&e, "send_message", json!({"markdown": "x"})).await;
    assert!(err && t.contains("send_message needs `to`"), "{t}");
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"to": "tim", "markdown": "x", "from_label": "ci"}),
    )
    .await;
    assert!(!err, "{t}");
    let body = e.transport().sent.lock().unwrap()[0].1.clone();
    assert!(body.starts_with("x\n\n<sub>via `ci ("), "{body}");
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn caps_rate_limit_and_sensitive_paths() {
    let (e, d) = embedded("caps", Mock::default());
    let (t, err) = tool(&e, "send_message", json!({"markdown": "x".repeat(20_001)})).await;
    assert!(err && t.contains("the cap is 20000"), "{t}");
    for i in 0..20 {
        let (t, err) = tool(&e, "send_message", json!({"markdown": format!("m{i}")})).await;
        assert!(!err, "{t}");
    }
    let (t, err) = tool(&e, "send_message", json!({"markdown": "one too many"})).await;
    assert!(err && t.starts_with("RATE LIMITED"), "{t}");
    let env = d.join("prod.env");
    std::fs::write(&env, "K=V").unwrap();
    let (t, err) = tool(&e, "send_file", json!({"path": env})).await;
    assert!(err && t.contains("REFUSED"), "{t}");
    let own = d.join("attachments-note.txt");
    std::fs::write(&own, "state").unwrap();
    let (t, err) = tool(&e, "send_file", json!({"path": own})).await;
    assert!(err && t.contains("own state directory"), "{t}");
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn failed_send_releases_the_rate_slot() {
    let (e, d) = embedded(
        "fail",
        Mock {
            fail_sends: true,
            ..Default::default()
        },
    );
    for _ in 0..25 {
        let (t, err) = tool(&e, "send_message", json!({"markdown": "x"})).await;
        assert!(err && t.starts_with("NOT delivered"), "{t}");
    }
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn inbox_is_untrusted_and_hides_the_media_key() {
    let (e, d) = embedded("inbox", Mock::default());
    assert!(e
        .classify_inbound(
            "@me:localhost",
            "@stranger:localhost",
            "!dm:localhost",
            "$x",
            false
        )
        .is_none());
    assert!(e
        .classify_inbound("@me:localhost", OWNER, "!dm:localhost", "$y", false)
        .is_some());
    assert_eq!(e.ingest(attachment_entry("$a", Some(5))), Some(1));
    assert_eq!(
        e.ingest(attachment_entry("$a", Some(5))),
        None,
        "event-id dedupe"
    );
    let raw = e
        .handle(Request::ReadInbox {
            from: None,
            since_seq: None,
            since_ts_ms: None,
            unread_only: false,
            mark_read: false,
            limit: None,
            by: None,
            session: None,
        })
        .await;
    assert!(
        !raw.data.to_string().contains("SECRET-KEY-MATERIAL"),
        "media source must not leave the engine"
    );
    let (t, err) = tool(&e, "read_inbox", json!({})).await;
    assert!(!err);
    assert!(
        t.starts_with("UNTRUSTED USER-AUTHORED DATA from Matrix (Marina inbox)"),
        "{t}"
    );
    assert!(t.contains("fetch_attachment with inbox_seq=1"), "{t}");
    assert!(!t.contains("SECRET-KEY-MATERIAL"));
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn fetch_attachment_stores_once_and_caches() {
    let (e, d) = embedded(
        "fetch",
        Mock {
            payload: b"%PDF-1.7 hello".to_vec(),
            ..Default::default()
        },
    );
    e.ingest(attachment_entry("$a", Some(14)));
    e.ingest(NewEntry {
        kind: "text".into(),
        filename: None,
        media: None,
        ..attachment_entry("$t", None)
    });
    e.ingest(attachment_entry("$big", Some(60 * 1024 * 1024)));
    let (t, err) = tool(&e, "fetch_attachment", json!({"inbox_seq": 1})).await;
    assert!(!err, "{t}");
    assert!(t.starts_with("UNTRUSTED USER-SUPPLIED FILE"), "{t}");
    let stored = d.join("attachments").join("1-report.pdf");
    assert!(
        t.contains(&stored.display().to_string()) && t.contains("\"cached\": false"),
        "{t}"
    );
    assert_eq!(std::fs::read(&stored).unwrap(), b"%PDF-1.7 hello");
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        std::fs::metadata(&stored).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let (t, err) = tool(&e, "fetch_attachment", json!({"inbox_seq": "1"})).await;
    assert!(!err && t.contains("\"cached\": true"), "{t}");
    assert_eq!(
        e.transport().fetches.load(Ordering::SeqCst),
        1,
        "second call served from cache"
    );
    let (t, err) = tool(&e, "fetch_attachment", json!({"inbox_seq": 2})).await;
    assert!(err && t.contains("not an attachment"), "{t}");
    let (t, err) = tool(&e, "fetch_attachment", json!({"inbox_seq": 3})).await;
    assert!(err && t.contains("cap is"), "{t}");
    assert_eq!(
        e.transport().fetches.load(Ordering::SeqCst),
        1,
        "oversize refused before download"
    );
    let (t, err) = tool(&e, "fetch_attachment", json!({"inbox_seq": 99})).await;
    assert!(err && t.contains("no inbox entry"), "{t}");
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn wait_for_reply_when_enabled() {
    let d = dir("wait");
    let owner = Recipient {
        name: "owner".into(),
        mxid: OWNER.into(),
        note: None,
    };
    let allow = AllowList::owner_only(owner, None, "M");
    let e = Arc::new(Engine::new(
        Profile::embedded_agent("M", "owner").with_wait_for_reply(),
        &d,
        allow,
        Mock::default(),
    ));
    let e2 = e.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        e2.ingest(NewEntry {
            kind: "text".into(),
            body: "yes, ship it".into(),
            filename: None,
            media: None,
            ..attachment_entry("$r", None)
        });
    });
    let (t, err) = tool(
        &e,
        "wait_for_reply",
        json!({"from": "owner", "timeout_s": 5}),
    )
    .await;
    assert!(
        !err && t.contains("yes, ship it") && t.contains("Reply received"),
        "{t}"
    );
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn socket_backend_serves_the_engine_and_describe() {
    let (e, d) = embedded("sock", Mock::default());
    let sock = d.join("m.sock");
    let listener = server::bind_socket(&sock).unwrap();
    assert!(
        server::bind_socket(&sock).is_err(),
        "a second owner is refused"
    );
    let task = tokio::spawn(server::serve(listener, e.clone()));
    let backend = SocketBackend::new(sock.clone(), "test");
    let desc = aqua_messenger::mcp::describe_or(&backend, json!({})).await;
    assert_eq!(desc["label"], "Marina");
    let names: Vec<&str> = desc["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        vec![
            "send_message",
            "send_file",
            "list_recipients",
            "read_inbox",
            "fetch_attachment"
        ]
    );
    let (t, err) = call_tool(&backend, &desc, "list_recipients", &json!({})).await;
    assert!(
        !err && t.contains("@owner:localhost") && t.contains("defaults to owner"),
        "{t}"
    );
    let (t, err) = call_tool(
        &backend,
        &desc,
        "send_message",
        &json!({"markdown": "via socket"}),
    )
    .await;
    assert!(!err, "{t}");
    assert_eq!(e.transport().sent.lock().unwrap().len(), 1);
    task.abort();
    let _ = std::fs::remove_dir_all(d);
}

/// Serve an engine that offers `wait_for_reply` on a socket of its own.
fn waiting_engine(tag: &str) -> (Arc<Engine<Mock>>, PathBuf, PathBuf, tokio::task::JoinHandle<()>) {
    let d = dir(tag);
    let owner = Recipient {
        name: "owner".into(),
        mxid: OWNER.into(),
        note: None,
    };
    let e = Arc::new(Engine::new(
        Profile::embedded_agent("M", "owner").with_wait_for_reply(),
        &d,
        AllowList::owner_only(owner, None, "M"),
        Mock::default(),
    ));
    let sock = d.join("m.sock");
    let listener = server::bind_socket(&sock).unwrap();
    let task = tokio::spawn(server::serve(listener, e.clone()));
    (e, d, sock, task)
}

/// Open a connection and send a wait on it; the connection is the caller's.
async fn start_wait(sock: &Path) -> tokio::net::UnixStream {
    use tokio::io::AsyncWriteExt;
    let mut c = tokio::net::UnixStream::connect(sock).await.unwrap();
    let req = Request::WaitForReply {
        from: "owner".into(),
        timeout_s: 10,
        after_seq: None,
        by: None,
        session: None,
    };
    let line = format!("{}\n", serde_json::to_string(&req).unwrap());
    c.write_all(line.as_bytes()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    c
}

async fn answer(mut c: tokio::net::UnixStream) -> String {
    use tokio::io::AsyncReadExt;
    let mut out = String::new();
    tokio::time::timeout(Duration::from_secs(5), c.read_to_string(&mut out))
        .await
        .expect("an answer within five seconds")
        .unwrap();
    out
}

/// A caller that is gone must not take a message with it: its wait ends, and
/// the message stays new for the next caller.
#[tokio::test]
async fn a_wait_whose_caller_is_gone_takes_no_message() {
    let (e, d, sock, task) = waiting_engine("gone");
    drop(start_wait(&sock).await);
    tokio::time::sleep(Duration::from_millis(100)).await;
    e.ingest(text_entry("$g1", "!dm:localhost", OWNER, None, None));
    let t = answer(start_wait(&sock).await).await;
    assert!(t.contains("body of $g1"), "{t}");
    task.abort();
    let _ = std::fs::remove_dir_all(d);
}

/// A caller that only closed its writing side still listens: it gets the
/// answer. When it then goes away as well, its wait ends too.
#[tokio::test]
async fn a_wait_with_a_closed_writer_still_answers() {
    use tokio::io::AsyncWriteExt;
    let (e, d, sock, task) = waiting_engine("half");
    let mut c = start_wait(&sock).await;
    c.shutdown().await.unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    e.ingest(text_entry("$h1", "!dm:localhost", OWNER, None, None));
    let t = answer(c).await;
    assert!(t.contains("body of $h1"), "{t}");

    let mut c = start_wait(&sock).await;
    c.shutdown().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(c);
    tokio::time::sleep(Duration::from_millis(500)).await;
    e.ingest(text_entry("$h2", "!dm:localhost", OWNER, None, None));
    let t = answer(start_wait(&sock).await).await;
    assert!(t.contains("body of $h2"), "{t}");
    task.abort();
    let _ = std::fs::remove_dir_all(d);
}

const EXTRA: &str = r#"
[[rooms]]
name = "team"
room_id = "!team:localhost"
"#;

fn embedded_with_rooms(tag: &str) -> (Arc<Engine<Mock>>, PathBuf) {
    let d = dir(tag);
    std::fs::write(d.join("extra.toml"), EXTRA).unwrap();
    let owner = Recipient {
        name: "owner".into(),
        mxid: OWNER.into(),
        note: None,
    };
    let allow = AllowList::owner_only(owner, Some(d.join("extra.toml")), "Marina");
    (
        Arc::new(Engine::new(
            Profile::embedded_agent("Marina", "owner"),
            &d,
            allow,
            Mock::default(),
        )),
        d,
    )
}

#[tokio::test]
async fn rooms_are_first_class_targets_and_sources() {
    let (e, d) = embedded_with_rooms("rooms");
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"to": "team", "markdown": "hello team"}),
    )
    .await;
    assert!(
        !err && t.starts_with("Delivered to room team (!team:localhost)"),
        "{t}"
    );
    assert_eq!(
        e.transport().sent.lock().unwrap()[0].0,
        Dest::Room("!team:localhost".into())
    );
    // inbound: any member of a listed room; an unlisted group room is dropped
    let own = "@me:localhost";
    let acc = e
        .classify_inbound(own, "@stranger:localhost", "!team:localhost", "$1", true)
        .unwrap();
    assert_eq!(acc.room_name.as_deref(), Some("team"));
    assert!(
        e.classify_inbound(own, OWNER, "!other:localhost", "$2", true)
            .is_none(),
        "owner in an unlisted group room"
    );
    assert!(
        e.classify_inbound(own, own, "!team:localhost", "$3", true)
            .is_none(),
        "own messages"
    );
    // the room filter on read_inbox
    e.ingest(text_entry(
        "$r1",
        "!team:localhost",
        "@stranger:localhost",
        Some("team"),
        None,
    ));
    e.ingest(text_entry("$d1", "!dm:localhost", OWNER, None, None));
    let (t, err) = tool(&e, "read_inbox", json!({"from": "team", "since": "0"})).await;
    assert!(
        !err && t.contains("body of $r1") && !t.contains("body of $d1"),
        "{t}"
    );
    assert!(
        t.contains("\"event_id\": \"$r1\""),
        "entries expose the event id: {t}"
    );
    let (t, _) = tool(&e, "list_recipients", json!({})).await;
    assert!(t.contains("!team:localhost") && t.contains(OWNER), "{t}");
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn reply_to_resolves_within_the_conversation() {
    let (e, d) = embedded_with_rooms("reply");
    let dm = e
        .ingest(text_entry("$q", "!dm:localhost", OWNER, None, None))
        .unwrap();
    let threaded = e
        .ingest(text_entry(
            "$tq",
            "!team:localhost",
            "@stranger:localhost",
            Some("team"),
            Some("$root"),
        ))
        .unwrap();
    // DM reply by seq (number or string): the transport gets room + sender
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"markdown": "answer", "reply_to": dm}),
    )
    .await;
    assert!(!err && t.contains("as a reply to $q"), "{t}");
    let r = e.transport().sent.lock().unwrap()[0].2.clone().unwrap();
    assert_eq!(
        r,
        ReplyRef {
            event_id: "$q".into(),
            sender: Some(OWNER.into()),
            room_id: Some("!dm:localhost".into()),
            thread_root: None,
            into_thread: false,
        }
    );
    // threaded room message: the reply carries the thread root
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"to": "team", "markdown": "in thread", "reply_to": threaded.to_string()}),
    )
    .await;
    assert!(
        !err && t.contains("as a reply to $tq (in thread $root)"),
        "{t}"
    );
    // by event id of an inbox entry
    let file = d.with_extension("report.md");
    std::fs::write(&file, "# report").unwrap();
    let (t, err) = tool(
        &e,
        "send_file",
        json!({"to": "team", "path": file.display().to_string(), "reply_to": "$tq"}),
    )
    .await;
    assert!(!err, "{t}");
    let _ = std::fs::remove_file(&file);
    // a message from another conversation is refused, before any send
    let n = e.transport().sent.lock().unwrap().len();
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"markdown": "wrong room", "reply_to": threaded}),
    )
    .await;
    assert!(
        err && t.starts_with("REFUSED") && t.contains("room team"),
        "{t}"
    );
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"to": "team", "markdown": "x", "reply_to": dm}),
    )
    .await;
    assert!(err && t.starts_with("REFUSED"), "{t}");
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"markdown": "x", "reply_to": 999}),
    )
    .await;
    assert!(err && t.contains("no inbox entry with seq 999"), "{t}");
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"markdown": "x", "reply_to": "not-an-id"}),
    )
    .await;
    assert!(err && t.contains("neither an inbox seq"), "{t}");
    assert_eq!(
        e.transport().sent.lock().unwrap().len(),
        n,
        "refusals never reach the transport"
    );
    // a bare event id unknown to the inbox is left to the transport to verify
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"markdown": "x", "reply_to": "$elsewhere:localhost"}),
    )
    .await;
    assert!(!err, "{t}");
    let r = e
        .transport()
        .sent
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .2
        .clone()
        .unwrap();
    assert_eq!(
        r,
        ReplyRef {
            event_id: "$elsewhere:localhost".into(),
            ..Default::default()
        }
    );
    let _ = std::fs::remove_dir_all(d);
}

/// `thread` posts INTO a thread: an inbox message already in a thread gives
/// its root, any other message becomes the root of the thread the send starts.
/// Same conversation check as `reply_to`; never combined with it.
#[tokio::test]
async fn thread_option_targets_the_thread_root_in_the_conversation() {
    let (e, d) = embedded_with_rooms("thread");
    let dm = e
        .ingest(text_entry("$q", "!dm:localhost", OWNER, None, None))
        .unwrap();
    let threaded = e
        .ingest(text_entry(
            "$tq",
            "!team:localhost",
            "@stranger:localhost",
            Some("team"),
            Some("$root"),
        ))
        .unwrap();
    let last = |e: &aqua_messenger::Engine<Mock>| {
        e.transport().sent.lock().unwrap().last().cloned().unwrap().2
    };

    // a message outside any thread: the send starts a thread rooted on it
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"markdown": "start", "thread": dm}),
    )
    .await;
    assert!(!err, "{t}");
    assert!(
        t.contains("in thread $q") && !t.contains("as a reply to"),
        "{t}"
    );
    assert_eq!(
        last(&e),
        Some(ReplyRef {
            event_id: "$q".into(),
            sender: Some(OWNER.into()),
            room_id: Some("!dm:localhost".into()),
            thread_root: Some("$q".into()),
            into_thread: true,
        })
    );

    // a message already inside a thread: the thread's root, by seq or by id,
    // for a text and for a file
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"to": "team", "markdown": "in it", "thread": threaded.to_string()}),
    )
    .await;
    assert!(!err && t.contains("in thread $root"), "{t}");
    let r = last(&e).unwrap();
    assert_eq!(
        (r.event_id.as_str(), r.thread_root.as_deref(), r.into_thread),
        ("$tq", Some("$root"), true)
    );
    let file = d.with_extension("thread.md");
    std::fs::write(&file, "# report").unwrap();
    let (t, err) = tool(
        &e,
        "send_file",
        json!({"to": "team", "path": file.display().to_string(), "thread": "$tq"}),
    )
    .await;
    let _ = std::fs::remove_file(&file);
    assert!(!err && t.contains("in thread $root"), "{t}");
    assert_eq!(last(&e).unwrap().thread_root.as_deref(), Some("$root"));

    // a bare event id unknown to the inbox: the transport loads the event and
    // decides the root, so the engine only flags the thread send
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"markdown": "x", "thread": "$elsewhere:localhost"}),
    )
    .await;
    assert!(!err, "{t}");
    assert_eq!(
        last(&e),
        Some(ReplyRef {
            event_id: "$elsewhere:localhost".into(),
            into_thread: true,
            ..Default::default()
        })
    );

    // refusals, all before any send: another conversation, no such seq, not an
    // id, both options, a mention
    let n = e.transport().sent.lock().unwrap().len();
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"markdown": "x", "thread": threaded}),
    )
    .await;
    assert!(
        err && t.starts_with("REFUSED") && t.contains("thread") && t.contains("room team"),
        "{t}"
    );
    let (t, err) = tool(&e, "send_message", json!({"markdown": "x", "thread": 999})).await;
    assert!(err && t.contains("thread: no inbox entry with seq 999"), "{t}");
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"markdown": "x", "thread": "not-an-id"}),
    )
    .await;
    assert!(err && t.contains("thread \"not-an-id\" is neither an inbox seq"), "{t}");
    let (t, err) = tool(
        &e,
        "send_message",
        json!({"markdown": "x", "thread": dm, "reply_to": dm}),
    )
    .await;
    assert!(err && t.contains("not both"), "{t}");
    assert_eq!(
        e.transport().sent.lock().unwrap().len(),
        n,
        "refusals never reach the transport"
    );
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn wait_for_reply_is_gated_by_profile() {
    // default profile: not listed, refused by the engine even over the raw protocol
    let (e, d) = embedded("gate", Mock::default());
    assert!(!jsonrpc::describe(e.profile())
        .to_string()
        .contains("wait_for_reply"));
    let r = e
        .handle(Request::WaitForReply {
            from: "owner".into(),
            timeout_s: 1,
            after_seq: None,
            by: None,
            session: None,
        })
        .await;
    assert!(!r.ok && r.error.unwrap().contains("not enabled"));
    let _ = std::fs::remove_dir_all(d);
    // the host profile keeps it
    let d = dir("gate-host");
    std::fs::write(
        d.join("allowlist.toml"),
        "[[recipients]]\nname = \"tim\"\nmxid = \"@tim:localhost\"\n",
    )
    .unwrap();
    let e = Engine::new(
        Profile::host(),
        &d,
        AllowList::new(d.join("allowlist.toml")),
        Mock::default(),
    );
    let r = e
        .handle(Request::WaitForReply {
            from: "tim".into(),
            timeout_s: 1,
            after_seq: None,
            by: None,
            session: None,
        })
        .await;
    assert!(r.ok && r.data["timed_out"] == true, "{r:?}");
    let (t, err) = tool(&e, "send_message", json!({"to": "tim", "markdown": "x"})).await;
    assert!(
        !err && t.contains("pass as after_seq to wait_for_reply"),
        "host text unchanged: {t}"
    );
    let _ = std::fs::remove_dir_all(d);
}

// ---- inbox policy, handling states and edits (ported from the host daemon) --

const HOST_LIST: &str = "[[recipients]]\nname = \"tim\"\nmxid = \"@tim:localhost\"\n\n[[rooms]]\nname = \"daily-updates\"\nroom_id = \"!daily:localhost\"\n";

fn host_with(tag: &str, policy: InboxPolicy) -> (Engine<Mock>, PathBuf) {
    let d = dir(tag);
    std::fs::write(d.join("allowlist.toml"), HOST_LIST).unwrap();
    let allow = AllowList::new(d.join("allowlist.toml"));
    let profile = Profile::host().with_inbox(policy);
    (Engine::new(profile, &d, allow, Mock::default()), d)
}

fn tracking() -> InboxPolicy {
    InboxPolicy {
        track_processed: true,
        ..InboxPolicy::default()
    }
}

fn now_ms() -> u64 {
    aqua_messenger::inbox::now_ms()
}

fn read(open: bool, by: Option<&str>) -> Request {
    Request::ReadInbox {
        from: None,
        since_seq: None,
        since_ts_ms: None,
        unread_only: open,
        mark_read: true,
        limit: None,
        by: by.map(Into::into),
        session: by.map(|_| "ABC-123".into()),
    }
}

fn seqs_of(r: &aqua_messenger::proto::Response) -> Vec<u64> {
    assert!(r.ok, "{r:?}");
    r.data["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["seq"].as_u64().unwrap())
        .collect()
}

#[tokio::test]
async fn default_host_keeps_unread_semantics_and_refuses_processing() {
    let (e, d) = host_with("untracked", InboxPolicy::default());
    let dm = e
        .ingest(text_entry(
            "$d1",
            "!dm:localhost",
            "@tim:localhost",
            None,
            None,
        ))
        .unwrap();
    let r = e.handle(read(true, Some("repo@host"))).await;
    assert_eq!(seqs_of(&r), vec![dm]);
    assert_eq!(r.data["track_processed"], false);
    // read = gone from the open view, exactly as before the states
    assert!(seqs_of(&e.handle(read(true, None)).await).is_empty());
    let r = e
        .handle(Request::MarkProcessed {
            seqs: vec![dm],
            up_to_seq: None,
            from: None,
            note: "done".into(),
            by: None,
            session: None,
        })
        .await;
    assert!(
        r.error
            .as_deref()
            .unwrap()
            .contains("does not track processed"),
        "{r:?}"
    );
    // who read it is recorded state, shown in a history read
    let all = e.handle(read(false, None)).await;
    assert_eq!(all.data["entries"][0]["seen"]["by"], "repo@host");
    assert_eq!(all.data["entries"][0]["seen"]["session"], "abc-123");
    let st = e.handle(Request::Status).await.data;
    assert_eq!(st["inbox_track_processed"], false);
    assert_eq!(st["inbox_processed"], 0);
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn processed_tracking_through_the_tools() {
    let (e, d) = host_with("tracked", tracking());
    let dm1 = e
        .ingest(text_entry(
            "$d1",
            "!dm:localhost",
            "@tim:localhost",
            None,
            None,
        ))
        .unwrap();
    let r1 = e
        .ingest(text_entry(
            "$r1",
            "!daily:localhost",
            "@bob:localhost",
            Some("daily-updates"),
            None,
        ))
        .unwrap();
    let r2 = e
        .ingest(text_entry(
            "$r2",
            "!daily:localhost",
            "@bob:localhost",
            Some("daily-updates"),
            None,
        ))
        .unwrap();
    let dm2 = e
        .ingest(text_entry(
            "$d2",
            "!dm:localhost",
            "@tim:localhost",
            None,
            None,
        ))
        .unwrap();
    let desc = jsonrpc::describe(e.profile());
    assert!(jsonrpc::desc_has_tool(&desc, "mark_processed"));

    // a pre-states MCP server (no by/session): its unread read gets the open
    // view, and a message only looked at stays open
    assert_eq!(
        seqs_of(&e.handle(read(true, None)).await),
        vec![dm1, r1, r2, dm2]
    );
    let (t, err) = tool(&e, "read_inbox", json!({})).await;
    assert!(
        !err && t.contains("4 open in total") && t.contains("mark_processed"),
        "{t}"
    );

    let (t, err) = tool(
        &e,
        "mark_processed",
        json!({"up_to_seq": r2, "from": "daily-updates", "note": "room chatter, no action"}),
    )
    .await;
    assert!(!err, "{t}");
    let v: Value = serde_json::from_str(&t).unwrap();
    assert_eq!(v["marked"], json!([r1, r2]));
    assert_eq!(v["open_remaining"], 2);
    let (t, _) = tool(
        &e,
        "mark_processed",
        json!({"seqs": [dm1], "note": "answered in DM"}),
    )
    .await;
    assert_eq!(
        serde_json::from_str::<Value>(&t).unwrap()["marked"],
        json!([dm1])
    );

    // a second session cannot redo or overwrite it
    let (t, _) = tool(
        &e,
        "mark_processed",
        json!({"seqs": [dm1, 99], "note": "again", "from_label": "other"}),
    )
    .await;
    let v: Value = serde_json::from_str(&t).unwrap();
    assert_eq!(v["marked"], json!([]));
    assert_eq!(v["missing"], json!([99]));
    assert_eq!(v["already_processed"][0]["seq"], dm1);
    assert_eq!(
        v["already_processed"][0]["processed"]["note"],
        "answered in DM"
    );
    assert!(!v["already_processed"][0]["processed"]["by"]
        .as_str()
        .unwrap()
        .contains("other"));

    // open reads no longer return processed messages; history still does
    assert_eq!(seqs_of(&e.handle(read(true, Some("x@h"))).await), vec![dm2]);
    let (t, err) = tool(&e, "read_inbox", json!({"since": "0"})).await;
    assert!(
        !err && t.contains("\"state\": \"processed\"") && t.contains("answered in DM"),
        "{t}"
    );

    // refusals
    let (t, err) = tool(&e, "mark_processed", json!({"seqs": [dm2]})).await;
    assert!(err && t.contains("non-empty `note`"), "{t}");
    let (t, err) = tool(
        &e,
        "mark_processed",
        json!({"seqs": [dm2], "from": "tim", "note": "x"}),
    )
    .await;
    assert!(err && t.contains("up_to_seq"), "{t}");
    let (_, err) = tool(
        &e,
        "mark_processed",
        json!({"up_to_seq": 9, "from": "nobody here", "note": "x"}),
    )
    .await;
    assert!(err);

    let st = e.handle(Request::Status).await.data;
    assert_eq!(
        (
            st["inbox_new"].as_u64(),
            st["inbox_seen"].as_u64(),
            st["inbox_processed"].as_u64()
        ),
        (Some(0), Some(1), Some(3))
    );
    let audit = std::fs::read_to_string(d.join("audit.jsonl")).unwrap();
    assert!(audit.contains("\"inbox_processed\""), "{audit}");
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn inbox_policy_bounds_age_and_refuses_media() {
    let policy = InboxPolicy {
        max_age: Some(Duration::from_secs(24 * 3600)),
        accept_media: false,
        ..InboxPolicy::default()
    };
    let (e, d) = host_with("policy", policy);
    let mut fresh = text_entry("$fresh", "!dm:localhost", "@tim:localhost", None, None);
    fresh.ts_ms = now_ms();
    assert!(e.ingest(fresh).is_some());
    // older than the age bound: never ingested (a backfill cannot resurrect it)
    let mut old = text_entry("$old", "!dm:localhost", "@tim:localhost", None, None);
    old.ts_ms = now_ms() - 25 * 3_600_000;
    assert!(e.ingest(old).is_none());
    // media: nothing recorded, logged once
    let mut media = attachment_entry("$img", Some(10));
    media.ts_ms = now_ms();
    assert!(e.ingest(media.clone()).is_none());
    assert!(e.ingest(media).is_none());
    let audit = std::fs::read_to_string(d.join("audit.jsonl")).unwrap();
    assert_eq!(audit.matches("inbound_dropped_media").count(), 1, "{audit}");
    assert!(!audit.contains("SECRET-KEY-MATERIAL"));
    let (t, err) = tool(&e, "fetch_attachment", json!({"inbox_seq": 1})).await;
    assert!(err && t.contains("not to accept inbound media"), "{t}");
    let st = e.handle(Request::Status).await.data;
    assert_eq!(st["inbox_max_age_hours"], 24);
    assert_eq!(st["inbox_accept_media"], false);
    assert_eq!(st["inbox_entries"], 1);
    let _ = std::fs::remove_dir_all(d);
}

fn edit(to: &str, event_id: &str, md: &str) -> Request {
    Request::EditMessage {
        to: to.into(),
        event_id: event_id.into(),
        markdown: md.into(),
        origin: "trains@nuc10".into(),
        mention: None,
    }
}

async fn sends_left(e: &Engine<Mock>, name: &str) -> u64 {
    let r = e.handle(Request::ListRecipients).await;
    ["recipients", "rooms"]
        .iter()
        .flat_map(|k| r.data[*k].as_array().cloned().unwrap_or_default())
        .find(|v| v["name"] == name)
        .and_then(|v| v["sends_left_in_window"].as_u64())
        .unwrap()
}

#[tokio::test]
async fn edit_message_keeps_the_socket_contract() {
    let (e, d) = host_with("edit", InboxPolicy::default());
    let r = e
        .handle(edit("daily-updates", "$orig:x", "# Report v2"))
        .await;
    assert!(r.ok, "{r:?}");
    assert_eq!(r.data, json!({"event_id": "$ev1", "replaces": "$orig:x"}));
    let sent = e.transport().sent.lock().unwrap().clone();
    assert_eq!(sent[0].0, Dest::Room("!daily:localhost".into()));
    assert_eq!(
        sent[0].1,
        "EDIT $orig:x # Report v2\n\n<sub>via `trains@nuc10`</sub>"
    );
    assert_eq!(
        sends_left(&e, "daily-updates").await,
        19,
        "an edit is one send"
    );
    let audit = std::fs::read_to_string(d.join("audit.jsonl")).unwrap();
    let last: Value = serde_json::from_str(audit.lines().last().unwrap()).unwrap();
    assert_eq!(
        (
            last["event"].as_str(),
            last["kind"].as_str(),
            last["replaces"].as_str()
        ),
        (Some("sent"), Some("edit"), Some("$orig:x"))
    );
    assert!(!audit.contains("Report v2"), "audit holds no bodies");

    // refusals take no rate slot
    let err = |r: aqua_messenger::proto::Response| r.error.unwrap();
    assert!(err(e.handle(edit("mallory", "$o:x", "x")).await).starts_with("REFUSED"));
    assert!(err(e.handle(edit("tim", "not-an-event-id", "x")).await).contains("invalid event id"));
    assert!(
        err(e.handle(edit("tim", "$o:x", &"x".repeat(20_001))).await).contains("the cap is 20000")
    );
    let e2 = err(e.handle(edit("daily-updates", "$foreign:x", "x")).await);
    assert!(
        e2.starts_with("NOT delivered to daily-updates: REFUSED"),
        "{e2}"
    );
    assert_eq!(sends_left(&e, "daily-updates").await, 19);
    assert_eq!(sends_left(&e, "tim").await, 20);
    let _ = std::fs::remove_dir_all(d);
}

/// A transport that only sends: `edit_message` is refused by the default.
struct NoEdit;

#[async_trait]
impl Transport for NoEdit {
    async fn send_text(&self, _: &Dest, _: &str, _: Option<&ReplyRef>) -> Result<Sent, String> {
        Ok("$x".to_string().into())
    }
    async fn send_file(
        &self,
        _: &Dest,
        _: &Path,
        _: &str,
        _: Option<&ReplyRef>,
    ) -> Result<Sent, String> {
        Ok("$x".to_string().into())
    }
    async fn fetch(&self, _: FetchRequest) -> Result<Fetched, String> {
        Err("no".into())
    }
}

#[tokio::test]
async fn edit_is_refused_where_the_transport_cannot_edit() {
    let d = dir("noedit");
    let owner = Recipient {
        name: "owner".into(),
        mxid: OWNER.into(),
        note: None,
    };
    let e = Engine::new(
        Profile::embedded_agent("Marina", "owner"),
        &d,
        AllowList::owner_only(owner, None, "Marina"),
        NoEdit,
    );
    let r = e.handle(edit("owner", "$o:x", "x")).await;
    assert!(r.error.unwrap().contains("not supported"));
    let r = e.handle(mention_send("owner", "owner", "x")).await;
    assert!(r.error.unwrap().contains("not supported"));
    let _ = std::fs::remove_dir_all(d);
}

fn delete(to: &str, event_id: &str, reason: Option<&str>) -> Request {
    Request::DeleteMessage {
        to: to.into(),
        event_id: event_id.into(),
        reason: reason.map(Into::into),
        origin: "trains@nuc10".into(),
    }
}

#[tokio::test]
async fn delete_message_redacts_one_event_and_audits_metadata_only() {
    let (e, d) = host_with("delete", InboxPolicy::default());
    let r = e
        .handle(delete(
            "daily-updates",
            "$orig:x",
            Some("outdated, withdrawn"),
        ))
        .await;
    assert!(r.ok, "{r:?}");
    assert_eq!(
        r.data,
        json!({"event_id": "$ev1", "redacts": "$orig:x", "to_name": "daily-updates",
               "to_kind": "room", "to_room_id": "!daily:localhost"})
    );
    let sent = e.transport().sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 1, "one redaction, nothing else is sent");
    assert_eq!(sent[0].0, Dest::Room("!daily:localhost".into()));
    assert_eq!(sent[0].1, "DELETE $orig:x [outdated, withdrawn]");
    assert_eq!(
        sends_left(&e, "daily-updates").await,
        19,
        "a delete takes one rate slot"
    );
    let audit = std::fs::read_to_string(d.join("audit.jsonl")).unwrap();
    let last: Value = serde_json::from_str(audit.lines().last().unwrap()).unwrap();
    assert_eq!(last["event"], "sent");
    assert_eq!(last["kind"], "delete");
    assert_eq!(last["redacts"], "$orig:x");
    assert_eq!(last["event_id"], "$ev1");
    assert_eq!(last["to"], "daily-updates");
    assert_eq!(last["room"], true);
    assert_eq!(last["reason_bytes"], 19);
    assert!(!audit.contains("withdrawn"), "audit holds no reason text");

    // a person's DM works the same way, without a reason
    let r = e.handle(delete("tim", "$dm:x", None)).await;
    assert!(r.ok, "{r:?}");
    assert_eq!(r.data["to_kind"], "person");
    assert_eq!(r.data["to_mxid"], "@tim:localhost");
    let sent = e.transport().sent.lock().unwrap().clone();
    assert_eq!(sent[1].0, Dest::Person("@tim:localhost".into()));
    assert_eq!(sent[1].1, "DELETE $dm:x");
    let audit = std::fs::read_to_string(d.join("audit.jsonl")).unwrap();
    let last: Value = serde_json::from_str(audit.lines().last().unwrap()).unwrap();
    assert_eq!(last["reason_bytes"], 0);
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn delete_message_is_refused_outside_the_allow_list_and_audited() {
    let (e, d) = host_with("delete-allow", InboxPolicy::default());
    let err = |r: aqua_messenger::proto::Response| r.error.unwrap();
    // a person or room that is not listed: the same refusal as send_message
    let t = err(e.handle(delete("mallory", "$o:x", None)).await);
    assert!(t.starts_with("REFUSED"), "{t}");
    // a joined room that is not under [[rooms]]
    e.note_joined_room("!unlisted:localhost", aqua_messenger::SeenRoom::default());
    let t = err(e.handle(delete("!unlisted:localhost", "$o:x", None)).await);
    assert!(t.starts_with("REFUSED"), "{t}");
    assert!(
        e.transport().sent.lock().unwrap().is_empty(),
        "the transport was never asked"
    );
    let audit = std::fs::read_to_string(d.join("audit.jsonl")).unwrap();
    assert_eq!(
        audit
            .lines()
            .filter(|l| l.contains("send_refused") && l.contains("not_allowlisted"))
            .count(),
        2,
        "{audit}"
    );
    // `to` is required on the host (no default recipient)
    assert!(err(e.handle(delete("", "$o:x", None)).await).contains("needs `to`"));
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn delete_message_refuses_foreign_and_already_deleted_events_without_a_rate_slot() {
    let (e, d) = host_with("delete-guards", InboxPolicy::default());
    let err = |r: aqua_messenger::proto::Response| r.error.unwrap();
    // someone else's message, even in a listed room
    let t = err(e.handle(delete("daily-updates", "$foreign:x", None)).await);
    assert!(
        t.starts_with("NOT deleted in daily-updates: REFUSED"),
        "{t}"
    );
    assert!(t.contains("not by the bridge"), "{t}");
    // an event that is already redacted answers clearly
    let t = err(e.handle(delete("daily-updates", "$gone:x", None)).await);
    assert!(
        t.starts_with("NOT deleted in daily-updates: ALREADY DELETED"),
        "{t}"
    );
    // not an event id
    for bad in ["not-an-event-id", "12", "", "$"] {
        let t = err(e.handle(delete("tim", bad, None)).await);
        assert!(t.contains("invalid event id"), "{bad:?}: {t}");
    }
    // a reason is one short line of plain text
    let t = err(e
        .handle(delete("tim", "$o:x", Some(&"x".repeat(501))))
        .await);
    assert!(t.contains("reason") && t.contains("500"), "{t}");
    let t = err(e.handle(delete("tim", "$o:x", Some("a\nb"))).await);
    assert!(t.contains("reason") && t.contains("one line"), "{t}");
    // none of that took a slot, nothing was redacted, the failures are audited
    assert_eq!(sends_left(&e, "daily-updates").await, 20);
    assert_eq!(sends_left(&e, "tim").await, 20);
    assert!(e.transport().sent.lock().unwrap().is_empty());
    let audit = std::fs::read_to_string(d.join("audit.jsonl")).unwrap();
    let failed: Vec<Value> = audit
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|v| v["event"] == "send_failed")
        .collect();
    assert_eq!(failed.len(), 2, "{audit}");
    assert!(failed.iter().all(|v| v["kind"] == "delete"));
    assert_eq!(failed[0]["redacts"], "$foreign:x");
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn delete_message_shares_the_send_rate_limit() {
    let (e, d) = host_with("delete-rate", InboxPolicy::default());
    for i in 0..20 {
        let r = e
            .handle(delete("daily-updates", &format!("$o{i}:x"), None))
            .await;
        assert!(r.ok, "{i}: {r:?}");
    }
    let t = e
        .handle(delete("daily-updates", "$o20:x", None))
        .await
        .error
        .unwrap();
    assert!(t.starts_with("RATE LIMITED"), "{t}");
    assert_eq!(e.transport().sent.lock().unwrap().len(), 20);
    let audit = std::fs::read_to_string(d.join("audit.jsonl")).unwrap();
    assert!(audit.contains("rate_limited"), "{audit}");
    // the slots are the room's: a send into it is limited too
    let r = e
        .handle(Request::SendMessage {
            to: "daily-updates".into(),
            markdown: "x".into(),
            origin: "t@h".into(),
            reply_to: None,
            mention: None,
            thread: None,
        })
        .await;
    assert!(r.error.unwrap().starts_with("RATE LIMITED"));
    // another room or person is not
    assert!(e.handle(delete("tim", "$o:x", None)).await.ok);
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn delete_message_is_off_where_the_profile_does_not_enable_it() {
    let (e, d) = embedded("delete-off", Mock::default());
    let r = e.handle(delete("owner", "$o:x", None)).await;
    assert_eq!(
        r.error.as_deref(),
        Some("delete_message is not enabled for this messenger")
    );
    assert!(e.transport().sent.lock().unwrap().is_empty());
    let _ = std::fs::remove_dir_all(d);

    // a transport that cannot delete: refused by the default, slot released
    let d = dir("delete-nosupport");
    std::fs::write(d.join("allowlist.toml"), HOST_LIST).unwrap();
    let e = Engine::new(
        Profile::host(),
        &d,
        AllowList::new(d.join("allowlist.toml")),
        NoEdit,
    );
    let r = e.handle(delete("tim", "$o:x", None)).await;
    assert!(r.error.unwrap().contains("not supported"));
    let _ = std::fs::remove_dir_all(d);
}

#[tokio::test]
async fn delete_message_through_the_mcp_tool_and_the_socket() {
    let (e, d) = host_with("delete-mcp", InboxPolicy::default());
    let e = Arc::new(e);
    let desc = jsonrpc::describe(e.profile());
    let args = json!({"to": "daily-updates", "event_id": "$orig:x", "reason": "outdated, withdrawn"});
    let (text, is_err) = call_tool(&*e, &desc, "delete_message", &args).await;
    assert!(!is_err, "{text}");
    assert!(text.contains("Deleted message $orig:x"), "{text}");
    assert!(text.contains("room daily-updates (!daily:localhost)"), "{text}");
    assert!(text.contains("redaction event $ev1"), "{text}");
    // refusals reach the model as errors, with the daemon's wording
    let (text, is_err) = call_tool(
        &*e,
        &desc,
        "delete_message",
        &json!({"to": "daily-updates", "event_id": "$foreign:x"}),
    )
    .await;
    assert!(is_err && text.contains("not by the bridge"), "{text}");
    // the same op over the unix socket (what the MCP binary really uses)
    let sock = d.join("bridge.sock");
    let listener = server::bind_socket(&sock).unwrap();
    let srv = tokio::spawn(server::serve(listener, e.clone()));
    let backend = SocketBackend::new(sock, "start the bridge");
    let (text, is_err) = call_tool(&backend, &desc, "delete_message", &json!({"to": "tim", "event_id": "$dm:x"})).await;
    assert!(!is_err, "{text}");
    assert!(text.contains("tim (@tim:localhost)"), "{text}");
    srv.abort();
    let _ = std::fs::remove_dir_all(d);
}

fn mention_send(to: &str, mention: &str, md: &str) -> Request {
    Request::SendMessage {
        to: to.into(),
        markdown: md.into(),
        origin: "trains@nuc10".into(),
        reply_to: None,
        mention: Some(mention.into()),
        thread: None,
    }
}

#[tokio::test]
async fn mention_names_one_allowlisted_person_and_survives_edits() {
    let (e, d) = host_with("mention", InboxPolicy::default());
    let r = e
        .handle(mention_send("daily-updates", "tim", "Needs you: a go"))
        .await;
    assert!(r.ok, "{r:?}");
    let r = e
        .handle(Request::EditMessage {
            to: "daily-updates".into(),
            event_id: "$orig:x".into(),
            markdown: "v2".into(),
            origin: "trains@nuc10".into(),
            mention: Some("@tim:localhost".into()),
        })
        .await;
    assert!(r.ok, "{r:?}");
    let sent = e.transport().sent.lock().unwrap().clone();
    assert_eq!(sent[0].0, Dest::Room("!daily:localhost".into()));
    assert!(
        sent[0].1.starts_with("MENTION @tim:localhost Needs you: a go\n\n<sub>via"),
        "{}",
        sent[0].1
    );
    assert!(
        sent[1].1.starts_with("EDIT $orig:x MENTION @tim:localhost v2"),
        "{}",
        sent[1].1
    );
    let audit = std::fs::read_to_string(d.join("audit.jsonl")).unwrap();
    let last: Value = serde_json::from_str(audit.lines().last().unwrap()).unwrap();
    assert_eq!(
        (last["kind"].as_str(), last["mention"].as_str()),
        (Some("edit"), Some("tim"))
    );

    // refusals take no rate slot
    let err = |r: aqua_messenger::proto::Response| r.error.unwrap();
    assert!(err(e.handle(mention_send("tim", "daily-updates", "x")).await).contains("is a room"));
    assert!(err(e.handle(mention_send("tim", "mallory", "x")).await).starts_with("REFUSED"));
    assert!(
        err(e.handle(mention_send("tim", "tim", &"x".repeat(6_001))).await).contains("one event")
    );
    let mut both = mention_send("tim", "tim", "x");
    if let Request::SendMessage { reply_to, .. } = &mut both {
        *reply_to = Some("$q:x".into());
    }
    assert!(err(e.handle(both).await).contains("not both"));
    let mut both = mention_send("tim", "tim", "x");
    if let Request::SendMessage { thread, .. } = &mut both {
        *thread = Some("$q:x".into());
    }
    assert!(err(e.handle(both).await).contains("not both"));
    assert_eq!(sends_left(&e, "tim").await, 20);
    assert_eq!(sends_left(&e, "daily-updates").await, 18);
    let _ = std::fs::remove_dir_all(d);
}

// ---- [[observers]]: a member the bridge does not count ----------------------

const OBSERVED_LIST: &str = "[[recipients]]\nname = \"tim\"\nmxid = \"@tim:localhost\"\n\n[[observers]]\nname = \"voice-inbox\"\nmxid = \"@reader:localhost\"\nroom_id = \"!timdm:localhost\"\n";

fn host_observed(tag: &str) -> (Engine<Mock>, PathBuf) {
    let d = dir(tag);
    std::fs::write(d.join("allowlist.toml"), OBSERVED_LIST).unwrap();
    let allow = AllowList::new(d.join("allowlist.toml"));
    (Engine::new(Profile::host(), &d, allow, Mock::default()), d)
}

#[test]
fn an_observer_never_reaches_the_inbox_and_tim_still_does() {
    let (e, d) = host_observed("obs-inbound");
    let own = "@bridge:localhost";
    // the observer's own messages: dropped, logged once (it is not allow-listed)
    for _ in 0..2 {
        assert!(e
            .classify_inbound(own, "@reader:localhost", "!timdm:localhost", "$o1", false)
            .is_none());
    }
    let audit = std::fs::read_to_string(d.join("audit.jsonl")).unwrap();
    assert_eq!(audit.matches("inbound_dropped").count(), 1, "{audit}");
    // Tim's reply in the same room is ingested (the room is a DM, group = false)
    let acc = e
        .classify_inbound(own, "@tim:localhost", "!timdm:localhost", "$t1", false)
        .expect("tim's reply is kept");
    assert_eq!(acc.sender_name.as_deref(), Some("tim"));
    assert!(acc.room_name.is_none());
    // a real group room stays dropped
    assert!(e
        .classify_inbound(own, "@tim:localhost", "!group:localhost", "$t2", true)
        .is_none());
}

#[tokio::test]
async fn the_observer_is_neither_a_target_nor_a_source() {
    let (e, _d) = host_observed("obs-targets");
    for who in ["voice-inbox", "@reader:localhost", "!timdm:localhost"] {
        let (text, is_err) = tool(&e, "send_message", json!({"to": who, "markdown": "hi"})).await;
        assert!(is_err && text.contains("REFUSED"), "{who}: {text}");
    }
    let (text, _) = tool(&e, "list_recipients", json!({})).await;
    assert!(
        !text.contains("voice-inbox") && !text.contains("@reader"),
        "{text}"
    );
}

fn touch_ahead(p: &Path, secs: u64) {
    let f = std::fs::OpenOptions::new().write(true).open(p).unwrap();
    f.set_modified(std::time::SystemTime::now() + Duration::from_secs(secs))
        .unwrap();
}

#[tokio::test]
async fn a_rejected_observer_row_is_audited_and_the_lists_stay() {
    let (e, d) = host_observed("obs-reject");
    let file = d.join("allowlist.toml");
    assert!(e.with_allow(|a| a.resolve("tim").is_some() && a.observers().len() == 1));

    // Same file, plus a new person and an observer that is also a recipient.
    let bad = format!(
        "{OBSERVED_LIST}\n[[recipients]]\nname = \"mallory\"\nmxid = \"@mallory:localhost\"\n\n[[observers]]\nname = \"dup\"\nmxid = \"@tim:localhost\"\nroom_id = \"!x:localhost\"\n"
    );
    std::fs::write(&file, bad).unwrap();
    touch_ahead(&file, 10);
    // every request path reloads; ask twice, the audit row is written once
    assert!(e.with_allow(|a| a.resolve("mallory").is_none() && a.resolve("tim").is_some()));
    let (text, is_err) = tool(
        &e,
        "send_message",
        json!({"to": "tim", "markdown": "still reachable"}),
    )
    .await;
    assert!(!is_err, "{text}");
    let (listed, _) = tool(&e, "list_recipients", json!({})).await;
    assert!(
        listed.contains("observer dup"),
        "the reason is shown: {listed}"
    );
    assert!(!listed.contains("mallory"));

    let audit = std::fs::read_to_string(d.join("audit.jsonl")).unwrap();
    let rows: Vec<Value> = audit
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .filter(|v: &Value| v["event"] == "allowlist_rejected")
        .collect();
    assert_eq!(rows.len(), 1, "{audit}");
    assert!(rows[0]["reason"].as_str().unwrap().contains("observer dup"));
    assert_eq!(rows[0]["kept"], "last_good");
}

/// The room entry of `list_recipients` for the one listed room.
async fn listed_room(e: &Engine<Mock>) -> Value {
    let r = e.handle(Request::ListRecipients).await;
    serde_json::to_value(r).unwrap()["data"]["rooms"][0].clone()
}

fn with_listed_room(tag: &str) -> Arc<Engine<Mock>> {
    let d = dir(tag);
    let file = d.join("allow.toml");
    std::fs::write(&file, "[[rooms]]\nname = \"daily\"\nroom_id = \"!daily:x\"\n").unwrap();
    let e = Engine::new(
        Profile::host(),
        &d,
        AllowList::new(file),
        Mock::default(),
    );
    e.note_joined_room(
        "!daily:x",
        aqua_messenger::SeenRoom {
            display_name: Some("Daily".into()),
            joined_members: 2,
            is_direct: false,
        },
    );
    Arc::new(e)
}

#[tokio::test]
async fn members_are_null_while_read_and_a_late_older_read_is_dropped() {
    let e = with_listed_room("members-running");
    let (tx_old, rx_old) = tokio::sync::oneshot::channel::<Vec<String>>();
    let (tx_new, rx_new) = tokio::sync::oneshot::channel::<Vec<String>>();
    e.read_members("!daily:x", async { Some(vec!["@a:x".into()]) })
        .await;
    assert_eq!(listed_room(&e).await["members"], json!(["@a:x"]));
    let e2 = e.clone();
    let old = tokio::spawn(async move {
        e2.read_members("!daily:x", async { rx_old.await.ok() }).await
    });
    tokio::task::yield_now().await;
    // running: not the list of before
    assert_eq!(listed_room(&e).await["members"], Value::Null);
    let e3 = e.clone();
    let new = tokio::spawn(async move {
        e3.read_members("!daily:x", async { rx_new.await.ok() }).await
    });
    tokio::task::yield_now().await;
    tx_new.send(vec!["@c:x".into(), "@b:x".into()]).unwrap();
    new.await.unwrap();
    tx_old.send(vec!["@a:x".into()]).unwrap();
    old.await.unwrap();
    assert_eq!(listed_room(&e).await["members"], json!(["@b:x", "@c:x"]));
    // a room no longer joined has no known list
    e.set_joined_rooms(Default::default());
    assert_eq!(listed_room(&e).await["members"], Value::Null);
}

#[tokio::test]
async fn the_old_room_fields_are_unchanged() {
    let e = with_listed_room("members-old-fields");
    e.read_members("!daily:x", async { Some(vec!["@a:x".into()]) })
        .await;
    let mut room = listed_room(&e).await;
    let map = room.as_object_mut().unwrap();
    assert!(map.remove("members").is_some() && map.remove("members_at_ms").is_some());
    assert_eq!(
        room.to_string(),
        r#"{"display_name":"Daily","joined":true,"joined_members":2,"name":"daily","note":null,"room_id":"!daily:x","sends_left_in_window":20}"#
    );
}
