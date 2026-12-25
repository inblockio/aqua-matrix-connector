//! Trial of an identity's crypto and state store across matrix-sdk versions: log
//! in, send, sync and read with one store, then open the same store with another
//! build. Run it against a local homeserver only, with a throwaway identity.
//!
//! Usage: `store_trial <identity dir: agent.pem + store/> <cmd> [args]`
use anyhow::{anyhow, bail, Context, Result};
use aqua_matrix_agent::{AgentClient, AgentConfig};
use matrix_sdk::{
    config::SyncSettings,
    room::MessagesOptions,
    ruma::{
        api::client::room::create_room::v3::{Request, RoomPreset},
        events::{
            relation::Thread,
            room::{
                encryption::RoomEncryptionEventContent,
                message::{OriginalSyncRoomMessageEvent, Relation, RoomMessageEventContent},
            },
            InitialStateEvent,
        },
        OwnedEventId, OwnedRoomId, OwnedUserId, UInt,
    },
    Room,
};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, time::Duration};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("warn,aqua_matrix_agent=info")
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .init();
    let a: Vec<String> = std::env::args().skip(1).collect();
    let dir = PathBuf::from(&a[0]);
    let arg = |i: usize| a.get(i).cloned().ok_or_else(|| anyhow!("missing arg {i}"));
    let res = AgentClient::connect(AgentConfig {
        key_file: dir.join("agent.pem"),
        siwx_url: "http://localhost:18081".into(),
        matrix_url: "http://localhost:18080".into(),
        client_id: None,
        redirect_uri: None,
        store_dir: dir.join("store"),
        device_id: None,
        device_role: Default::default(),
    })
    .await;
    let agent = match res {
        Ok(x) => x,
        Err(e) => {
            println!("CONNECT FAILED: {e:#}");
            std::process::exit(1);
        }
    };
    println!("CONNECT ok");
    for _ in 0..2 {
        agent.sync_once_nowait().await?;
    }
    let c = agent.client();
    let room = |id: String| -> Result<Room> {
        let id: OwnedRoomId = id.as_str().try_into()?;
        c.get_room(&id).ok_or_else(|| anyhow!("room {id} unknown"))
    };
    match a[1].as_str() {
        "info" => {
            let e = c.encryption();
            println!(
                "user={} device={}",
                agent.user_id(),
                agent.device_id().unwrap_or_default()
            );
            println!(
                "curve25519={} ed25519={}",
                e.curve25519_key()
                    .await
                    .map(|k| k.to_base64())
                    .unwrap_or_default(),
                e.ed25519_key().await.unwrap_or_default()
            );
            println!("cross_signing={:?}", e.cross_signing_status().await);
            println!(
                "recovery={:?} backup={:?}",
                e.recovery().state(),
                e.backups().state()
            );
            println!(
                "own_device_signed={:?}",
                e.get_own_device()
                    .await?
                    .map(|d| d.is_cross_signed_by_owner())
            );
            for r in c.rooms() {
                println!(
                    "room={} state={:?} enc={:?}",
                    r.room_id(),
                    r.state(),
                    r.encryption_state()
                );
            }
            if let Some(p) = a.get(2) {
                let p: OwnedUserId = p.as_str().try_into()?;
                e.request_user_identity(&p).await?;
                for d in e.get_user_devices(&p).await?.devices() {
                    println!(
                        "peer_device={} curve25519={} ed25519={} signed={}",
                        d.device_id(),
                        d.curve25519_key()
                            .map(|k| k.to_base64())
                            .unwrap_or_default(),
                        d.ed25519_key().map(|k| k.to_base64()).unwrap_or_default(),
                        d.is_cross_signed_by_owner()
                    );
                }
            }
        }
        "create" => {
            let mut rq = Request::new();
            rq.name = Some(arg(2)?);
            rq.preset = Some(RoomPreset::PrivateChat);
            let who: OwnedUserId = arg(3)?.as_str().try_into()?;
            rq.invite = vec![who];
            rq.initial_state = vec![InitialStateEvent::with_empty_state_key(
                RoomEncryptionEventContent::with_recommended_defaults(),
            )
            .to_raw_any()];
            let r = c.create_room(rq).await?;
            println!("room={}", r.room_id());
            // first message at once, no sync in between
            if let Some(t) = a.get(4) {
                let resp = r
                    .send(RoomMessageEventContent::text_plain(t.as_str()))
                    .await?;
                println!("event={}", resp.response.event_id);
            }
        }
        "join" => {
            for r in c.invited_rooms() {
                r.join().await?;
                println!("joined={}", r.room_id());
            }
            agent.sync_once_nowait().await?;
        }
        "leaveall" => {
            for r in c.joined_rooms() {
                r.leave().await?;
                println!("left={}", r.room_id());
            }
        }
        "send" => println!("event={}", agent.send_to_room(&arg(2)?, &arg(3)?).await?),
        "dm" => {
            println!("event={}", agent.send_dm(&arg(2)?, &arg(3)?).await?);
            println!("room={:?}", agent.dm_room_id(&arg(2)?).await?);
        }
        "file" => println!(
            "event={}",
            agent.send_media_to_room(&arg(2)?, arg(3)?, None).await?
        ),
        "thread" => {
            let root: OwnedEventId = arg(3)?.as_str().try_into()?;
            let mut m = RoomMessageEventContent::text_plain(arg(4)?);
            m.relates_to = Some(Relation::Thread(Thread::plain(root.clone(), root)));
            println!("event={}", agent.send_content_to_room(&arg(2)?, m).await?);
        }
        "listen" => {
            // live receive through the sync handler, as a bridge does
            c.add_event_handler(|ev: OriginalSyncRoomMessageEvent, r: Room| async move {
                println!(
                    "live room={} from={} body={}",
                    r.room_id(),
                    ev.sender,
                    ev.content.body()
                );
            });
            println!("LISTENING");
            let secs: u64 = arg(2)?.parse()?;
            let _ = tokio::time::timeout(Duration::from_secs(secs), async {
                loop {
                    if let Err(e) = c
                        .sync_once(SyncSettings::default().timeout(Duration::from_secs(3)))
                        .await
                    {
                        println!("sync error: {e:#}");
                    }
                }
            })
            .await;
        }
        "read" => {
            let r = room(arg(2)?)?;
            let mut o = MessagesOptions::backward();
            o.limit = UInt::from(100u32);
            let mut n = (0, 0);
            for ev in r.messages(o).await?.chunk.iter().rev() {
                let j: serde_json::Value = serde_json::from_str(ev.raw().json().get())?;
                let ty = j["type"].as_str().unwrap_or("");
                if ty != "m.room.message" && ty != "m.room.encrypted" {
                    continue;
                }
                if ev.kind.is_utd() {
                    n.1 += 1
                } else {
                    n.0 += 1
                }
                println!(
                    "msg from={} e2ee={} utd={} type={} rel={} body={}",
                    j["sender"]
                        .as_str()
                        .unwrap_or("")
                        .chars()
                        .skip(1)
                        .take(14)
                        .collect::<String>(),
                    ev.encryption_info().is_some(),
                    ev.kind.is_utd(),
                    j["content"]["msgtype"].as_str().unwrap_or("-"),
                    j["content"]["m.relates_to"]["rel_type"]
                        .as_str()
                        .unwrap_or("-"),
                    j["content"]["body"].as_str().unwrap_or("-"),
                );
            }
            println!("readable={} undecryptable={}", n.0, n.1);
            for (_, h) in agent.recent_media(&arg(2)?, 100).await? {
                let b = agent.download_media(&h).await.context("download")?;
                println!(
                    "file bytes={} sha256={}",
                    b.len(),
                    hex::encode(Sha256::digest(&b))
                );
            }
        }
        x => bail!("unknown command {x}"),
    }
    Ok(())
}
