# aqua-matrix-agent

A Rust library and CLI for building Matrix agents that authenticate via [siwx-oidc](https://github.com/inblockio/siwx-oidc) using decentralized identifiers (DIDs).

Each agent gets a deterministic DID derived from an Ed25519 key. Authentication goes through a CAIP-122 OIDC flow, giving the agent a Matrix account without passwords or manual registration.

This is now a Cargo workspace and a **reference implementation** for any agent backend over Matrix + siwx-oidc: implement the `MessageHandler` trait and call `run_daemon()` from `aqua-matrix-relay` to ship your own long-running agent. The bundled `claude -p` daemon is just a placeholder backend.

## Features

- **DID-based identity**: agents authenticate with Ed25519 keys, no passwords needed
- **Library + CLI**: use `aqua_matrix_agent` as a crate in your own agent, or run the CLI directly
- **Reference implementation**: a Cargo workspace where any backend can plug in via `MessageHandler` + `run_daemon` (see `aqua-matrix-relay`)
- **Direct messaging**: send and read messages in DM rooms
- **Rich media**: send/receive files, images, audio, video and MSC3245 voice messages over E2E DMs (auto-encrypted on send, auto-decrypted on download), exposed as `AgentClient` methods and surfaced to handlers via `InboundMessage.media`
- **Call signaling**: ring a peer (`m.call.notify`) and detect inbound call invites/rings/hangups via `MessageHandler::on_call` — signaling + detection only, no WebRTC/live media
- **Auto-join**: automatically accepts room invitations
- **SQLite session store**: persists sync state across restarts

## Prerequisites

- Rust 1.75+
- A running [siwx-oidc](https://github.com/inblockio/siwx-oidc) instance connected to a Matrix homeserver
- An OIDC client registered with the siwx-oidc provider (you need the `client_id` and `redirect_uri`)

## Quick start

```bash
# Build
cargo build

# Print the agent's DID (generates a key if none exists)
./target/debug/aqua-matrix-agent --print-did

# Send a message
./target/debug/aqua-matrix-agent \
  --client-id <YOUR_CLIENT_ID> \
  --redirect-uri <YOUR_REDIRECT_URI> \
  --target "@user:matrix.example.com" \
  --message "Hello from my agent"

# Read recent messages
./target/debug/aqua-matrix-agent \
  --client-id <YOUR_CLIENT_ID> \
  --redirect-uri <YOUR_REDIRECT_URI> \
  --target "@user:matrix.example.com" \
  --read
```

## CLI options

| Flag | Env var | Default | Description |
|---|---|---|---|
| `--key-file` | `AGENT_KEY_FILE` | `agent.pem` | Path to Ed25519 PEM key (created if missing) |
| `--siwx-url` | `SIWX_URL` | `https://siwx-oidc.inblock.io` | siwx-oidc provider URL |
| `--matrix-url` | `MATRIX_URL` | `https://matrix.inblock.io` | Matrix homeserver URL |
| `--client-id` | `OIDC_CLIENT_ID` | (required) | OIDC client ID |
| `--redirect-uri` | `OIDC_REDIRECT_URI` | (required) | OIDC redirect URI |
| `--target` | `AGENT_TARGET` | | Matrix user ID to message |
| `--room-id` | `AGENT_ROOM_ID` | | Joined Matrix room ID (`!...`) to message/read instead of resolving a 1:1 DM via `--target` |
| `--store-dir` | `AGENT_STORE_DIR` | `~/.aqua-matrix-agent` | SQLite session store directory |
| `--message` | | | Message text to send |
| `--mention` | | | MXID to @mention in `--message` (`m.mentions.user_ids` + matrix.to pill), so the user is notified even in a mentions-only room |
| `--mention-name` | | the MXID | Visible text of the `--mention` pill |
| `--read` | | | Read recent messages from the DM room |
| `--read-limit` | | `20` | Number of messages to fetch |
| `--print-did` | | | Print agent DID and exit |

The `aqua-matrix-agent` binary is one-shot only (`--message` / `--read` / `--print-did`). The long-running daemon is a separate workspace binary, `aqua-matrix-claude-p`, built in the sibling `aqua-agents` repo. See [`docs/REFERENCE.md`](docs/REFERENCE.md).

## Daemons

The `claude -p` daemon is a separate workspace binary (`aqua-matrix-claude-p`), built on the generic `aqua-matrix-relay` crate (implement the `MessageHandler` trait, call `run_daemon()` for the connect-rotate-sync-watermark lifecycle); it forwards inbound DMs to the `claude` CLI. Ready-to-install systemd user units ship under `systemd/`. See [`docs/REFERENCE.md`](docs/REFERENCE.md) and `Skills/claude-channel/SKILL.md` for setup and tuning.

## Messenger: who is in a listed room

`list_recipients` gives each `[[rooms]]` entry `members` (accounts joined or invited, the bridge's own included, sorted) and `members_at_ms`, read from the server at connect and on every membership event, before a later message of the room is delivered. Both are `null` whenever the list is not known for certain (read running or failed, reconnecting, not joined), so a consumer must treat `null` as "unknown", never as an empty or unchanged room.

## Using as a library

```rust
use aqua_matrix_agent::{AgentClient, AgentConfig};
use std::path::PathBuf;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = AgentConfig {
        key_file: PathBuf::from("my-agent.pem"),
        siwx_url: "https://siwx-oidc.inblock.io".into(),
        matrix_url: "https://matrix.inblock.io".into(),
        client_id: "my-client-id".into(),
        redirect_uri: "http://localhost:0/callback".into(),
        store_dir: PathBuf::from(".agent-store"),
    };

    let agent = AgentClient::connect(config).await?;
    println!("Connected as {} ({})", agent.user_id(), agent.did());

    agent.send_dm("@someone:matrix.inblock.io", "Hello!").await?;
    Ok(())
}
```

## How it works

1. The agent loads (or generates) an Ed25519 key from a PEM file
2. It derives a `did:pkh:eip155:1:0x...` DID from the key
3. It authenticates against siwx-oidc using a CAIP-122 signed message, receiving an OAuth2 access token
4. The access token is used to restore a Matrix client session
5. The agent can then send/receive messages like any Matrix client

## License

Apache-2.0
