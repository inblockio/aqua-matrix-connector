# aqua-matrix-agent

Rust library and CLI for Matrix agent communication with E2E encryption.
Agents authenticate via [siwx-oidc](https://github.com/inblockio/siwx-oidc) using decentralized identifiers (DIDs), not passwords.

**Architecture:** [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — design rationale for the host's two agent components (claude-channel LLM channel, local claude-bridge tmux; the ops heartbeat daemon is retired), identity/device-id persistence model, stream-sync design, file/identity inventory.

**Recovery / when things break:** [`docs/RECOVERY.md`](docs/RECOVERY.md) — what auto-recovers vs needs human intervention, per-unit restart policies, crash-loop guard explained, manual recovery procedures, and a diagnostic decision tree keyed by symptom. Start here when something is broken.

## If you are an AI agent: how to send and receive messages

This repo is your messaging tool. Use `/matrix-message` for the full skill, or follow the quick start below.

### Send a message

```bash
~/aqua-matrix-agent/target/debug/aqua-matrix-agent --message "your message here"
```

The target comes from `AGENT_TARGET` — set it once in a `.env` file (copy `.env.example`; the repo ships **no** hardcoded target) and `--message`/`--read` need no further flags. On this host a `.env` with the right `AGENT_TARGET` already lives in the repo dir, so the command above works as-is. The agent auto-registers OIDC credentials on first run and caches them in `~/.aqua-matrix-agent/config.toml`. Override the target ad-hoc with `--target`.

### Read messages

```bash
~/aqua-matrix-agent/target/debug/aqua-matrix-agent --read --read-limit 20
```

### Send and read in one call

```bash
~/aqua-matrix-agent/target/debug/aqua-matrix-agent --message "ping" --read
```

### Message a specific user

```bash
~/aqua-matrix-agent/target/debug/aqua-matrix-agent --message "hello" --target "@user:matrix.inblock.io"
```

### Use a different agent identity

```bash
~/aqua-matrix-agent/target/debug/aqua-matrix-agent --key-file other.pem --store-dir ~/.other-agent --message "hi"
```

Each key file produces a unique DID and separate Matrix account. Convention on this host:

- `agent.pem` — chat identity (re-created on first chat run if absent)
- `agent-b.pem` — second test identity for `/e2e-test`
- `claude-channel.pem` — LLM channel identity (forwards prose to `claude -p`). Store at `~/.aqua-matrix-claude-channel/`. Managed by `aqua-matrix-claude-channel.service`.

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the rationale (one daemon per surface, separate failure domains, no stateful mode-switching).

### Rich media (files, images, voice, calls)

Beyond text, the connector exposes rich media as **`AgentClient` methods** (async, `anyhow::Result`) for use from inside a `MessageHandler`. The one-shot CLI does not surface these yet — they are for agent backends. matrix-sdk auto-encrypts attachments on send and auto-decrypts on download, so all of this works inside E2E DMs.

**Send** (`target` = peer MXID; `caption` shows as the message body):

- `agent.send_image(target, path, caption).await?` — `m.image` (dimensions read from header bytes, no full decode)
- `agent.send_file(target, path, caption).await?` — `m.file`
- `agent.send_audio(target, path).await?` / `agent.send_video(target, path, caption).await?`
- `agent.send_voice_message(target, path, duration_ms, waveform).await?` — `m.audio` with MSC3245 voice markers so Element X renders a waveform bubble. **You** supply `duration_ms` (known from encoding); `waveform: Option<Vec<f32>>` is synthesised if `None`. The connector does **not** decode audio — it computes neither duration nor waveform from the file.

**Receive:** `InboundMessage` now carries `media: Option<InboundMedia>` (the seam the relay hands your handler). `InboundMedia` holds `kind` (`Image|Audio|Voice|Video|File`), `filename`, `mimetype`, `size`, `duration_ms`, `width`/`height`, `is_voice`, `waveform`, and a `handle`. For a captioned attachment, `msg.body` holds the caption. Fetch bytes on demand:

- `agent.download_media(&media.handle).await?` → `Vec<u8>` (auto-decrypted)
- `agent.download_media_to_temp(&media.handle, dir).await?` → `PathBuf`

**Calls — signaling + detection ONLY, no live media.** `agent.ring_call(target).await?` sends an `m.call.notify` Ring (MSC4075) that makes a peer's Element X show an incoming call. Inbound call events arrive via a new default-no-op `MessageHandler::on_call(&self, agent, target, call: &InboundCall)`; the relay forwards `m.call.invite`/`m.call.notify`/`m.call.hangup` as an `InboundCall { signal: Invite|Ring|Hangup, call_id, sender_mxid, room_id }`. **The agent can ring a peer and detect invites/rings/hangups, but cannot place or carry an actual audio/video stream** — matrix-sdk 0.17 ships no WebRTC/LiveKit stack, so real call-media participation would need a separate WebRTC engine (e.g. webrtc-rs) + the Element Call SFU. Files / images / voice messages are fully functional. **LIVE call media now exists — agents-side, not here.** The sibling `../aqua-agents` `aqua-call-agent` crate provides a real WebRTC media plane (LiveKit/Element Call SFU): an agent can join a call and publish generated video + audio, speak via Deepgram TTS, and transcribe the peer via Deepgram STT — verified live two-agent, both directions. It builds entirely on the two thin connector primitives `AgentClient::request_openid_token()` and `AgentClient::device_id()` (the LiveKit JWT is minted by `lk-jwt` from the OpenID token); the connector itself stays signaling-only and contains no WebRTC. It now also **publishes the `org.matrix.msc3401.call.member` membership state event** (via the connector primitives `AgentClient::set_rtc_member`/`clear_rtc_member`, with `rtc_focus_service_url()` for the LiveKit focus), advertising membership on call join in a real Matrix room and clearing it on leave — using an MSC3757 owned state key `_<user_id>_<device_id>`. **Live-verified: the inblock Synapse accepts the owned state key and another Matrix user reads the membership back (cross-client discoverable as a call participant).** The only thing not yet confirmed is the final visual render in Element X (needs a human to open the room).)

Worked example: [`crates/aqua-matrix-relay/examples/media_agent.rs`](crates/aqua-matrix-relay/examples/media_agent.rs). Design detail and the source-verified feasibility notes: [`docs/plans/2026-06-04-rich-media.md`](docs/plans/2026-06-04-rich-media.md).

### Build if binary is missing

```bash
cd ~/aqua-matrix-agent && cargo build
```

Default to debug builds (release is much slower for iteration). The systemd units intentionally point at `target/debug/`.

## Aqua System bridge (host-wide system messages)

Two crates give every Claude Code session on the host a way to DM allow-listed people on Element and read their replies, from ONE shared identity ("Aqua System"):

- `crates/aqua-system-bridged` -- the daemon (systemd --user `aqua-system-bridge.service`, unit in `systemd/`). It owns the ONLY matrix-sdk Client and crypto store of its device (state `~/.aqua-system-bridge/`, mode 700: `agent.pem`, `store/`, `allowlist.toml`, `inbox.jsonl`, `audit.jsonl`, `bridge.sock`). Multi-peer version of the `run_daemon` lifecycle: outage-aware connect, invites joined only from allow-listed people, handlers removed per rotation, event-id-deduped backfill, sends executed on the live Client only (an `M_UNKNOWN_TOKEN` send is carried to the next Client, never a second Client in place).
- `crates/aqua-system-bridge` -- thin host front end on the Matrix-free messenger core `crates/aqua-messenger` (engine, protocol, allow-list, inbox, rate limit, framing, attachment store; re-exported under the old module paths) plus the stdio MCP server `aqua-system-bridge-mcp` (tools `send_message`, `send_file`, `list_recipients`, `read_inbox`, `wait_for_reply`, `fetch_attachment`, `mark_processed`, and on the host profile only `delete_message`). It only talks to the socket.

Secondary device (`--secondary --device-id <id>`, `AgentConfig::device_role = DeviceRole::Secondary`, PR #24): the same identity on another host as an additional device with its own state dir and crypto store, next to the primary bridge. It needs the identity's `agent.pem` and the primary's `store/recovery.key`, takes cross-signing only from that key and refuses to connect rather than bootstrap, never touches secret storage, never wipes or prunes, and leaves invites, `m.direct`, the display name and new DM rooms to the primary. Never copy a primary's store or reuse its derived device id. Running since 2026-10-05 on clawi for aqua-ops (device `AQUA_SYSTEM_CLAWI`); details in `docs/ARCHITECTURE.md` "Secondary devices of one identity".

Inbound attachments (`m.file`/`m.image`/`m.audio`/`m.video` from allow-listed senders) are recorded in the inbox with their media reference (for E2EE: the `EncryptedFile` incl. key, so `inbox.jsonl` stays mode 600 and the reference is never shown to sessions) and are downloaded ONLY when a session calls `fetch_attachment(inbox_seq)`; `read_inbox` marks such entries with an `attachment` field. The fetch runs inline in the Matrix cycle loop on the one live Client (never a spawned task, which could outlive the Client into the next cycle): ciphertext via matrix-sdk's media API with the cache off (authenticated `/_matrix/client/v1/media/download`, the legacy v3 path 404s on our homeserver), then `AttachmentDecryptor` (AES-CTR, verifies the event's SHA-256, a mismatch is refused). Stored as `<state>/attachments/<seq>-<sanitized name>` (mode 600, dir 700) plus a `.meta.json` sidecar (event id, mime, size, sha256); a repeat call serves the cache only if event id and hash still match. Caps: `--attachment-max-bytes` / `AQUA_SYSTEM_BRIDGE_ATTACHMENT_MAX_BYTES` (default 50 MiB, checked on the declared size, the download and the plaintext). Retention: files older than `--attachment-retention-days` / `AQUA_SYSTEM_BRIDGE_ATTACHMENT_RETENTION_DAYS` (default 14, by mtime) are deleted at daemon start and after every fetch; a pruned file is simply fetched again. Entries ingested before this feature carry no media reference and are resolved by loading the event from the room.

Inbox policy (operator config, per bridge instance): the code is general, what a given instance holds and accepts is set by daemon flags / environment, normally in the systemd unit or a drop-in. The defaults are the behaviour from before these knobs existed, so an instance that sets nothing is unchanged. `--inbox-max-entries` / `AQUA_SYSTEM_BRIDGE_INBOX_MAX_ENTRIES` (default 5000). `--inbox-hard-cap` / `AQUA_SYSTEM_BRIDGE_INBOX_HARD_CAP` (default off: over the cap only READ entries are evicted and unread ones are kept; on: the entries with the oldest server timestamp go, read or not). `--inbox-max-age-hours` / `AQUA_SYSTEM_BRIDGE_INBOX_MAX_AGE_HOURS` (default 0 = no age bound; otherwise entries older than that, by server timestamp against the host clock, are dropped read or not, and an event that old is never ingested, so a backfill after a restart cannot resurrect it). `--inbound-media fetch|refuse` / `AQUA_SYSTEM_BRIDGE_INBOUND_MEDIA` (default `fetch` = the on-demand behaviour above; `refuse` = media messages from anyone, in any room, are not recorded (so no media reference or E2EE key is stored), never downloaded, logged once as `inbound_dropped_media` in `audit.jsonl`, and `fetch_attachment` answers with a refusal; media entries already on disk are purged on load). The policy is enforced on load, on every ingest, before every `read_inbox` / `wait_for_reply`, and (with an age bound) by a 5-minute sweep; `status` reports it. `seq` never goes backwards: the high-water mark is persisted in `inbox.seq`, so an inbox emptied by the age bound does not renumber from 1 and break a session's `after_seq` cursor. The Tim-operated host instance sets `AQUA_SYSTEM_BRIDGE_INBOX_MAX_AGE_HOURS=672` (4 weeks since 2026-11-24, after 24 h and then 168 h; the drop-in is the value of record), `..._INBOX_HARD_CAP=true`, `..._INBOUND_MEDIA=refuse` in `~/.config/systemd/user/aqua-system-bridge.service.d/inbox-policy.conf` (a drop-in, not part of this repo); `audit.jsonl` is not bounded by any of this.

Handling states. Recorded state, on every instance (no setting): each inbox entry is `new` (no session was shown it) -> `seen` (returned by `read_inbox` / `wait_for_reply` with `mark_read`; the first reader's origin label and Claude Code session id are recorded, MCP servers inherit `CLAUDE_CODE_SESSION_ID`) -> `processed` (who, session, time, note). Reads show each entry's `state` and marks; `status` counts `inbox_new` / `inbox_seen` / `inbox_processed`. Policy, per instance: `--inbox-track-processed` / `AQUA_SYSTEM_BRIDGE_INBOX_TRACK_PROCESSED` (default off). Off: the behaviour from before the states, a read without `since` returns unread (`new`) entries and `mark_processed` is refused. On: sessions mark handled messages with `mark_processed` (`seqs` and/or `up_to_seq`, optionally narrowed by `from` to settle a room backlog; note required, one line, 500 chars; final, a second call keeps the first mark and reports it as `already_processed`; `inbox_processed` audit line), and a read without `since` returns everything not yet processed (`new` + `seen`), so a message one session only looked at stays open until some session handled it. The daemon is the only place this is configured: it is the profile's `InboxPolicy` (`Profile::with_inbox` also lists `mark_processed` exactly when tracking is on), the MCP server takes its tool list and instructions from the daemon (`describe`) at startup, so `mark_processed` and the processed-tracking instructions appear only when it is on (daemon unreachable = the host profile's base tools), and the engine enforces the setting on every call. Wire compatibility: the socket protocol only gained optional fields (`by`, `session`) and the `mark_processed` op; `unread_only` means "open under the instance's policy", so MCP servers from before the states keep working. On disk `read` keeps mirroring "not new" (a pre-states binary still sees handled entries as read after a rollback), and entries read before the states load as `seen`. Over a soft cap processed entries are evicted before seen ones (only possible with tracking on); the hard cap stays age-only. The Tim-operated host instance turns tracking on in the same `inbox-policy.conf` drop-in.

Group rooms: `allowlist.toml` takes `[[rooms]]` entries (`name`, `room_id`, optional `note`) next to `[[recipients]]` (names unique across both, a bad entry fails the whole file closed, hot-reloaded). `send_message` / `send_file` accept a room name or room id as `to` (same rate limit per room, size caps, path refusals and origin tag); `list_recipients` returns the rooms with joined state, display name and member count; messages posted in a listed room are recorded in the inbox with a `room` field and the sender MXID (any member, still untrusted data), and `read_inbox` / `wait_for_reply` accept a room as `from` (a person filter matches that person's DMs only). Invites from allow-listed people are joined, but only an invite flagged `is_direct` that is not a listed room is recorded in `m.direct`; unlisted group rooms are never sendable and their messages are dropped (logged once). A person's DM is resolved by the daemon itself (joined room with at most two members, never a listed room), created if missing. On every connect the daemon removes listed rooms and joined rooms with more than two members from its `m.direct` (2026-09-29 incident: two group-room invites had been marked as Tim's DMs) and logs every joined room (id, display name, member count, listing).

Edits (socket op only, no MCP tool; engine `Request::EditMessage` -> `Transport::edit_text`, whose default refuses, so only the host daemon edits): `{"op":"edit_message","to","event_id","markdown","origin"}` replaces a message the bridge itself sent with an `m.replace` edit and answers `{"event_id": <the edit>, "replaces": <the original>}`. Same `to` resolution, rate limit (an edit is one send), 20,000-byte input cap, Markdown rendering and origin tag as `send_message`, plus a cap on the encoded edit (`edit::MAX_EDIT_CONTENT_BYTES`; an edit carries the text twice, so in practice about 6 to 10 KB of Markdown). On the live Client the daemon loads the original from the destination room and refuses unless it is an unredacted `m.text` message sent by the bridge's own MXID that is not itself an edit; for a person without a DM it refuses instead of creating one. Audited as `sent`/`send_failed` with `kind: "edit"` and `replaces`. A `send_message` above 6,000 bytes goes out as several events and returns the last one's id, so only single-event messages can be edited as a whole.

Deletes (MCP tool `delete_message`, host profile only; socket op `{"op":"delete_message","to","event_id","reason"?,"origin"}`; engine `Request::DeleteMessage` -> `Transport::delete_message`, whose default refuses, so embedded agents never delete): `to` is a person or room exactly as for `send_message`, `event_id` is the `$...` id `send_message` returned (an inbox seq is refused: inbox entries are other people's messages), `reason` an optional one-line text of at most 500 bytes that the redaction carries (visible in the room). Guards, in order: `to` must pass the allow-list (same refusal and `send_refused` audit as a send); the event id must be an event id; the rate limit applies (a delete is one send in that person's or room's window; a refused or failed delete gives the slot back); then on the live Client the daemon loads the event from the destination room (the homeserver answers per room, so an event from another room is not found; a `room_id` on the returned event must also match) and refuses unless it was sent by the bridge's OWN MXID, even where the bridge has the power to redact others, and is a message (`m.room.message` of any kind, or an own `m.room.encrypted` it can no longer decrypt; never state events or reactions) that is not itself an edit (delete the original instead). An already redacted event answers `ALREADY DELETED: ...` and takes no slot. Answer: `{"event_id": <the redaction>, "redacts", "to_name", "to_kind", "to_room_id"|"to_mxid"}`. Audited as `sent`/`send_failed` with `kind: "delete"`, `redacts` and `reason_bytes` (never the reason text). The tool description tells the model to delete only when Tim asked for it. The MCP annotations mark it destructive. Added 2026-12-08 for withdrawing a message posted by mistake; the socket protocol only gained this op, so an MCP binary from before it keeps working against a newer daemon (it just does not list the tool).

Observers: `allowlist.toml` may also hold `[[observers]]` rows (`name`, `mxid`, `room_id`, optional `note`): a member who is in one named room (a person's DM with the bridge) but is NOT counted as one of its members, so that DM stays a 1:1 for sends, edits and `read_inbox` (the dev-connector inbox reader joins Tim's DM this way). The count (`aqua_messenger_matrix::counted_members`, joined members minus observers bound to that room id) is used wherever the bridge decides DM versus group: the invite snapshot, `dm_room_for`, the `m.direct` repair, the inbound group-room drop (`is_group`) and the joined-room survey. The connector's own 1:1 checks (`find_dm_room`, `dm_room_id`, `mark_dm`, `is_one_to_one_dm`, `reconcile_owner_dms`) leave observers out too: the owner of the allow-list hands them over with `AgentClient::set_dm_observers` (`sync_dm_observers` does this before every DM decision). In `dm_room_for` a room an observer row names ranks right after the reply room, above `m.direct` and the connector's pick, so a second 2-member DM with the same person cannot take the reports away. A room an observer row has named (now or earlier in the process) is counted live from its member list, never from the connect-time snapshot, which is stale when a row is added or removed while the observer is joined. Every room a row has named (also after its row was removed) counts JOINED and INVITED members (as the connector's own 1:1 check does), so a pending invitee knocks it out of the DM, and the observed-room preference in `dm_room_for` applies only when the person has joined that room and the room is a 1:1 apart from the observer. If the member list cannot be read from the server the local store is used, with the snapshot (the larger count wins), and if neither answers the room counts as a group; the `m.direct` repair leaves such a room alone, and a count that failed is never stored as the connect-time snapshot. An embedded `AgentMessenger` hands the current observers to its client before each DM decision (`LiveClient::sync_observers`), like the host bridge. An observer is never a recipient or a room and its own messages are dropped like any non-listed sender. Rejected as a whole: a row that is also a `[[recipients]]` MXID (or the built-in owner), that names this bridge's own account (read from the persisted session at start; at runtime such a row is ignored, logged and audited), whose room is a `[[rooms]]` entry, whose name is already a recipient's or room's name, that shares its room with another observer (one observer per room; one MXID may observe several rooms), or that is malformed. The file is rejected as a whole, so a removal made in the same save is not applied either: a running bridge keeps its last good lists (recipients, rooms, observers), logs `allow-list rejected: observer <name>: <reason>`, writes an `allowlist_rejected` audit row and shows the reason as `allowlist_error` in `list_recipients`; at start such a file is a start error (a rejected file therefore blocks the next restart until it is fixed). A recipient or room error, or a TOML syntax error, still fails the whole list closed and wins over an observer error. A loaded row logs `observer loaded name=... room=...`. Older binaries ignore the section. With no `[[observers]]` the behaviour is exactly as before. Deploy guard: `aqua-system-bridged --state-dir DIR --check-allowlist FILE` loads FILE with the daemon's own rules (DIR's persisted account may not be an observer), prints the verdict and exits 0 when the daemon would take it as it is, 1 when it would refuse to start on it or every list would fail closed; it connects to nothing and writes nothing. Run it on the live file before any restart.

Mentions (socket field only, no MCP parameter): `send_message` and `edit_message` take an optional `mention`, an allow-listed person (name or MXID, never a room). The daemon builds the content with `aqua_matrix_agent::mention_content` (`m.mentions.user_ids` plus a matrix.to pill, the same as the notifier CLI's `--mention`), so the person is notified even where only mentions notify. A message with a mention is one event (at most `MAX_MENTION_BYTES`, 6,000 bytes) and cannot carry `reply_to` or `thread`. An edit with `mention` hands the mention to ruma as the original's, so the new text keeps the pill but the edit never notifies again; an edit without it drops the pill. `Transport::send_mention` refuses by default, so only the host daemon mentions. Audited with `mention: <name>`. Host use: `~/bin/tim-report` mentions Tim while a report's "Needs you" is an ask.

Never point a second process (the one-shot CLI, a test) at `~/.aqua-system-bridge/store`. Binaries run from `~/.local/bin` (release build + `install`), not from `target/`.

**Starting a thread:** `send_message` and `send_file` take an optional `thread` (an inbox seq or a Matrix event id, resolved and checked against the conversation `to` names exactly like `reply_to`, and not combined with it): the message goes into the thread rooted at that event, or at its root when that event is already in a thread (`rel_type m.thread`, built with the `reply.rs` relation builders; a long message stays in the thread). Where `reply_to` quotes a message and only stays in a thread the original already was in, `thread` starts one. The result reports `thread_root`. Wire: socket field `thread`, MCP argument `thread`.

**Messenger as standard tooling (merged 2026-10-04; the consultant switch-over is tracked separately in aqua-agents#35):** the tools and policy live in the Matrix-free crate `crates/aqua-messenger` (engine behind a `Transport` trait, profile-driven tools with MCP annotations, `reply_to` threading, stdio server `aqua-messenger-mcp`) and `crates/aqua-messenger-matrix` (inbound/outbound/media, and `AgentMessenger` for an embedding agent: attach/detach on its OWN live Client, owner-only allow-list, no `wait_for_reply`). The two bridge crates are thin host front ends on it (`Profile::host()`, the only profile with `wait_for_reply`). Design: [`docs/plans/messenger-mcp-standard.md`](docs/plans/messenger-mcp-standard.md).

## Architecture

This is a Cargo workspace (virtual root manifest) and a reference implementation for any agent backend over Matrix + siwx-oidc — implement `MessageHandler` and call `run_daemon()` from `aqua-matrix-relay`. After the **physical repo split**, this repo is the **connector substrate: six crates** under `crates/`. The three backend crates + agent content now live in the sibling **`../aqua-agents`** repo, which path-deps back here (see "Repo boundary" below and [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)):

```
aqua-matrix-agent (virtual workspace — CONNECTOR substrate, 6 crates)
  |
  | CONNECTOR half (this repo; reusable substrate; never names an agents-side crate)
  +-- crates/aqua-matrix-agent        -- library (AgentClient, AgentConfig, OIDC, recovery,
  |                                      registry) + one-shot CLI binary `aqua-matrix-agent`
  |                                      (--message / --read / --print-did only)
  +-- crates/aqua-matrix-relay        -- generic daemon: MessageHandler trait + InboundMessage +
  |                                      authorize() seam + run_daemon() lifecycle
  |                                      (connect-rotate-sync-watermark); examples/echo_agent.rs
  +-- crates/aqua-matrix-ask-mcp      -- stdio MCP server: one tool ask_human(q)->answer, bridged
  |                                      over a per-run unix socket; lib half reused by gating
  +-- crates/aqua-matrix-orchestrator -- transport/agent-agnostic Podman engine: ContainerManager
  |                                      driven by the ContainerSpec seam (never sees AgentType)
  +-- crates/aqua-matrix-gating       -- confirmation/gating substrate: PendingMap (ask_user),
  |                                      destructive matcher, AskBridge (ask_human socket)
  +-- crates/aqua-activity-watch      -- host-side activity tracker (binary): tails an agent's
  |                                      inbound.jsonl + DMs the operator on the peer's first message
  |                                      and every Nth; dependency-free (no Matrix/crypto), so it
  |                                      trivially satisfies the one-way rule
  |
  +-- siwx-oidc-auth -- Headless OIDC client (CAIP-122 signature auth)
  +-- matrix-sdk     -- Matrix client with E2E encryption (Megolm/Vodozemac)

../aqua-agents (sibling repo — AGENTS half; path-deps the connector crates above)
  +-- crates/aqua-matrix-template     -- AgentType/InstanceBinding/ResolvedInstance + the
  |                                      build_spawn_spec(agent_type, target, id) -> ContainerSpec factory
  +-- crates/aqua-matrix-claude-p     -- binary `aqua-matrix-claude-p` (reference Claude backend:
  |                                      forwards DMs to `claude -p`); deps: relay, template, gating
  +-- types/*.json, instances/*.toml.example, Dockerfile, scripts/build-image.sh  -- agent content
```

**Repo boundary (the one-way rule):** dependencies flow **agents → connector, NEVER the reverse.** The two halves now live in **two repos**: this connector and the sibling `../aqua-agents` (which must be checked out alongside this repo for its path-deps to resolve). No connector crate (`agent`, `relay`, `ask-mcp`, `orchestrator`, `gating`, `activity-watch`) may name a backend crate (`template`, `claude-p`) in its `Cargo.toml`. The connector reaches agents only through two seams: the `ContainerSpec` seam (`aqua_matrix_template::build_spawn_spec` maps a rich `AgentType` down to the agent-agnostic spec the orchestrator consumes) and the `MessageHandler`/`InboundMessage`/`authorize` seam in the relay. The guard `scripts/check-dep-direction.sh` enforces this mechanically (anchored grep of connector `Cargo.toml` dependency lines) — **run it as part of the gate** alongside `cargo build` / `cargo test`. Full rationale: [`repo-split-execution-handover.md` (archived)](https://github.com/inblockio/aqua-matrix-connector/blob/2da07d7940dc1f320789134393e802398fd87b95/docs/plans/repo-split-execution-handover.md).

**Deployment glue stays here (for now):** `Skills/` and `systemd/` remain in this connector repo pending a later deployment-migration pass — the agent systemd units still `ExecStart` from `%h/aqua-matrix-agent/target/debug/...`. (The `Dockerfile`/`build-image.sh` half of that pass is **done as of 2026-06-03**: both — now in `../aqua-agents` — stage a cross-repo two-workspace context, building `claude-p` from the agents workspace and `ask-mcp` from the connector, and rebuild `localhost/aqua-matrix-agent:poc` correctly.)

**Authentication flow:** Ed25519 key -> derive DID -> CAIP-122 challenge-response against siwx-oidc -> siwx-oidc verifies signature, provisions user in Synapse via MSC3861 endpoints, issues opaque `mat_*`/`mcr_*` tokens -> Synapse validates tokens via `/oauth2/introspect` (RFC 7662) -> Matrix session restored.

**siwx-oidc is NOT a fork of MAS.** It is a fully independent Rust OIDC provider (Axum + Redis) that implements MSC3861 compatibility so Synapse can delegate authentication to it. The CAIP-122 signature verification happens server-side in siwx-core. A shared `MAS_SHARED_SECRET` secures the introspection channel between Synapse and siwx-oidc.

**Encryption:** All DMs are E2E encrypted (Megolm via Vodozemac). The agent bootstraps cross-signing on first connect so its device appears as "verified" in Element. Crypto state persists in SQLite at the store directory.

**OIDC auto-registration:** If no `--client-id` is provided, the agent registers a new client via the siwx-oidc `/register` endpoint and caches credentials in `{store_dir}/config.toml`.

## Building and testing

```bash
cargo build                                  # debug build for iteration (DEFAULT — fast)
cargo build --release                        # only when shipping; do not use during dev
cargo test                                   # run unit tests (config roundtrip, partial loading)
cargo test --test e2e --features e2e         # run E2E test (requires live matrix.inblock.io)
```

A `cargo build` in this connector repo builds the six connector crates, producing `target/debug/aqua-matrix-agent` (the one-shot CLI) and `target/debug/aqua-activity-watch` (the host-side activity tracker). The `aqua-matrix-claude-p` binary now builds from the **sibling `../aqua-agents` repo** (`cd ../aqua-agents && cargo build`, which path-deps this connector). The systemd units still point at `%h/aqua-matrix-agent/target/debug/...` — reconciling that build/output location is part of the deferred deployment-migration pass.

## Configuration (`.env`, per-instance)

Every binary loads a `.env` file at startup (before parsing flags), so config —
especially `AGENT_TARGET` — lives in a file, not baked into the code. **The repo
ships no hardcoded target or secrets**; copy `.env.example` to `.env` and fill in
your own. Precedence, high → low: explicit CLI flag > process env (e.g. systemd
`Environment=`) > `.env` file > built-in default.

- **Which file:** `AGENT_ENV_FILE=/path/to/file` selects an explicit file; unset,
  it loads a conventional `.env` from the working dir. This is how **multiple
  agents** coexist — each instance points `AGENT_ENV_FILE` at its own file. The
  systemd units do exactly this (`%h/.aqua-matrix-<role>/agent.env`).
- **On this host:** machine-local `.env` files already hold the real
  `AGENT_TARGET` (repo dir for the CLI; each store dir for the daemons). They are
  gitignored — never commit real values.
- **URLs** (`MATRIX_URL`, `SIWX_URL`) default to the inblock endpoints and are
  overridable via `.env`/flag for a different deployment.

## CLI flags

| Flag | Env var | Default | Description |
|---|---|---|---|
| `--key-file` | `AGENT_KEY_FILE` | `agent.pem` | Ed25519 PEM key (created if missing) |
| `--siwx-url` | `SIWX_URL` | `https://siwx-oidc.inblock.io` | siwx-oidc provider URL |
| `--matrix-url` | `MATRIX_URL` | `https://matrix.inblock.io` | Matrix homeserver URL |
| `--client-id` | `OIDC_CLIENT_ID` | auto-registered | OIDC client ID |
| `--redirect-uri` | `OIDC_REDIRECT_URI` | `http://localhost:0/callback` | OIDC redirect URI |
| `--target` | `AGENT_TARGET` | none (required for `--message`/`--read` unless `--room-id` is set) | Matrix user ID to message; set via `.env` (see `.env.example`) |
| `--room-id` | `AGENT_ROOM_ID` | none | Joined Matrix room ID (`!opaque:server` or v12 `!opaque`) to message/read instead of resolving a 1:1 DM via `--target` |
| `--store-dir` | `AGENT_STORE_DIR` | `~/.aqua-matrix-agent` | SQLite + config directory |
| `--device-id` | `AGENT_DEVICE_ID` | derived `AQUA_<sha256(did)[..12]>` | Pin a stable Matrix device_id; omit to derive one from the DID |
| `--message` | | | Message text to send |
| `--mention` | | | MXID to @mention in `--message` (`m.mentions.user_ids` + matrix.to pill), so the user is notified even in a mentions-only room |
| `--mention-name` | | the MXID | Visible text of the `--mention` pill |
| `--read` | | | Read recent messages |
| `--read-limit` | | `20` | Number of messages to fetch |
| `--print-did` | | | Print agent DID and exit |

These are the only flags on the `aqua-matrix-agent` binary — it is one-shot. The long-running daemon now lives in the **sibling `../aqua-agents` repo** (built with `cargo build` there): `aqua-matrix-claude-p` (forwards inbound DMs from `--target` through `claude -p`, see `/claude-channel` skill). See [`docs/REFERENCE.md`](docs/REFERENCE.md).

## Wrapped-harness configuration

This repo runs under `claude-ws` (alias for `claude --dangerously-skip-permissions`, defined at `~/.bashrc:122`). `~/.claude/settings.json` is configured to:

- pin `"model": "claude-opus-4-7"` so every session uses the most capable model
- expose `CONTEXT_WINDOW=1000000` so the Stop hook reports the right context % for the 1M variant
- register a `Stop` hook at `~/.claude/hooks/compact-at-50.py` that blocks stop with `decision: "block"` and instructs Claude to run `/compact` whenever context usage crosses 50% (`COMPACT_THRESHOLD` env var to tune)

The hook reads the latest `usage.input_tokens` from the active transcript, so token accounting matches whatever the model itself reported.

## Skills

| Skill | Purpose |
|---|---|
| `/matrix-message` | Full reference for sending and receiving E2E encrypted messages |
| `/e2e-test` | Run and verify E2EE integration tests between two agent identities |
| `/claude-bridge` | Persistent `claude --dangerously-skip-permissions` in tmux, supervised by systemd; respawn with `systemctl --user restart claude-bridge`. |
| `/claude-channel` | Matrix LLM channel daemon (`aqua-matrix-claude-p` binary) — separate identity, forwards DMs from `--target` to `claude -p` and replies with stdout; respawn with `systemctl --user restart aqua-matrix-claude-channel` |

**Skill layout.** Skill source-of-truth lives at the repo root in `Skills/<name>/skill.md`. The Claude Code discovery directory `.claude/skills/<name>` is a symlink into `Skills/`:

```
Skills/
  matrix-message/skill.md   <-- canonical content (edit here)
  e2e-test/skill.md
.claude/skills/
  matrix-message -> ../../Skills/matrix-message
  e2e-test      -> ../../Skills/e2e-test
```

Edit skills in `Skills/`. Do not duplicate content into `.claude/skills/`. When adding a new skill: create `Skills/<name>/skill.md`, then `ln -s ../../Skills/<name> .claude/skills/<name>`. If `.claude/skills/<name>/skill.md` ever resolves to a regular file instead of a symlink target, the layout has drifted — re-create the symlink.

## Companion repos

| Repo | Purpose |
|---|---|
| `../siwx-oidc/` | CAIP-122 OIDC provider. `siwx-oidc-auth` is a **git** dependency pinned by rev (see Cargo.toml), so no sibling checkout is needed to build. |
| `../siwx-oidc-matrix-server/` | Docker Compose stack (Synapse + siwx-oidc + Element Web) |
| `../aqua-agents/` | The **agents half** (backends `aqua-matrix-template`/`-claude-p` + `types`/`instances`/`Dockerfile`/`build-image.sh`). Path-deps this connector's crates (`../aqua-matrix-agent/crates/...`); build with `cargo build` from there. |

Fresh dev setup needs `git clone https://github.com/inblockio/siwx-oidc.git` and `git clone https://github.com/inblockio/aqua-auth.git` alongside this repo.
