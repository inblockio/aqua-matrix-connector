//! Generic Matrix agent daemon.
//!
//! This crate owns the *transport lifecycle* — authenticate via siwx-oidc,
//! connect to Matrix, stream-sync, rotate the client ahead of token expiry,
//! deduplicate inbound messages by a timestamp watermark that persists across
//! rotations AND process restarts (so a DM arriving in the rotation gap, or
//! while the daemon was down, isn't lost), shut down
//! cleanly on SIGTERM/SIGINT, wait out network outages in-process (capped
//! exponential backoff, see `aqua_matrix_agent::net_retry`), and exit after
//! repeated NON-transient connect failures so podman/systemd see a real crash
//! loop. It knows nothing about *what an agent does* with a message.
//!
//! To build a new agent you implement [`MessageHandler`] and call
//! [`run_daemon`]. That's the whole surface — no Matrix types appear in the
//! trait, so a handler author never touches matrix-sdk directly. See
//! `examples/echo_agent.rs` for a complete ~30-line agent.
//!
//! matrix-sdk 0.17's deeply-nested async types overflow rustc's default
//! Send-bound recursion budget when we spawn `client.sync(...)` in a tokio
//! task (the same reason the agent lib raises it).
#![recursion_limit = "256"]
//!
//! The transport (siwx-oidc + Matrix) is intentionally NOT abstracted: this
//! crate's identity is "DID-authenticated, E2EE Matrix agent template," and a
//! `Transport` trait would dilute that. The seam is at the message boundary,
//! not the wire.
//!
//! ## Lifecycle (per client cycle)
//!
//! The outer loop in [`run_daemon`] builds a fresh [`AgentClient`] (which hits
//! the refresh-grant path, preserving `device_id` and the crypto store), then:
//!   1. joins pending invites per its handler's [`InvitePolicy`]: all of
//!      them by default (Legacy), or only those [`invite_decision`] admits,
//!      declining the others (OwnerOnly),
//!   2. sends the handler's one-time `hello()` on the first cycle only,
//!   3. upserts the fleet-registry entry,
//!   4. runs a sync stream + optional periodic tick until the token nears
//!      expiry, then drops the client and loops to rotate.
//!
//! This mirrors the matrix-sdk reality that the `Client` has no public API to
//! swap an access token in place; rotating the whole client ~30 s before expiry
//! is what avoids the `M_UNKNOWN_TOKEN` sync wedge.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::Notify;

use matrix_sdk::{
    config::SyncSettings,
    room::{MessagesOptions, Room},
    ruma::{
        api::client::receipt::create_receipt::v3::ReceiptType,
        events::{
            receipt::ReceiptThread,
            room::{
                member::{MembershipState, StrippedRoomMemberEvent},
                message::{MessageType, OriginalSyncRoomMessageEvent},
            },
            AnySyncMessageLikeEvent, AnySyncTimelineEvent,
        },
        UInt,
    },
};

// Re-export everything a handler crate needs so it can depend on ONLY this
// crate (plus tokio for its `main`). A new agent never imports matrix-sdk.
// ReplyStream / TypingGuard let handlers stream answers and show "typing…".
// MediaHandle / MediaKind ride on [`InboundMedia`] so a handler can name an
// attachment's kind and download it without touching matrix-sdk.
pub use aqua_matrix_agent::{
    classify_connect_error, connect_with_outage_retry, is_transient_network_error,
    is_unknown_token, load_dotenv, ConnectErrorClass, ConnectOutcome, AgentClient, AgentConfig, MediaHandle, MediaKind, ReplyStream,
    ReplyTarget, RoomMention, ThreadReply, TypingGuard, WorkItem, WorkJournal, WorkState,
};
pub use async_trait::async_trait;

use aqua_matrix_agent::PendingInvite;

mod media;

/// Rotate the client `REFRESH_GUARD_SECS` before the access token expires. 30 s
/// gives the refresh-grant round trip + a fresh initial sync ample headroom
/// inside the (typically 300 s) token TTL.
const REFRESH_GUARD_SECS: u64 = 30;
/// Minimum sleep between rotations, so a token that arrived near expiry still
/// gets one full cycle instead of hammering siwx-oidc.
const MIN_CYCLE_SECS: u64 = 15;
/// After this many consecutive NON-transient [`AgentClient::connect`] failures
/// (auth rejected, store/crypto error, fd exhaustion, anything unrecognised),
/// exit so podman/systemd bring up a fresh process and the crash-loop watcher
/// sees it. Network failures (DNS, refused/timed-out connections, TLS
/// handshake, 502/503/504) never count: they are waited out in-process by
/// [`connect_with_outage_retry`], because a restart cannot fix the network and
/// podman's `on-failure` policy has given up mid-outage before (2026-08-08:
/// 78 h dead; 2026-09-24..27: 3,537 exits in three nightly outages).
const MAX_CONNECT_FAILURES: u32 = 3;

/// Events per `/messages` page when [`backfill_missed`] catches up. One page
/// covers the observed gap many times over; the page size only matters when a
/// long downtime has to be walked back.
const BACKFILL_PAGE: u32 = 50;
/// Hard cap on pages walked per room per cycle, so a room whose history is
/// entirely newer than the watermark (a watermark seeded far in the past, a
/// very busy room) cannot turn one cycle start into an unbounded paginate.
/// `BACKFILL_PAGE * BACKFILL_MAX_PAGES` is the most a single cycle reconsiders.
const BACKFILL_MAX_PAGES: usize = 4;
/// Wall-clock budget for the whole backfill scan (all rooms, all pages). On
/// expiry the cycle proceeds with whatever was collected: catching up is
/// best-effort, staying connected is not.
const BACKFILL_TIMEOUT: Duration = Duration::from_secs(30);

/// An inbound attachment (image / audio / voice / video / file), decoded from a
/// Matrix media event for a [`MessageHandler`].
///
/// The metadata is enough to decide *whether* to fetch the bytes; the actual
/// (decrypted) bytes are pulled on demand via
/// [`AgentClient::download_media`](aqua_matrix_agent::AgentClient::download_media)
/// or [`download_media_to_temp`](aqua_matrix_agent::AgentClient::download_media_to_temp),
/// passing [`handle`](Self::handle). All of this without the handler naming a
/// Matrix type — the `MediaSource` is sealed inside the [`MediaHandle`].
pub struct InboundMedia {
    /// Which kind of attachment this is (an `m.audio` with the MSC3245 voice
    /// marker reports [`MediaKind::Voice`], not [`MediaKind::Audio`]).
    pub kind: MediaKind,
    /// The attachment's filename (or the event body when no filename was set).
    pub filename: String,
    /// Declared content-type, when the sender provided one.
    pub mimetype: Option<String>,
    /// Declared size in bytes, when known.
    pub size: Option<u64>,
    /// Playback duration in milliseconds for audio/voice/video, when known.
    pub duration_ms: Option<u64>,
    /// Pixel width for images/video, when known.
    pub width: Option<u64>,
    /// Pixel height for images/video, when known.
    pub height: Option<u64>,
    /// True iff this is a voice message (carries the MSC3245 `voice` marker).
    pub is_voice: bool,
    /// Voice-message amplitude bars (`0..=1024` each), when present.
    pub waveform: Option<Vec<u16>>,
    /// Opaque handle to fetch the bytes; pass to `AgentClient::download_media`.
    pub handle: MediaHandle,
}

/// The kind of call-signaling event observed in the DM.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallSignal {
    /// Legacy 1:1 VoIP invite (`m.call.invite`).
    Invite,
    /// MatrixRTC / Element Call ring (`m.call.notify`, MSC4075) — the signal
    /// Element X emits to make a peer's client show an incoming call.
    Ring,
    /// A call ended (`m.call.hangup`).
    Hangup,
}

/// An inbound call-signaling event, normalized for a [`MessageHandler`].
///
/// **Signaling only.** matrix-sdk carries no WebRTC media, so this tells a
/// handler that a call was rung / invited / ended; it does NOT provide an
/// audio/video stream. Use it to react to a call (notify a human, auto-decline,
/// log, ring back via [`AgentClient::ring_call`](aqua_matrix_agent::AgentClient::ring_call)),
/// not to join media.
#[derive(Clone, Debug)]
pub struct InboundCall {
    /// Which signal this is.
    pub signal: CallSignal,
    /// The call/session id the signal carries.
    pub call_id: String,
    /// The MXID that sent the signal.
    pub sender_mxid: String,
    /// The room the signal arrived in.
    pub room_id: String,
}

/// One inbound message, decoded from Matrix for a [`MessageHandler`].
///
/// Borrowed fields point at the live sync event (or a local owned by
/// [`dispatch`]) for the duration of the `handle_message` call; nothing borrowed
/// here outlives it. A media message (image/audio/voice/video/file) carries
/// [`media`](Self::media) — and `body` then holds the caption text (possibly
/// empty), while the filename and metadata live on the [`InboundMedia`].
pub struct InboundMessage<'a> {
    pub sender_mxid: &'a str,
    // SEAM(aqua-security): user proxy key. `sender_did` is `None` this phase; it
    // is the DID allow/deny key and the anchor for a future user-minted
    // proxy/delegation key. That key may ride here as a new field OR arrive via
    // existing Matrix message artefacts (event signatures, `m.room.member`
    // state, custom content keys) — and Matrix artefacts may well suffice, so no
    // new field is added now. This lives where messages are parsed, not at the
    // container-auth layer.
    pub sender_did: Option<String>,
    pub event_id: &'a str,
    pub room_id: &'a str,
    pub timestamp_ms: u64,
    pub msgtype: &'a str, // "m.text", "m.image", "m.audio", …
    pub body: &'a str,
    /// `Some` for an attachment message; carries the kind/metadata and a handle
    /// to download the (decrypted) bytes. `None` for a plain text message.
    pub media: Option<InboundMedia>,
    /// The thread root when the message was posted in a Matrix thread
    /// (`m.relates_to.rel_type = m.thread`), `None` for a message in the main
    /// timeline. A handler that wants its answer in the same thread sends it
    /// with [`thread_reply`](Self::thread_reply). Set for a
    /// message replayed after a restart too (the journal keeps it).
    pub thread_root: Option<&'a str>,
}

impl InboundMessage<'_> {
    /// Where an answer to this message must go to land in its thread: `Some`
    /// only when the message is in a thread, `None` otherwise (a message outside
    /// any thread is answered exactly as before, with no reply relation). Pass
    /// it to the `*_in_thread_*` sends of [`AgentClient`], which post a genuine
    /// reply inside the thread (`m.in_reply_to` this message, thread root
    /// unchanged) and keep every later chunk of a long answer in the thread.
    pub fn thread_reply(&self) -> Option<ThreadReply> {
        ThreadReply::of(self.room_id, self.event_id, self.thread_root)
    }
}

/// A concrete agent backend. The relay owns the Matrix lifecycle; the handler
/// owns "what to do with a message" and "what to do on each tick".
///
/// All methods are `&self`; the handler is shared (`Arc`) across the sync
/// stream and every spawned task, so keep interior state behind `Mutex`/atomics
/// if you need it. `handle_message` should return quickly — spawn a task for
/// slow work (an LLM call, a subprocess) so the sync stream keeps flowing.
#[async_trait]
pub trait MessageHandler: Send + Sync + 'static {
    /// Logical role for the fleet registry, e.g. `"heartbeat"`, `"claude-channel"`.
    fn role(&self) -> &str;

    /// systemd unit supervising this agent, recorded in the registry entry.
    /// `None` for ad-hoc runs with no supervising unit.
    fn systemd_unit(&self) -> Option<&str> {
        None
    }

    /// Human-readable Matrix profile display name set on first connect, so
    /// people see an alias (e.g. "claude-channel") instead of the raw
    /// DID-derived MXID. Defaults to [`role`](Self::role); override for a
    /// friendlier label.
    fn display_name(&self) -> String {
        self.role().to_string()
    }

    /// Optional path to a local image file set as the agent's Matrix profile
    /// avatar on first connect, mirroring [`display_name`](Self::display_name).
    /// `None` (the default) leaves the avatar untouched, so existing backends
    /// are unaffected. Inside a container this is typically a read-only mount
    /// such as `/agent/avatar.png`.
    fn avatar_path(&self) -> Option<String> {
        None
    }

    /// One-time greeting DM'd to `target` on the first successful connect.
    /// `None` stays silent.
    fn hello(&self, _agent: &AgentClient) -> Option<String> {
        None
    }

    /// Called once the `hello` DM has been CONFIRMED sent (first connect only).
    /// Lets a handler durably record that the greeting was delivered, so a
    /// transient send failure (for example a stale-token first cycle, which is
    /// then fixed by a restart) never advances any "already greeted" state on a
    /// delivery that did not actually land. Default: no-op.
    fn hello_delivered(&self) {}

    /// Whether the agent should INITIATE the DM when no shared room with
    /// `target` exists yet: create the room, invite the peer, and deliver the
    /// `hello` into it, instead of deferring until the peer DMs first.
    ///
    /// Default `false` keeps the long-standing guard: against a programmatic
    /// peer that also creates rooms, both sides `create_dm` and split into two
    /// rooms, breaking Megolm key exchange. Opt in only when the peer is a
    /// human who is NOT expected to DM first (e.g. a freshly deployed
    /// consultant whose served person should simply receive the invite and
    /// greeting).
    fn initiates_dm(&self) -> bool {
        false
    }

    /// Periodic tick interval. `None` (the default) disables the timer; the
    /// daemon then only reacts to inbound messages.
    fn tick_interval(&self) -> Option<Duration> {
        None
    }

    /// Called every [`tick_interval`](Self::tick_interval) (only when it is
    /// `Some`). The default is a no-op.
    async fn on_tick(&self, _agent: &AgentClient, _target: &str) {}

    /// Called once per connect cycle with the cycle's live Client, after the
    /// relay registered its handlers and ran its backfill, before the live
    /// sync starts. An embedding backend attaches per-Client state here (for
    /// example `aqua_messenger_matrix::AgentMessenger::attach`), so it never
    /// builds a second Client on the crypto store. Default: no-op.
    async fn on_cycle_start(&self, _agent: &AgentClient) {}

    /// Called once when the cycle ends (shutdown, rotation, sync end), after
    /// the live sync stopped and BEFORE the relay removes its handlers and
    /// drops the Client. Release every reference to the cycle's Client here
    /// (for example `AgentMessenger::detach`). Default: no-op.
    async fn on_cycle_end(&self) {}

    /// DID/MXID allow-deny SEAM. Default == today's exact behavior (single
    /// target, ASCII-case-insensitive — see [`mxid_authorized`] for why that is
    /// both correct and safe against impersonation). `register_invite_autojoin`
    /// and `dispatch_call` call THIS instead of the inline equality check;
    /// inbound messages go through [`authorize_in_room`](Self::authorize_in_room),
    /// whose default delegates here.
    /// SEAM(aqua-security): this is the white/blacklist hook keyed on DIDs — a
    /// future signature will take `sender_did: Option<&str>` plus a per-template
    /// allow/deny policy object (BOTH an allow-list AND a deny-list); the bool
    /// default stays `{target}` this phase so behavior is unchanged.
    fn authorize(&self, sender_mxid: &str, target: &str) -> bool {
        mxid_authorized(sender_mxid, target)
    }

    /// Room-aware allow SEAM for inbound MESSAGES only. Default == exactly
    /// [`authorize`](Self::authorize): `room_id` is ignored, so a handler that
    /// does not override this behaves byte-for-byte as before. [`dispatch`] and
    /// [`backfill_missed`] call THIS; invite auto-join and call signaling never
    /// do, they stay on `authorize` (target only).
    ///
    /// Override to admit an extra sender inside ONE room only (an external
    /// collaborator in a group room), without widening anything else: such a
    /// sender can never make the agent join a room, become its `m.direct` peer,
    /// or ring it. Keep `target` admitted everywhere (delegate to `authorize`
    /// for it) and compare `room_id` exactly: it is the opaque `!id:server`
    /// form, never an alias or a display name.
    ///
    /// List every room an override admits an extra sender in under
    /// [`bound_rooms`](Self::bound_rooms) too. A room missing there inherits
    /// the single-target assumptions: every admitted sender shares the ONE
    /// inbound [`Watermark`], so a message no newer than one already dispatched
    /// from ANOTHER room is dropped, and backfill does not bring it back; and
    /// the restart paths assume `target` (`replay_inbox` presents a replayed
    /// message as sent by `target`, `drain_deliveries` redelivers into the
    /// `target` DM). Answer room-scoped messages in their room via
    /// `msg.room_id`, and read `msg.sender_mxid`, never `target`, as the author.
    // The default ignores `room_id` by design (see above).
    #[allow(unused_variables)]
    fn authorize_in_room(&self, sender_mxid: &str, room_id: &str, target: &str) -> bool {
        self.authorize(sender_mxid, target)
    }

    /// Rooms in which this handler admits senders other than `target` via
    /// [`authorize_in_room`](Self::authorize_in_room). Default: none, and then
    /// nothing below changes.
    ///
    /// For a room listed here (exact string compare, the opaque `!id:server`
    /// form), and only for those, the relay drops its single-sender,
    /// single-DM assumptions:
    ///  1. the room gets its own inbound [`Watermark`], seeded and persisted
    ///     exactly like the global one (`<store>/inbound-watermark.room.<escaped id>`),
    ///     so a newer message in another room no longer buries an older one
    ///     here, nor the other way round;
    ///  2. a message from a sender other than `target` is journalled with that
    ///     sender, and `replay_inbox` presents it as theirs (or drops it when
    ///     `authorize_in_room` no longer admits them there);
    ///  3. `drain_deliveries` redelivers a journalled reply into the room, never
    ///     into the `target` DM.
    ///
    /// Read once at daemon start for the watermarks (a change takes a
    /// restart), and per invite under [`InvitePolicy::OwnerOnly`], so return
    /// the same list every time.
    fn bound_rooms(&self) -> Vec<String> {
        Vec::new()
    }

    /// How the relay treats room invites, see [`InvitePolicy`]. Default
    /// [`InvitePolicy::Legacy`] keeps today's behaviour byte for byte (every
    /// pending invite joined at cycle start, a live invite joined only from an
    /// inviter [`authorize`](Self::authorize) admits and otherwise ignored,
    /// never declined). Override per consultant from its config, never by a
    /// code default. Consulted at every cycle start and on every live invite,
    /// so return a constant.
    fn invite_policy(&self) -> InvitePolicy {
        InvitePolicy::Legacy
    }

    /// Handle one inbound message from `target` (or from a sender an
    /// [`authorize_in_room`](Self::authorize_in_room) override admits in
    /// `msg.room_id`). The relay has already confirmed the sender and
    /// deduplicated by timestamp watermark, so this fires at most once per
    /// message. Now takes a structured message and returns `Result` so the
    /// relay owns uniform error logging (the relay still never unwinds; it logs
    /// the `Err`).
    async fn handle_message(
        &self,
        agent: &AgentClient,
        target: &str,
        msg: &InboundMessage<'_>,
    ) -> anyhow::Result<()>;

    /// Does this handler take ownership of completing the durable work-journal
    /// item itself (via [`AgentClient::record_reply`]/[`AgentClient::mark_delivered`])?
    ///
    /// Default `false`: the handler answers synchronously inside `handle_message`,
    /// so the relay auto-completes the journal item when `handle_message` returns
    /// `Ok`. Override to `true` for a handler that spawns a detached task (e.g. a
    /// long `claude -p` turn) — `handle_message` returns *before* the answer
    /// exists, so the relay must NOT auto-complete; the handler signals completion
    /// when its task actually finishes. Getting this wrong drops the durable
    /// guarantee (auto-complete erases the inbox item before it is answered).
    fn owns_completion(&self) -> bool {
        false
    }

    /// Handle an inbound call-signaling event (invite / Element-Call ring /
    /// hangup) from `target`, already sender-authorized by the relay. The
    /// default is a no-op, so existing handlers are unaffected.
    ///
    /// **Signaling only** — there is no media stream (see [`InboundCall`]). React
    /// to the call (notify a human, auto-decline, log, ring back via
    /// [`AgentClient::ring_call`](aqua_matrix_agent::AgentClient::ring_call)); you
    /// cannot join audio/video from here. Unlike `handle_message`, a call event is
    /// not deduplicated by the watermark, so a recent signal may re-fire after a
    /// client rotation/restart — keep `on_call` idempotent.
    async fn on_call(&self, _agent: &AgentClient, _target: &str, _call: &InboundCall) {}
}

/// Canonical peer-authorization check: does `sender_mxid` denote the SAME Matrix
/// user as the configured `target`?
///
/// This is the relay's whole firewall: a consultant only auto-joins rooms its
/// bound peer invites it to, and only replies to that peer. Getting the equality
/// wrong in either direction is a security/correctness bug — too strict silently
/// drops the real peer; too loose lets an impostor in.
///
/// **Why ASCII-case-insensitive is CORRECT.** Our peers' MXID localparts encode
/// `did:key` / `did:pkh` identifiers whose base58/hex payload is case-significant
/// at the DID layer, so a configured `target` derived from a mixed-case DID can
/// carry uppercase letters (e.g. `@did-key-zDnaef1WiYi9AX…`). (That is the LEGACY,
/// pre-2026-09 localpart; accounts created since get an opaque, already-lowercase
/// base36 localpart from siwx-oidc, for which the fold is a no-op. Nothing here
/// derives an MXID from a DID: `target` is configured, `sender` is delivered.) But Synapse
/// **canonicalises every MXID localpart to lowercase**: it is what lands in the
/// `sender` / `state_key` of every event the relay sees (verified against the
/// live agents' state stores — every `sender` field is lowercase, including each
/// agent's own `whoami`-resolved `user_id`). So an exact compare of a lowercased
/// `ev.sender` against a mixed-case `target` would reject EVERY message from such
/// a peer. Folding ASCII case closes that gap.
///
/// **Why it does NOT weaken the firewall.** The folding is safe precisely
/// *because* Synapse lowercases localparts: two MXIDs that differ only in ASCII
/// case can never be two DISTINCT accounts — they canonicalise to the same user,
/// so there is no separate "impostor differing only in case" for the fold to
/// admit. The relay never receives an `ev.sender` that still carries uppercase;
/// the only uppercase in play is on the *configured* side (`target`), under the
/// operator's control. We fold **ASCII only** (`eq_ignore_ascii_case`), matching
/// the ASCII-only Matrix localpart grammar and Synapse's ASCII lowercasing — a
/// Unicode case fold could conflate codepoints Synapse keeps distinct, so we
/// deliberately avoid it. Net: the set of accepted senders is exactly `{target}`
/// canonicalised — never broader.
pub fn mxid_authorized(sender_mxid: &str, target: &str) -> bool {
    sender_mxid.eq_ignore_ascii_case(target)
}

/// True for a "near miss": `sender` is NOT authorized under the exact
/// (case-sensitive) compare yet WOULD match `target` case-insensitively. Today
/// this should never fire on a real `ev.sender` (Synapse already lowercased it),
/// so logging it at authorize time turns a previously-silent casing surprise
/// into a visible WARN — the canary that the "Synapse lowercases" assumption
/// (or a `target` typo) has broken.
fn is_case_only_mismatch(sender_mxid: &str, target: &str) -> bool {
    sender_mxid != target && sender_mxid.eq_ignore_ascii_case(target)
}

/// Emit a WARN when an inbound `kind` ("message" / "invite" / "call") is dropped
/// from a sender that is a case-only near-miss of `target`. With the default
/// `authorize` (which folds case) this branch is unreachable — a near-miss IS
/// authorized — so the only way to reach it is a handler that OVERRODE
/// `authorize` to compare case-sensitively. Logging it makes such a silent
/// casing-mismatch drop visible instead of invisible, satisfying the "never
/// silent again" requirement regardless of the handler's policy.
///
/// Takes `role` (not the handler) so the call sites can pass `handler.role()`
/// without wrestling the `Arc<H>` they hold into a `&H`.
fn warn_on_case_only_drop(sender_mxid: &str, target: &str, role: &str, kind: &str) {
    if is_case_only_mismatch(sender_mxid, target) {
        tracing::warn!(
            "{role}: dropped {kind} from {sender_mxid:?}: it matches target {target:?} only \
             up to ASCII case, but this handler's authorize() rejected it. A peer whose \
             MXID differs from the configured target only in case is being IGNORED — \
             check the target casing."
        );
    }
}

/// Validate the configured `target` at startup and log loudly on anything that
/// would make the firewall silently misbehave. Non-fatal by design: a consultant
/// with a slightly-off target should still come up (and stay observable) rather
/// than crash-loop, but the operator gets an unmistakable WARN.
///
/// Checks, in order:
///  1. Structural: a Matrix user ID is `@localpart:server`. A `target` missing
///     the leading `@` or the `:server` is malformed and will match nothing.
///  2. Canonical casing: Synapse delivers `ev.sender` lowercased, so a `target`
///     whose localpart carries uppercase can ONLY ever match via the
///     case-insensitive fold. That still works, but it means the configured form
///     differs from what the server delivers — worth surfacing so a genuine typo
///     isn't mistaken for the expected DID mixed-casing.
///
/// Returns `true` iff the target is well-formed (callers may log/proceed
/// regardless; the bool is for tests and future fail-closed policies).
pub fn validate_target(target: &str, role: &str) -> bool {
    let well_formed = match target.split_once(':') {
        Some((user, server)) => {
            target.starts_with('@') && user.len() > 1 && !server.is_empty()
        }
        None => false,
    };
    if !well_formed {
        tracing::warn!(
            "{role}: configured target {target:?} is not a well-formed Matrix user ID \
             (@localpart:server); the relay will authorize NO sender against it and the \
             consultant will silently reply to no one — check AGENT_TARGET / .target"
        );
        return false;
    }
    // Localpart is everything between '@' and the first ':'.
    let localpart = &target[1..target.find(':').unwrap_or(target.len())];
    if localpart.chars().any(|c| c.is_ascii_uppercase()) {
        tracing::warn!(
            "{role}: configured target {target:?} has an UPPERCASE localpart, but Synapse \
             canonicalises MXIDs to lowercase, so inbound events arrive lowercased. \
             Authorization still works (it folds ASCII case), but the configured form \
             differs from the delivered form — confirm this is the intended DID casing \
             and not a typo. Canonical (delivered) form: {:?}",
            target.to_ascii_lowercase()
        );
    }
    true
}

/// Run the agent daemon forever: connect, serve, rotate, repeat. Returns on
/// SIGTERM/SIGINT; otherwise only ends by `std::process::exit` after
/// [`MAX_CONNECT_FAILURES`] consecutive NON-transient connect failures (so the
/// supervisor restarts a clean process). Network outages are waited out.
pub async fn run_daemon<H: MessageHandler>(config: AgentConfig, target: &str, handler: H) {
    let handler = Arc::new(handler);
    let target = Arc::new(target.to_string());

    tracing::info!(
        "{} daemon starting (target: {}, sync: stream, refresh-guard: {}s)",
        handler.role(),
        target,
        REFRESH_GUARD_SECS,
    );

    // Validate the configured peer at startup so a malformed or non-canonical
    // target is surfaced LOUDLY once, rather than manifesting as a consultant
    // that silently replies to no one. Non-fatal: we log and continue.
    validate_target(&target, handler.role());

    // Logged only when not the default, so a Legacy daemon's output is
    // unchanged.
    if handler.invite_policy() == InvitePolicy::OwnerOnly {
        tracing::info!(
            "{}: invite policy owner_only (join invites from the target or into a bound room, decline the rest)",
            handler.role()
        );
    }

    // The inbound-message dedupe watermark lives ACROSS cycles AND restarts:
    // loaded from `<store>/inbound-watermark` here (seeded to "now" only when
    // the file is absent or unparsable) and persisted by [`dispatch`] on every
    // advance. It records the last message actually DISPATCHED, never the last
    // one synced, which is what lets `backfill_missed` (called at the top of
    // every cycle) tell "already answered" from "synced past, never handled".
    // The three `sync_once` calls below all run before any handler exists, so
    // without that backfill everything they consume is lost for good: the
    // rotation gap every cycle, and the whole of any downtime.
    //
    // The cross-restart persistence extends the same guarantee to process
    // restarts (fatal exit after MAX_CONNECT_FAILURES, `systemctl restart`,
    // host reboot): the next process resumes from the last processed message
    // instead of re-seeding to "now" and silently skipping everything that
    // was delivered while the daemon was down.
    //
    // Each of the handler's `bound_rooms` gets a watermark of its own, loaded
    // and seeded the same way from its own file; with none (the default) this
    // is exactly the one global watermark above, and no other file is touched.
    let bound_rooms = handler.bound_rooms();
    let watermark = Arc::new(InboundWatermarks::load_or_seed(&config.store_dir, &bound_rooms));

    // Durable work-journal: the inbox+outbox that makes every accepted message a
    // promise (answered-or-errored, delivery confirmed) across restarts AND token
    // rotation. The watermark stops sync from re-delivering an already-seen event;
    // the journal is what guarantees an accepted event is actually *completed*
    // (answered + delivered) — it persists `Pending` (needs the handler to run)
    // and `ToDeliver { text }` (answer produced, delivery owed) until done.
    // `recycle` lets a handler request an immediate reconnect so a
    // journalled-but-undelivered reply is redelivered on a fresh token in seconds,
    // not at the next scheduled rotation.
    let journal = Arc::new(WorkJournal::load_or_empty(&config.store_dir));
    let recycle = Arc::new(Notify::new());
    let mut replay_pending = true;

    // Trap SIGTERM/SIGINT once and fan it out via a Notify so every cycle can
    // unwind cleanly. `podman stop`/`systemctl stop` send SIGTERM and SIGKILL
    // after a grace period; handling it lets us abort the in-flight sync and
    // return from `run_daemon` (so `main` exits 0) well before the SIGKILL.
    // SIGINT (Ctrl-C) is treated identically for local runs.
    let shutdown = Arc::new(Notify::new());
    spawn_shutdown_listener(shutdown.clone());

    let mut first_cycle = true;
    loop {
        // Every (re)connect, including the scheduled token rotation, goes
        // through the outage-aware loop. A network failure waits in-process
        // (one WARN on entry, a reminder every 5 min, one INFO on recovery);
        // a failed attempt builds no long-lived Client (no handlers are
        // registered before `run_cycle`), so waiting accumulates no fds.
        // `shutdown.notified()` is raced against every attempt and backoff
        // sleep; a permit stored by `notify_one` is observed on first poll.
        let mut agent = match connect_with_outage_retry(
            &config,
            handler.role(),
            MAX_CONNECT_FAILURES,
            shutdown.notified(),
        )
        .await
        {
            ConnectOutcome::Connected(a) => a,
            ConnectOutcome::Shutdown => {
                tracing::info!("{}: received SIGTERM while connecting; shutting down", handler.role());
                return;
            }
            ConnectOutcome::Fatal(_) => {
                tracing::error!(
                    "{}: {MAX_CONNECT_FAILURES} consecutive connect failures (non-transient); exiting so the supervisor restarts a clean process",
                    handler.role(),
                );
                std::process::exit(1);
            }
        };

        // Sync once first so a pending invite is actually visible: right after
        // connect the initial sync may not yet carry an invite the peer sent
        // moments earlier, and `join_invited_rooms` would then join nothing.
        //
        // `_nowait` (timeout=0), like the settle sync below and `connect`'s
        // own initial sync: no handler is registered yet, so a long-poll here
        // only holds an inbound DM back until `backfill_missed` runs. With the
        // default 30 s long-poll these three syncs kept every cycle deaf for up
        // to ~90 s (fleet average 65-78 s, 26-30 % of wall time, measured
        // 2026-09-25); see `aqua_matrix_agent::catch_up_sync_settings`.
        if let Err(e) = agent.sync_once_nowait().await {
            tracing::warn!("{}: pre-join sync_once failed: {e:#}", handler.role());
        }

        // Join pending invites, then record each joined room as the DM with our
        // peer. A freshly connected client has empty `m.direct` and an
        // unpopulated member list, so without this the first outbound message
        // (the hello below) fails to resolve the shared room and `create_dm`
        // spawns a DUPLICATE — which, against a programmatic peer, splits the two
        // sides into separate rooms and breaks Megolm key exchange (in
        // production it leaves stray empty rooms). The peer is the only party
        // that DMs us, so any room it invited us to IS the DM room. Which
        // invites are joined is the handler's `invite_policy`: Legacy (the
        // default) joins every one, as before R17; OwnerOnly joins only those
        // `invite_decision` admits and declines the rest (R17, 2026-10-03: a
        // stranger's invite made a consultant join a test room here).
        accept_pending_invites(&agent, handler.as_ref(), &target).await;

        // One sync so the peer's device keys are known before we encrypt the
        // hello (otherwise the hello is undecryptable on their side until the
        // next round-trip). Best-effort.
        if let Err(e) = agent.sync_once_nowait().await {
            tracing::warn!("{}: settle sync_once failed: {e:#}", handler.role());
        }

        // Attach the durable journal + recycle signal so a handler running on a
        // clone of this client can record/complete its replies durably.
        agent.attach_durability(journal.clone(), recycle.clone());

        // Redeliver any answer/error produced but not confirmed delivered (a
        // token-rotation failure last cycle, or a prior crash) — now on this
        // cycle's fresh token. Each confirmed send clears its journal entry; a
        // still-failing one stays for the next cycle. This is the outbound half of
        // the promise: a reply can never be silently dropped.
        drain_deliveries(&agent, &target, &journal, handler.role(), &bound_rooms).await;

        // Once per process: replay inbound messages that were accepted but never
        // answered (crash/restart mid-turn). The watermark prevents sync from
        // re-delivering them, so the journal is the only thing that can — this is
        // the inbox promise surviving a restart.
        if replay_pending {
            replay_pending = false;
            replay_inbox(&agent, &target, &handler, &journal).await;
        }

        let now = unix_now_secs();
        let ttl = agent
            .expires_at_unix()
            .saturating_sub(now)
            .saturating_sub(REFRESH_GUARD_SECS)
            .max(MIN_CYCLE_SECS);
        let refresh_deadline = tokio::time::Instant::now() + Duration::from_secs(ttl);
        tracing::info!(
            "{}: client cycle starting (token ttl {}s, rotating in {}s)",
            handler.role(),
            agent.expires_at_unix().saturating_sub(now),
            ttl,
        );

        if first_cycle {
            // Publish a human-readable alias before anything else, so the hello
            // DM and registry entry surface under a readable name rather than
            // the DID-derived MXID. Best-effort: never block startup on it.
            let alias = handler.display_name();
            if let Err(e) = agent.set_display_name(&alias).await {
                tracing::warn!("{}: set display name failed: {e:#}", handler.role());
            } else {
                tracing::info!("{}: display name set to {:?}", handler.role(), alias);
            }
            // Set the profile avatar the same way: best-effort, never blocks
            // startup. set_avatar is idempotent (skips re-upload when unchanged).
            if let Some(avatar) = handler.avatar_path() {
                match agent.set_avatar(std::path::Path::new(&avatar)).await {
                    Ok(()) => tracing::info!("{}: avatar set from {:?}", handler.role(), avatar),
                    Err(e) => tracing::warn!("{}: set avatar failed: {e:#}", handler.role()),
                }
            }
            if let Some(hello) = handler.hello(&agent) {
                // Only greet into an EXISTING DM room. If none resolves yet (the
                // peer's invite hasn't been synced/joined), sending would
                // `create_dm` a stray duplicate room and pollute m.direct — skip
                // it; the auto-join handler will pick up the real room and the
                // first real exchange establishes Megolm there anyway.
                match agent.dm_room_id(&target).await {
                    Ok(Some(_)) => {
                        if let Err(e) = agent.send_dm(&target, &hello).await {
                            tracing::warn!("{}: hello send failed: {e:#}", handler.role());
                        } else {
                            // Greeting confirmed delivered: let the handler commit
                            // any "already greeted" state now, not on a failed send.
                            handler.hello_delivered();
                        }
                    }
                    _ if handler.initiates_dm() => {
                        // Opt-in (human peer that never DMs first): initiate the
                        // connection ourselves. `send_dm` resolves-or-creates the
                        // DM room (create_dm + m.direct mark, see ensure_dm_room),
                        // so this one call creates the room, invites the peer and
                        // delivers the greeting into it. On failure the greeted
                        // marker is not committed, so the next process start
                        // retries exactly like the deferred path.
                        tracing::info!(
                            "{}: no DM room yet; initiating DM (create room + invite peer)",
                            handler.role()
                        );
                        match agent.send_dm(&target, &hello).await {
                            Ok(_) => handler.hello_delivered(),
                            Err(e) => tracing::warn!(
                                "{}: initiate-DM hello failed (retries next process start): {e:#}",
                                handler.role()
                            ),
                        }
                    }
                    _ => tracing::info!(
                        "{}: no DM room yet; deferring hello (auto-join will converge)",
                        handler.role()
                    ),
                }
            }
            first_cycle = false;
        }

        // Upsert the fleet-registry entry on every cycle start so a freshly
        // rotated session re-announces itself promptly. Best-effort: never let a
        // registry failure perturb the daemon.
        if let Err(e) = agent
            .update_registry(handler.role(), handler.systemd_unit())
            .await
        {
            tracing::warn!("{}: registry update failed: {e:#}", handler.role());
        }

        let exit = run_cycle(
            &agent,
            &target,
            &handler,
            refresh_deadline,
            watermark.clone(),
            journal.clone(),
            &recycle,
            &shutdown,
        )
        .await;
        if exit == "shutdown" {
            // `run_cycle` already aborted the in-flight sync task before
            // returning the sentinel, so nothing is left dangling. Return so
            // `main` falls through and the process exits 0 before SIGKILL.
            tracing::info!("{}: received SIGTERM; shutting down", handler.role());
            return;
        }
        tracing::info!("{}: cycle ended ({exit}); reconnecting", handler.role());
    }
}

/// Spawn a detached task that awaits SIGTERM or SIGINT and then notifies
/// `shutdown`. Whichever signal fires first triggers the same clean shutdown
/// path; subsequent signals are irrelevant (we're already unwinding).
/// If installing a handler fails we log and leave that signal untrapped rather
/// than abort startup — the other signal (and systemd's SIGKILL) still apply.
fn spawn_shutdown_listener(shutdown: Arc<Notify>) {
    use tokio::signal::unix::{signal, SignalKind};
    tokio::spawn(async move {
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!("failed to install SIGTERM handler: {e:#}");
                return;
            }
        };
        let mut sigint = match signal(SignalKind::interrupt()) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!("failed to install SIGINT handler: {e:#}");
                return;
            }
        };
        tokio::select! {
            _ = sigterm.recv() => tracing::info!("SIGTERM received"),
            _ = sigint.recv() => tracing::info!("SIGINT received"),
        }
        // `notify_one` both wakes a waiter that's already parked AND stores a
        // permit if none is, so a cycle that hasn't yet reached its
        // `notified()` await still observes shutdown on its next call. Exactly
        // one cycle runs at a time, so a single permit suffices.
        shutdown.notify_one();
    });
}

/// Run one client cycle: register handlers, sync until the rotation deadline
/// (or sync end, or shutdown), then abort the sync task and report why it ended.
///
/// `watermark` is the cross-cycle inbound-message dedupe key (one per bound
/// room plus the global one, see [`InboundWatermarks`]), owned by
/// [`run_daemon`] and passed in (not created here). It is loaded once at
/// daemon start from its file in the store dir (falling back to "now" when no
/// usable file exists, so only the very first run ignores pre-startup
/// backlog); every cycle reuses the SAME watermark, so a message that arrived
/// while this process was not listening (ts > watermark) is dispatched exactly
/// once while already-seen messages (ts <= watermark) stay skipped.
/// [`dispatch`] still advances it monotonically (and persists each advance).
///
/// Carrying the watermark is necessary but NOT sufficient, which is what
/// [`backfill_missed`] is for: the rotation-gap re-delivery this used to rely
/// on lands in `connect`'s own `sync_once`, before any handler is registered,
/// so it never reaches [`dispatch`]. See that function for the measurement.
///
/// `shutdown` is fired by the daemon's SIGTERM/SIGINT listener; observing it
/// returns the `"shutdown"` sentinel so [`run_daemon`] can exit cleanly.
#[allow(clippy::too_many_arguments)]
async fn run_cycle<H: MessageHandler>(
    agent: &AgentClient,
    target: &Arc<String>,
    handler: &Arc<H>,
    refresh_deadline: tokio::time::Instant,
    watermark: Arc<InboundWatermarks>,
    journal: Arc<WorkJournal>,
    recycle: &Notify,
    shutdown: &Notify,
) -> &'static str {
    // Collect every per-cycle event-handler handle so we can REMOVE them at cycle
    // end (see teardown below). matrix-sdk stores each handler closure inside the
    // Client, and each closure captures an `agent.clone()` — an Arc clone of that
    // same Client. That is a strong reference cycle: without removal the old Client
    // never drops on reconnect, leaking its four SQLite connection pools every
    // cycle until the fd count trips EMFILE and the connect-failure circuit breaker.
    let mut handles: Vec<matrix_sdk::event_handler::EventHandlerHandle> = Vec::new();
    // Kept for the backfill below: `register_handler` takes ownership of both.
    let backfill_watermark = watermark.clone();
    let backfill_journal = journal.clone();
    handles.push(register_handler(
        agent.clone(),
        target.clone(),
        handler.clone(),
        watermark,
        journal,
    ));
    // Surface inbound call signaling (invite / Element-Call ring / hangup) to the
    // handler's `on_call`. Separate from `register_handler` because call events
    // are distinct event types, not room messages.
    handles.extend(register_call_handler(
        agent.clone(),
        target.clone(),
        handler.clone(),
    ));
    // Auto-join invites as they arrive on the sync stream (not only at cycle
    // start), so an invite the peer sends mid-cycle — or just after connect,
    // before the startup join sees it — is still joined and recorded as the DM.
    handles.push(register_invite_autojoin(
        agent.clone(),
        target.clone(),
        handler.clone(),
    ));

    // Catch up BEFORE the live stream starts, so anything the handler-less syncs
    // in `run_daemon` swallowed is answered in arrival order ahead of new
    // traffic. Handlers are already registered above, so a message that the
    // live sync also delivers is de-duplicated by the watermark and the
    // journal rather than answered twice. Bounded by `BACKFILL_TIMEOUT`;
    // `handle_message` spawns its own task per message, so a slow answer
    // cannot hold the cycle here.
    backfill_missed(
        agent,
        target,
        handler,
        &backfill_watermark,
        &backfill_journal,
    )
    .await;

    // Cycle seam: the handler may attach per-Client state now (the live
    // Client is fully set up; handlers are registered, backfill ran).
    handler.on_cycle_start(agent).await;

    let sync_client = agent.client().clone();
    // Reload the OlmMachine if another Client wrote the shared crypto store
    // since this one last did (the live loop below syncs directly, not through
    // `AgentClient::sync_once`). See `reload_olm_if_store_changed`.
    aqua_matrix_agent::reload_olm_if_store_changed(&sync_client).await;
    let mut sync_task = tokio::spawn(async move { sync_client.sync(SyncSettings::default()).await });

    let exit = match handler.tick_interval() {
        Some(interval) => {
            let mut tick = tokio::time::interval(interval);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip the immediate first tick — the hello (or the previous cycle's
            // last tick) just went out; let the operator see the real cadence.
            tick.tick().await;
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.notified() => break "shutdown",
                    _ = recycle.notified() => break "recycle",
                    _ = tokio::time::sleep_until(refresh_deadline) => break "refresh-deadline",
                    res = &mut sync_task => {
                        log_sync_end(res);
                        break "sync-ended";
                    }
                    _ = tick.tick() => {
                        handler.on_tick(agent, target).await;
                    }
                }
            }
        }
        None => {
            tokio::select! {
                biased;
                _ = shutdown.notified() => "shutdown",
                _ = recycle.notified() => "recycle",
                _ = tokio::time::sleep_until(refresh_deadline) => "refresh-deadline",
                res = &mut sync_task => {
                    log_sync_end(res);
                    "sync-ended"
                }
            }
        }
    };

    // If the sync task already completed (its `res = &mut sync_task` arm fired —
    // e.g. sync() returned on a 401), it MUST NOT be awaited again: polling a
    // finished JoinHandle panics ("JoinHandle polled after completion"). Guard on
    // is_finished() so we only abort+await while it's still running (the
    // shutdown / refresh-deadline / tick exits). A finished handle is just
    // dropped — its result was already logged by the sync-ended arm.
    if !sync_task.is_finished() {
        sync_task.abort();
        let _ = sync_task.await;
    }

    // Cycle seam: the handler releases its references to this cycle's Client
    // before the handlers are removed and the Client is dropped.
    handler.on_cycle_end().await;

    // Break the Client<->handler reference cycle: removing each handler drops the
    // stored closure (and the Arc clone of the Client it captured), so once this
    // cycle's `agent` clones fall out of scope the underlying Client — and its
    // open SQLite file handles — are finally freed instead of leaking into the
    // next cycle. (matrix-sdk has no "remove all"; we remove the handles we kept.)
    for handle in handles {
        agent.client().remove_event_handler(handle);
    }
    exit
}

fn log_sync_end(res: Result<matrix_sdk::Result<()>, tokio::task::JoinError>) {
    match res {
        Ok(Ok(_)) => tracing::warn!("matrix sync returned Ok (unexpected)"),
        Ok(Err(e)) => tracing::warn!("matrix sync error: {e:#}"),
        Err(e) => tracing::warn!("matrix sync task join error: {e:#}"),
    }
}

/// How the relay treats room invites ([`MessageHandler::invite_policy`]).
/// A per-consultant config switch: the default is the pre-R17 behaviour, and a
/// fleet-wide change is made by flipping configs, never this default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum InvitePolicy {
    /// The behaviour before R17, unchanged: at cycle start every pending
    /// invite is joined, whoever sent it ([`AgentClient::join_invited_rooms`]),
    /// and recorded as the DM with `target`; the live auto-join joins an
    /// invite whose inviter passes `authorize` and ignores every other one
    /// (left pending, never declined).
    #[default]
    Legacy,
    /// R17: join an invite from an inviter `authorize` admits or into one of
    /// the handler's own [`bound_rooms`](MessageHandler::bound_rooms), decline
    /// every other one (one fixed INFO line each), and leave one with an
    /// unknown inviter pending. Same rule at cycle start and live
    /// ([`invite_decision`]).
    OwnerOnly,
}

/// What the relay does with one invite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InviteDecision {
    /// Join (then `mark_dm`, which refuses anything but a true 1:1 with
    /// `target`).
    Join,
    /// [`InvitePolicy::OwnerOnly`] only: decline (leave the invited room).
    Decline,
    /// The inviter is not known locally: neither join nor decline on a guess.
    Undecided,
    /// [`InvitePolicy::Legacy`] live auto-join only: an inviter `authorize`
    /// rejects is ignored, the invite stays pending, never declined (the next
    /// cycle start joins it, as before R17).
    Ignore,
}

/// The [`InvitePolicy::OwnerOnly`] invite rule, shared by its cycle-start join
/// and its live auto-join: join an invite whose inviter passes
/// `handler.authorize(inviter, target)` or whose `room_id` is one of the
/// handler's own [`bound_rooms`](MessageHandler::bound_rooms) (exact compare,
/// the opaque `!id:server` form), decline every other invite, and leave one
/// with an unknown inviter alone (bound room or not). Deliberately
/// `authorize`, never `authorize_in_room`: a room-scoped sender must never
/// make the agent join a room its config does not bind, and a join is
/// followed by `mark_dm(.., target)`.
pub fn invite_decision<H: MessageHandler + ?Sized>(
    handler: &H,
    room_id: &str,
    inviter: Option<&str>,
    target: &str,
) -> InviteDecision {
    match inviter {
        None => InviteDecision::Undecided,
        Some(inviter) if handler.authorize(inviter, target) => InviteDecision::Join,
        Some(_) if handler.bound_rooms().iter().any(|r| r == room_id) => InviteDecision::Join,
        Some(_) => InviteDecision::Decline,
    }
}

/// The live auto-join's decision for one invite event, per the handler's
/// [`InvitePolicy`]. Legacy is the pre-R17 check unchanged (`authorize`
/// admits: join; anyone else: ignore, never decline); OwnerOnly is
/// [`invite_decision`].
fn live_invite_decision<H: MessageHandler + ?Sized>(
    handler: &H,
    room_id: &str,
    inviter: &str,
    target: &str,
) -> InviteDecision {
    match handler.invite_policy() {
        InvitePolicy::Legacy if handler.authorize(inviter, target) => InviteDecision::Join,
        InvitePolicy::Legacy => InviteDecision::Ignore,
        InvitePolicy::OwnerOnly => invite_decision(handler, room_id, Some(inviter), target),
    }
}

/// The INFO line for a declined invite (one per invite, both paths). Kept in
/// one place: the canary greps for it.
fn declined_invite_line(role: &str, room_id: &str, inviter: &str) -> String {
    format!("{role}: declined invite to {room_id} from {inviter} (inviter not authorized)")
}

/// The [`AgentClient`] calls the cycle-start invite handling makes. A seam so
/// a test can prove which calls each [`InvitePolicy`] makes without a
/// homeserver; production is [`AgentClient`], by plain delegation.
#[async_trait]
trait InviteOps: Send + Sync {
    async fn join_invited_rooms(&self) -> anyhow::Result<Vec<String>>;
    async fn pending_invites(&self) -> Vec<PendingInvite>;
    async fn join_invited_room(&self, room_id: &str) -> anyhow::Result<()>;
    async fn decline_invite(&self, room_id: &str) -> anyhow::Result<()>;
    async fn mark_dm(&self, room_id: &str, target: &str) -> anyhow::Result<()>;
}

#[async_trait]
impl InviteOps for AgentClient {
    async fn join_invited_rooms(&self) -> anyhow::Result<Vec<String>> {
        AgentClient::join_invited_rooms(self).await
    }
    async fn pending_invites(&self) -> Vec<PendingInvite> {
        AgentClient::pending_invites(self).await
    }
    async fn join_invited_room(&self, room_id: &str) -> anyhow::Result<()> {
        AgentClient::join_invited_room(self, room_id).await
    }
    async fn decline_invite(&self, room_id: &str) -> anyhow::Result<()> {
        AgentClient::decline_invite(self, room_id).await
    }
    async fn mark_dm(&self, room_id: &str, target: &str) -> anyhow::Result<()> {
        AgentClient::mark_dm(self, room_id, target).await
    }
}

/// Cycle start: act on the pending invites per the handler's
/// [`InvitePolicy`], then record each joined room as the DM with our peer.
async fn accept_pending_invites<O, H>(agent: &O, handler: &H, target: &str)
where
    O: InviteOps + ?Sized,
    H: MessageHandler + ?Sized,
{
    match handler.invite_policy() {
        // Pre-R17 main, unchanged: join EVERY pending invite, whoever sent it.
        InvitePolicy::Legacy => match agent.join_invited_rooms().await {
            Ok(joined) => {
                for room_id in &joined {
                    if let Err(e) = agent.mark_dm(room_id, target).await {
                        tracing::warn!("{}: mark_dm({room_id}) failed: {e:#}", handler.role());
                    } else {
                        tracing::info!("{}: marked joined room {room_id} as DM with peer", handler.role());
                    }
                }
            }
            Err(e) => tracing::warn!("{}: join_invited_rooms failed: {e:#}", handler.role()),
        },
        // R17: only the invites `invite_decision` admits are joined, the same
        // rule as the live `register_invite_autojoin`; the others are declined.
        InvitePolicy::OwnerOnly => {
            for room_id in &join_authorized_invites(agent, handler, target).await {
                if let Err(e) = agent.mark_dm(room_id, target).await {
                    tracing::warn!("{}: mark_dm({room_id}) failed: {e:#}", handler.role());
                } else {
                    tracing::info!("{}: marked joined room {room_id} as DM with peer", handler.role());
                }
            }
        }
    }
}

/// [`InvitePolicy::OwnerOnly`] cycle-start half of the invite rule: act on
/// every pending invite per [`invite_decision`] and return the rooms joined.
async fn join_authorized_invites<O, H>(agent: &O, handler: &H, target: &str) -> Vec<String>
where
    O: InviteOps + ?Sized,
    H: MessageHandler + ?Sized,
{
    let role = handler.role();
    let mut joined = Vec::new();
    for inv in agent.pending_invites().await {
        let room_id = inv.room_id.as_str();
        match (invite_decision(handler, room_id, inv.inviter.as_deref(), target), inv.inviter.as_deref()) {
            (InviteDecision::Join, inviter) => match agent.join_invited_room(room_id).await {
                Ok(()) => {
                    tracing::info!("{role}: joined invited room {room_id} from {}", inviter.unwrap_or("?"));
                    joined.push(inv.room_id.clone());
                }
                Err(e) => tracing::warn!("{role}: joining invited room {room_id} failed: {e:#}"),
            },
            (InviteDecision::Decline, Some(inviter)) => {
                warn_on_case_only_drop(inviter, target, role, "invite");
                match agent.decline_invite(room_id).await {
                    Ok(()) => tracing::info!("{}", declined_invite_line(role, room_id, inviter)),
                    Err(e) => tracing::warn!(
                        "{role}: declining the invite to {room_id} from {inviter} failed: {e:#}"
                    ),
                }
            }
            (InviteDecision::Decline, None) | (InviteDecision::Undecided, _) => tracing::info!(
                "{role}: invite to {room_id} left pending: inviter unknown (not joined, not declined)"
            ),
            // `invite_decision` never ignores (that is the Legacy live path).
            (InviteDecision::Ignore, _) => tracing::info!(
                "{role}: invite to {room_id} left pending (not joined, not declined)"
            ),
        }
    }
    joined
}

/// Continuously auto-join rooms we are invited to (and record them as the DM
/// with our peer), so the daemon converges on the SAME room the peer created
/// rather than `create_dm` later spawning a duplicate. Registered on the sync
/// stream so it fires whenever an invite arrives, not just at cycle start.
fn register_invite_autojoin<H: MessageHandler>(
    agent: AgentClient,
    target: Arc<String>,
    handler: Arc<H>,
) -> matrix_sdk::event_handler::EventHandlerHandle {
    let own = agent.user_id().to_string();
    let role = handler.role().to_string();
    agent.client().add_event_handler({
        let agent = agent.clone();
        move |ev: StrippedRoomMemberEvent, room: Room| {
            let agent = agent.clone();
            let target = target.clone();
            let role = role.clone();
            let handler = handler.clone();
            let own = own.clone();
            async move {
                // Only act on an invite addressed to us.
                if ev.state_key.as_str() != own
                    || ev.content.membership != MembershipState::Invite
                {
                    return;
                }
                // Invite auto-join is intentionally narrowed to the target only
                // (was: any inviter) — the default `authorize` keeps the
                // case-insensitive single-peer check. Safe under the strict
                // single-peer DM design; messaging/dispatch behavior unchanged.
                // Deliberately `authorize`, never `authorize_in_room`: a
                // room-scoped sender must never make the agent join a room, and
                // a join here is followed by `mark_dm(.., target)`, which would
                // also make that room the agent's `m.direct` DM with its peer.
                // Which invites are joined is the handler's `invite_policy`
                // (`live_invite_decision`): Legacy (the default) ignores any
                // other inviter's invite, as before R17; OwnerOnly also joins
                // one into a bound room and declines the rest (R17), instead of
                // leaving them pending for the next cycle start to reconsider.
                let inviter = ev.sender.as_str();
                let invited_room = room.room_id().to_string();
                match live_invite_decision(handler.as_ref(), &invited_room, inviter, &target) {
                    InviteDecision::Join => {}
                    // Legacy: pre-R17 main, unchanged.
                    InviteDecision::Ignore => {
                        warn_on_case_only_drop(inviter, &target, handler.role(), "invite");
                        return;
                    }
                    InviteDecision::Decline => {
                        warn_on_case_only_drop(inviter, &target, handler.role(), "invite");
                        let room_id = invited_room.as_str();
                        match room.leave().await {
                            Ok(()) => tracing::info!("{}", declined_invite_line(&role, room_id, inviter)),
                            Err(e) => tracing::warn!(
                                "{role}: declining the invite to {room_id} from {inviter} failed: {e:#}"
                            ),
                        }
                        return;
                    }
                    // The sender of a live invite event is always known.
                    InviteDecision::Undecided => return,
                }
                match room.join().await {
                    Ok(()) => {
                        let room_id = room.room_id().to_string();
                        tracing::info!("{role}: auto-joined invited room {room_id}");
                        if let Err(e) = agent.mark_dm(&room_id, &target).await {
                            tracing::warn!("{role}: mark_dm({room_id}) after auto-join failed: {e:#}");
                        }
                    }
                    Err(e) => tracing::warn!("{role}: auto-join failed: {e:#}"),
                }
            }
        }
    })
}

fn register_handler<H: MessageHandler>(
    agent: AgentClient,
    target: Arc<String>,
    handler: Arc<H>,
    watermark: Arc<InboundWatermarks>,
    journal: Arc<WorkJournal>,
) -> matrix_sdk::event_handler::EventHandlerHandle {
    agent.client().add_event_handler({
        let agent = agent.clone();
        move |ev: OriginalSyncRoomMessageEvent, room: Room| {
            let agent = agent.clone();
            let target = target.clone();
            let handler = handler.clone();
            let watermark = watermark.clone();
            let journal = journal.clone();
            async move {
                dispatch(ev, room, &agent, &target, &handler, &watermark, &journal).await;
            }
        }
    })
}

/// Install sync handlers for the three call-signaling events we care about:
/// legacy `m.call.invite`/`m.call.hangup` and the MatrixRTC `m.call.notify`
/// (MSC4075) ring that Element Call emits. Each is authorized by sender and
/// forwarded to [`MessageHandler::on_call`]. (Signaling only — no media.)
// `m.call.notify` is deprecated in ruma in favour of `m.rtc.notification`, but
// it is still what current Element clients emit, so we read it deliberately.
#[allow(deprecated)]
fn register_call_handler<H: MessageHandler>(
    agent: AgentClient,
    target: Arc<String>,
    handler: Arc<H>,
) -> Vec<matrix_sdk::event_handler::EventHandlerHandle> {
    use matrix_sdk::ruma::events::call::{
        hangup::OriginalSyncCallHangupEvent, invite::OriginalSyncCallInviteEvent,
        notify::OriginalSyncCallNotifyEvent,
    };

    let client = agent.client().clone();

    let h_invite = client.add_event_handler({
        let agent = agent.clone();
        let target = target.clone();
        let handler = handler.clone();
        move |ev: OriginalSyncCallInviteEvent, room: Room| {
            let agent = agent.clone();
            let target = target.clone();
            let handler = handler.clone();
            async move {
                dispatch_call(
                    &agent,
                    &target,
                    &handler,
                    CallSignal::Invite,
                    ev.content.call_id.to_string(),
                    ev.sender.as_str(),
                    room.room_id().as_str(),
                )
                .await;
            }
        }
    });

    let h_notify = client.add_event_handler({
        let agent = agent.clone();
        let target = target.clone();
        let handler = handler.clone();
        move |ev: OriginalSyncCallNotifyEvent, room: Room| {
            let agent = agent.clone();
            let target = target.clone();
            let handler = handler.clone();
            async move {
                dispatch_call(
                    &agent,
                    &target,
                    &handler,
                    CallSignal::Ring,
                    ev.content.call_id.clone(),
                    ev.sender.as_str(),
                    room.room_id().as_str(),
                )
                .await;
            }
        }
    });

    let h_hangup = client.add_event_handler({
        move |ev: OriginalSyncCallHangupEvent, room: Room| {
            let agent = agent.clone();
            let target = target.clone();
            let handler = handler.clone();
            async move {
                dispatch_call(
                    &agent,
                    &target,
                    &handler,
                    CallSignal::Hangup,
                    ev.content.call_id.to_string(),
                    ev.sender.as_str(),
                    room.room_id().as_str(),
                )
                .await;
            }
        }
    });

    vec![h_invite, h_notify, h_hangup]
}

/// Authorize a call signal by sender and forward it to the handler's `on_call`.
async fn dispatch_call<H: MessageHandler>(
    agent: &AgentClient,
    target: &str,
    handler: &Arc<H>,
    signal: CallSignal,
    call_id: String,
    sender: &str,
    room_id: &str,
) {
    // Deliberately `authorize`, never `authorize_in_room`, even though the room
    // is known here: a sender admitted for messages in one room must never be
    // able to ring the agent or reach `on_call`, whose contract is "from
    // `target`" (a handler may well ring `target` back from it).
    if !handler.authorize(sender, target) {
        warn_on_case_only_drop(sender, target, handler.role(), "call");
        return;
    }
    let call = InboundCall {
        signal,
        call_id,
        sender_mxid: sender.to_string(),
        room_id: room_id.to_string(),
    };
    handler.on_call(agent, target, &call).await;
}

/// Dispatch the messages the sync stream consumed while no handler was listening.
///
/// **Why this exists.** [`AgentClient::connect`] runs an initial `sync_once`, and
/// [`run_daemon`] runs two more (pre-join, then settle) before it ever calls
/// [`run_cycle`], and `run_cycle` is where the message handlers are registered.
/// matrix-sdk only hands a sync response to the handlers registered at the moment
/// it processes that response, so every event delivered in those three syncs
/// advances the persisted sync token WITHOUT reaching [`dispatch`], and the
/// server will never send it again. Measured on the live consultant fleet
/// (2026-09-13): a ~271 s rotation cycle spends ~89 s in that handler-less
/// window, so roughly one inbound message in three was being dropped silently,
/// and every message delivered during a restart or a fleet roll was dropped
/// outright. `run_cycle`'s own doc comment claimed the new cycle's initial sync
/// re-delivered the gap; it does re-deliver it, into a client with no handlers
/// attached.
///
/// **Backfill fixed the loss, not the latency (2026-09-25).** A message caught
/// here waited until the window closed, and the window was long because each
/// of those three syncs long-polled for up to 30 s on an idle account: a DM
/// sent right after a token rotation was answered only when the next cycle's
/// handlers came up, up to ~90 s later (fleet average 65-78 s). The syncs are
/// now `timeout=0` catch-up syncs (`AgentClient::sync_once_nowait`,
/// `aqua_matrix_agent::catch_up_sync_settings`), which shrinks the window to
/// the few round trips it really needs. This function still covers what
/// arrives inside it, and everything delivered while the process was down.
///
/// **Why the watermark makes this safe.** The watermark is the last message
/// actually DISPATCHED, not the last one synced, so anything newer is precisely
/// what is owed a dispatch. Re-offering an event that the live sync also
/// delivers costs nothing: [`dispatch`] drops `ts <= watermark`, and the journal's
/// `enqueue` is idempotent on `event_id`, so a concurrent double-delivery
/// resolves to exactly one handler run.
///
/// Oldest first, across all rooms: [`dispatch`] advances the watermark
/// monotonically, so dispatching newest-first would move the watermark past the
/// older messages and drop them for good.
async fn backfill_missed<H: MessageHandler>(
    agent: &AgentClient,
    target: &str,
    handler: &Arc<H>,
    watermark: &InboundWatermarks,
    journal: &WorkJournal,
) {
    let since = watermark.global().get();
    let scan = async {
        let mut pending: Vec<(u64, Room, OriginalSyncRoomMessageEvent)> = Vec::new();
        let mut utd = 0usize;
        for room in agent.client().joined_rooms() {
            // The watermark `dispatch` will gate this room's messages on: a
            // bound room's own, else the global one (`since`).
            let since = watermark.for_room(room.room_id().as_str()).get();
            let mut from: Option<String> = None;
            let mut pages = 0usize;
            for _ in 0..BACKFILL_MAX_PAGES {
                let mut opts = MessagesOptions::backward();
                opts.limit = UInt::from(BACKFILL_PAGE);
                opts.from = from.clone();
                let resp = match room.messages(opts).await {
                    Ok(r) => r,
                    Err(e) => {
                        tracing::warn!(
                            "{}: backfill scan of {} failed: {e:#}",
                            handler.role(),
                            room.room_id()
                        );
                        break;
                    }
                };
                let empty = resp.chunk.is_empty();
                // Backward pagination, so the first event older than the
                // watermark means everything past it is already accounted for.
                let mut reached_watermark = false;
                for event in resp.chunk {
                    let Some(ts) = event.timestamp() else { continue };
                    let ts = u64::from(ts.0);
                    if ts <= since {
                        reached_watermark = true;
                        continue;
                    }
                    // `sender` is plaintext even on an undecryptable event, so
                    // the peer check works for both kinds. Room-aware, exactly
                    // as in `dispatch`: the room is known here.
                    let sender = event.raw().get_field::<String>("sender").ok().flatten();
                    let from_peer = backfill_sender_admitted(
                        handler.as_ref(),
                        sender.as_deref(),
                        room.room_id().as_str(),
                        target,
                    );
                    match backfill_verdict(ts, since, from_peer, event.kind.is_utd()) {
                        BackfillVerdict::Skip => continue,
                        BackfillVerdict::Undecryptable => {
                            // Nothing to hand a handler, and nothing this code
                            // can fix. Counted so a key-sharing fault is
                            // visible rather than looking like an idle room.
                            utd += 1;
                            continue;
                        }
                        BackfillVerdict::Dispatch => {}
                    }
                    let Ok(AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomMessage(
                        msg,
                    ))) = event.raw().deserialize()
                    else {
                        continue;
                    };
                    let Some(original) = msg.as_original() else {
                        continue;
                    };
                    pending.push((ts, room.clone(), original.clone()));
                }
                from = resp.end;
                if reached_watermark || empty || from.is_none() {
                    break;
                }
                pages += 1;
            }
            // Walked the whole page budget without meeting the watermark: there
            // is older unhandled history than one cycle will reconsider. Say so.
            // A silent truncation here would look exactly like "nothing to catch
            // up on", which is the failure this whole function exists to end.
            if pages >= BACKFILL_MAX_PAGES {
                tracing::warn!(
                    "{}: backfill hit its {} page limit in {} without reaching the watermark ({since}); \
                     older unhandled messages remain and will not be picked up automatically",
                    handler.role(),
                    BACKFILL_MAX_PAGES,
                    room.room_id()
                );
            }
        }
        (pending, utd)
    };

    let (mut pending, utd) = match tokio::time::timeout(BACKFILL_TIMEOUT, scan).await {
        Ok(v) => v,
        Err(_) => {
            tracing::warn!(
                "{}: backfill scan exceeded {}s; continuing without it",
                handler.role(),
                BACKFILL_TIMEOUT.as_secs()
            );
            return;
        }
    };
    if utd > 0 {
        tracing::warn!(
            "{}: backfill skipped {utd} undecryptable peer event(s) newer than the watermark",
            handler.role()
        );
    }
    if pending.is_empty() {
        return;
    }
    pending.sort_by_key(|(ts, _, _)| *ts);
    tracing::info!(
        "{}: backfill found {} message(s) from the peer newer than the inbound watermark ({since}); dispatching oldest first",
        handler.role(),
        pending.len()
    );
    for (_, room, ev) in pending {
        dispatch(ev, room, agent, target, handler, watermark, journal).await;
    }
}

/// What [`backfill_missed`] does with one scanned event.
#[derive(Debug, PartialEq, Eq)]
enum BackfillVerdict {
    /// Not owed a dispatch: already handled (at or below the watermark), or
    /// not from the peer at all.
    Skip,
    /// From the peer and newer than the watermark, but not decryptable.
    Undecryptable,
    /// From the peer, newer than the watermark, decrypted: dispatch it.
    Dispatch,
}

/// Classify one event seen by the backfill scan.
///
/// Only the configured peer's messages are owed a dispatch. Before 2026-09-25
/// the scan queued EVERY `m.room.message` newer than the watermark, which in a
/// DM is mostly the agent's own replies and their streaming edits.
/// [`dispatch`] then dropped each of them at `authorize` without advancing the
/// watermark (correctly: the watermark tracks the last PEER message handled),
/// so the same own messages were re-found on every cycle and the fleet logged
/// "backfill found N message(s) newer than the inbound watermark" with N
/// growing and the watermark apparently stuck. Nothing was owed; the count was
/// wrong. Filtering here makes the count, the log line and the undecryptable
/// tally mean what they say.
fn backfill_verdict(
    ts_ms: u64,
    since: u64,
    from_peer: bool,
    undecryptable: bool,
) -> BackfillVerdict {
    if ts_ms <= since || !from_peer {
        BackfillVerdict::Skip
    } else if undecryptable {
        BackfillVerdict::Undecryptable
    } else {
        BackfillVerdict::Dispatch
    }
}

/// The `from_peer` input of [`backfill_verdict`]: is this backfilled event's
/// `sender` admitted in `room_id`? Same [`MessageHandler::authorize_in_room`]
/// check as [`dispatch`], so backfill and the live stream can never disagree
/// about who is admitted where ("peer" then also covers a sender an override
/// admits in that one room). An event with no readable `sender` is never
/// admitted. Split out of [`backfill_missed`] so the room-aware decision is
/// testable without a Matrix client.
fn backfill_sender_admitted<H: MessageHandler>(
    handler: &H,
    sender: Option<&str>,
    room_id: &str,
    target: &str,
) -> bool {
    sender.is_some_and(|sender| handler.authorize_in_room(sender, room_id, target))
}

async fn dispatch<H: MessageHandler>(
    ev: OriginalSyncRoomMessageEvent,
    room: Room,
    agent: &AgentClient,
    target: &str,
    handler: &Arc<H>,
    watermarks: &InboundWatermarks,
    journal: &WorkJournal,
) {
    // Only messages from the configured peer, and only ones newer than anything
    // we've already seen this cycle. The default `authorize` compares
    // case-insensitively: Synapse canonicalises MXIDs to lowercase, so
    // `ev.sender` is lowercased, while a `--target` derived from a mixed-case
    // `did:key` is not — an exact compare would silently drop every inbound
    // message from such a peer. Room-aware: the default `authorize_in_room` is
    // exactly `authorize`; only an override admits another sender, and only in
    // the rooms it names.
    if !handler.authorize_in_room(ev.sender.as_str(), room.room_id().as_str(), target) {
        warn_on_case_only_drop(ev.sender.as_str(), target, handler.role(), "message");
        return;
    }
    // A bound room's messages are gated on (and advance) that room's own
    // watermark, every other message the global one.
    let watermark = watermarks.for_room(room.room_id().as_str());
    let ts_ms = u64::from(ev.origin_server_ts.0);
    if ts_ms <= watermark.get() {
        return;
    }

    // Instant "seen" acknowledgement (fire-and-forget): the user gets feedback
    // that the message landed before any handler latency. Best-effort.
    {
        let room = room.clone();
        let event_id = ev.event_id.clone();
        tokio::spawn(async move {
            let _ = room
                .send_single_receipt(ReceiptType::Read, ReceiptThread::Unthreaded, event_id)
                .await;
        });
    }

    // Text → body only. Media (image/audio/voice/video/file) → an `InboundMedia`
    // plus the caption as `body` (so a captioned image reads naturally). Other
    // msgtypes (notice, emote, location, verification…) carry nothing actionable
    // for a handler; ignore them without advancing the watermark (the ts check
    // still prevents reprocessing).
    let (body, media) = match &ev.content.msgtype {
        MessageType::Text(t) => (t.body.trim().to_string(), None),
        MessageType::Image(c) => (
            c.caption().unwrap_or("").trim().to_string(),
            Some(media::from_image(c)),
        ),
        MessageType::Audio(c) => (
            c.caption().unwrap_or("").trim().to_string(),
            Some(media::from_audio(c)),
        ),
        MessageType::Video(c) => (
            c.caption().unwrap_or("").trim().to_string(),
            Some(media::from_video(c)),
        ),
        MessageType::File(c) => (
            c.caption().unwrap_or("").trim().to_string(),
            Some(media::from_file(c)),
        ),
        _ => return,
    };

    // The thread this message is in, if any (the same parse the messenger uses
    // for its inbound side; a thread FALLBACK reply still reports its root).
    let thread_root = aqua_matrix_agent::reply::reply_fields(ev.content.relates_to.as_ref()).1;

    // Advance (and persist) the watermark BEFORE dispatching: if the handler
    // (or the process) dies mid-work we must not re-trigger on the same
    // message after restart.
    watermark.advance(ts_ms);

    // Drop only a truly empty message: an attachment with no caption still has
    // `media`, so it must dispatch even though `body` is empty.
    if body.is_empty() && media.is_none() {
        return;
    }

    // Durable inbox: record the message BEFORE handling so a crash/restart
    // mid-turn replays it (the watermark above stops sync from re-delivering it,
    // so the journal is the only thing that can). `enqueue` is idempotent on
    // event_id and returns `false` if the event is already tracked — a rare
    // re-sync race where it is already in-flight (`Pending`) or answered and
    // awaiting delivery (`ToDeliver`). In that case do NOT re-dispatch: the
    // existing handler run / the cycle drain already owns it; re-running would
    // double-process (a duplicate answer).
    let newly_enqueued = journal.enqueue(WorkItem {
        event_id: ev.event_id.to_string(),
        room_id: room.room_id().to_string(),
        ts_ms,
        msgtype: ev.content.msgtype.msgtype().to_string(),
        body: body.clone(),
        state: WorkState::Pending,
        sender: journal_sender(
            ev.sender.as_str(),
            watermarks.is_bound(room.room_id().as_str()),
            target,
        ),
        thread_root: thread_root.clone(),
    });
    if !newly_enqueued {
        tracing::debug!(
            "{}: event {} already tracked in the work-journal; not re-dispatching",
            handler.role(),
            ev.event_id
        );
        return;
    }

    // Inbound is logged at INFO, deliberately. Until 2026-09-13 the relay logged
    // nothing on the inbound path, so "the agent never answered" and "the message
    // never arrived" were indistinguishable from the journal, and a voice-note
    // failure on the consultant fleet could not be told apart from a delivery
    // fault without reading SQLite by hand. One line per accepted message is the
    // cheapest thing that makes the two distinguishable. Body text is NOT logged:
    // the msgtype and the attachment kind are enough to route a diagnosis, and
    // the peer's words are not the journal's business.
    tracing::info!(
        "{}: inbound {} from {} (event {}, media: {})",
        handler.role(),
        ev.content.msgtype.msgtype(),
        ev.sender,
        ev.event_id,
        media
            .as_ref()
            .map(|m| m.kind.as_str())
            .unwrap_or("none"),
    );

    let msg = InboundMessage {
        sender_mxid: ev.sender.as_str(),
        sender_did: None,
        event_id: ev.event_id.as_str(),
        room_id: room.room_id().as_str(),
        timestamp_ms: ts_ms,
        msgtype: ev.content.msgtype.msgtype(),
        body: &body,
        media,
        thread_root: thread_root.as_deref(),
    };

    // The relay never unwinds on a handler error: log it at `warn` and keep
    // serving. (Errors are the handler's domain; the transport stays up.)
    if let Err(e) = handler.handle_message(agent, target, &msg).await {
        tracing::warn!("{}: handle_message failed: {e:#}", handler.role());
    }

    // Completion of the durable item:
    //  - A handler that answers synchronously inside `handle_message` is DONE now,
    //    so auto-complete (covers echo/heartbeat and keeps their behaviour simple).
    //  - A handler that `owns_completion()` (claude-p spawns a detached task) has
    //    NOT answered yet; it records `ToDeliver` and marks done from its own task.
    //    Auto-completing here would erase the inbox item before it is answered.
    if !handler.owns_completion() {
        journal.mark_done(ev.event_id.as_str());
    }
}

/// Redeliver every `ToDeliver` journal entry — an answer/error that was produced
/// but whose live send was not confirmed (token rotation, a transient server
/// error, or a crash before delivery). Runs at the start of each cycle, so the
/// send uses this cycle's freshly-minted token: that IS the self-heal for the
/// token-rotation drop. A confirmed send clears the entry; a still-failing one
/// stays for the next cycle. Never re-runs the handler (the text is cached).
///
/// A reply to a message from one of the handler's `bound_rooms` goes back into
/// that room, everything else into the `target` DM (see [`redelivery_target`]).
/// Both sends chunk and retry the same way and neither refreshes the token: a
/// still-failing send (an `M_UNKNOWN_TOKEN` included) stays for the next cycle.
async fn drain_deliveries(
    agent: &AgentClient,
    target: &str,
    journal: &WorkJournal,
    role: &str,
    bound_rooms: &[String],
) {
    let items = journal.pending_deliveries();
    // The DM room is only looked up when a threaded answer waits for delivery.
    let dm_room = if items.iter().any(|i| i.thread_root.is_some()) {
        agent.dm_room_id(target).await.ok().flatten()
    } else {
        None
    };
    for item in items {
        let WorkState::ToDeliver { text } = &item.state else {
            continue;
        };
        let sent = match redelivery_for(&item, bound_rooms, dm_room.as_deref()) {
            Redelivery::TargetDm => agent.send_dm_chunked(target, text).await,
            Redelivery::Room(room_id) => agent.send_to_room_chunked(room_id, text).await,
            Redelivery::Thread(t) => {
                agent
                    .send_to_room_chunked_reply(&t.room_id, text, Some(&t.target))
                    .await
            }
        };
        match sent {
            Ok(_) => {
                journal.mark_done(&item.event_id);
                tracing::info!("{role}: redelivered journalled reply for {}", item.event_id);
            }
            Err(e) => tracing::warn!(
                "{role}: redelivery of {} failed (will retry next cycle): {e:#}",
                item.event_id
            ),
        }
    }
}

/// Replay inbound messages that were accepted but never answered — `Pending`
/// items left by a crash/restart mid-turn. The dedupe watermark prevents sync
/// from re-delivering them, so without this they would be silently dropped; this
/// is the inbox promise surviving a restart. Runs ONCE per process (the live sync
/// path handles everything after). Text-only: a media handle can't be re-resolved
/// across a restart, so a replayed media message carries just its caption (logged).
/// The author is the journalled sender when there is one (see [`journal_sender`]),
/// `target` otherwise.
async fn replay_inbox<H: MessageHandler>(
    agent: &AgentClient,
    target: &str,
    handler: &Arc<H>,
    journal: &WorkJournal,
) {
    let pending = journal.pending_work();
    if pending.is_empty() {
        return;
    }
    tracing::info!(
        "{}: replaying {} unfinished inbox message(s) after restart",
        handler.role(),
        pending.len()
    );
    for item in pending {
        // Only a journalled sender is re-checked (a target-only journal replays
        // exactly as before): the restart that applies a narrowed room policy
        // must not hand the handler a message from someone it no longer admits.
        if !replay_admitted(handler.as_ref(), &item, target) {
            tracing::warn!(
                "{}: dropping unfinished inbox message {} from {:?}: no longer admitted in {}",
                handler.role(),
                item.event_id,
                item.sender.as_deref().unwrap_or_default(),
                item.room_id
            );
            journal.mark_done(&item.event_id);
            continue;
        }
        if item.msgtype != "m.text" {
            tracing::warn!(
                "{}: replaying non-text message {} ({}) with caption only — media not re-fetchable after restart",
                handler.role(),
                item.event_id,
                item.msgtype
            );
        }
        let msg = InboundMessage {
            sender_mxid: replay_sender(&item, target),
            sender_did: None,
            event_id: &item.event_id,
            room_id: &item.room_id,
            timestamp_ms: item.ts_ms,
            msgtype: &item.msgtype,
            body: &item.body,
            media: None,
            thread_root: item.thread_root.as_deref(),
        };
        if let Err(e) = handler.handle_message(agent, target, &msg).await {
            tracing::warn!("{}: replay handle_message failed: {e:#}", handler.role());
        }
        // Mirror dispatch's completion rule: a synchronous handler is done now; an
        // owns_completion handler completes from its own (re-spawned) task.
        if !handler.owns_completion() {
            journal.mark_done(&item.event_id);
        }
    }
}

/// The sender [`dispatch`] journals with a message: `Some` only for a message
/// in a bound room from someone other than `target` (ASCII case folded, as in
/// [`mxid_authorized`], so the peer's own lowercased MXID never counts as
/// "someone else"). `None` everywhere else, which is what keeps the journal of a
/// handler without bound rooms byte-identical, whatever its `authorize` admits.
fn journal_sender(sender: &str, room_bound: bool, target: &str) -> Option<String> {
    (room_bound && !mxid_authorized(sender, target)).then(|| sender.to_string())
}

/// Who [`replay_inbox`] presents as a replayed message's author: the journalled
/// sender when there is one, `target` otherwise (every item [`journal_sender`]
/// left at `None`, and every item journalled before the field existed).
fn replay_sender<'a>(item: &'a WorkItem, target: &'a str) -> &'a str {
    item.sender.as_deref().unwrap_or(target)
}

/// Does [`replay_inbox`] still owe this item a handler run? An item with a
/// journalled sender only if [`MessageHandler::authorize_in_room`] still admits
/// that sender in the item's room; an item without one always (no check, as
/// before: it is `target`'s).
fn replay_admitted<H: MessageHandler>(handler: &H, item: &WorkItem, target: &str) -> bool {
    item.sender
        .as_deref()
        .is_none_or(|sender| handler.authorize_in_room(sender, &item.room_id, target))
}

/// Where [`drain_deliveries`] resends a journalled reply.
#[derive(Debug, PartialEq, Eq)]
enum Redelivery<'a> {
    /// The DM with `target`: every item outside the bound rooms.
    TargetDm,
    /// The bound room the message arrived in.
    Room(&'a str),
    /// The thread the message was in, in the room it arrived in (a DM or a
    /// bound room alike): a thread must be answered where its root lives.
    Thread(ThreadReply),
}

/// The [`Redelivery`] for a journalled item: back into its thread when it came
/// from one in a room the answer belongs in (a bound room, or the DM with the
/// target, `dm_room`), otherwise as [`redelivery_target`] says. A thread in any
/// other room (a group the target wrote in) is answered in the DM, as live.
fn redelivery_for<'a>(
    item: &'a WorkItem,
    bound_rooms: &[String],
    dm_room: Option<&str>,
) -> Redelivery<'a> {
    let answers_here = bound_rooms.contains(&item.room_id)
        || dm_room == Some(item.room_id.as_str());
    match ThreadReply::of(&item.room_id, &item.event_id, item.thread_root.as_deref()) {
        Some(t) if answers_here => Redelivery::Thread(t),
        _ => redelivery_target(&item.room_id, bound_rooms),
    }
}

/// Pick the [`Redelivery`] for an item that arrived in `room_id`: that room iff
/// it is one of `bound_rooms` (exact string compare), else the `target` DM.
fn redelivery_target<'a>(room_id: &'a str, bound_rooms: &[String]) -> Redelivery<'a> {
    if bound_rooms.iter().any(|bound| bound == room_id) {
        Redelivery::Room(room_id)
    } else {
        Redelivery::TargetDm
    }
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Cross-restart inbound dedupe watermark: the newest `origin_server_ts` (ms)
/// already dispatched, held in memory and mirrored to a small file inside the
/// agent's store dir. A daemon restart resumes from the persisted value, so a
/// message delivered while the daemon was down (its ts is newer than the last
/// processed one) is dispatched on the post-restart initial sync instead of
/// being silently skipped by a fresh "now" seed.
///
/// Persistence is best-effort: a write failure is logged and the in-memory
/// value still dedupes the running process; only resume-after-restart degrades
/// (back to the old seed-to-"now" behavior).
struct Watermark {
    value: AtomicU64,
    path: PathBuf,
}

impl Watermark {
    /// File name inside the store dir, next to the matrix-sdk SQLite stores.
    const FILE_NAME: &'static str = "inbound-watermark";

    /// Load the persisted watermark from `store_dir`, falling back to "now"
    /// (and seeding the file) when it is absent or unparsable. The fallback
    /// preserves the original ignore-pre-startup-backlog behavior exactly
    /// once: the first start with persistence enabled.
    fn load_or_seed(store_dir: &Path) -> Self {
        Self::load_or_seed_file(store_dir.join(Self::FILE_NAME))
    }

    /// [`load_or_seed`](Self::load_or_seed) for an explicit file: the global
    /// watermark's, or a bound room's (see [`InboundWatermarks`]).
    fn load_or_seed_file(path: PathBuf) -> Self {
        let value = match Self::load(&path) {
            Some(ts) => {
                tracing::info!("inbound watermark restored: {ts} (from {})", path.display());
                ts
            }
            None => {
                let now = now_epoch_ms();
                tracing::info!(
                    "no usable inbound watermark at {}; seeding to now ({now})",
                    path.display()
                );
                Self::persist(&path, now);
                now
            }
        };
        Self {
            value: AtomicU64::new(value),
            path,
        }
    }

    fn load(path: &Path) -> Option<u64> {
        std::fs::read_to_string(path).ok()?.trim().parse().ok()
    }

    /// Atomic best-effort write: temp file + rename in the same directory, so
    /// a crash mid-write can never leave a torn file (worst case the old value
    /// survives). Failure is a WARN, never fatal.
    fn persist(path: &Path, value: u64) {
        let tmp = Self::tmp_path(path);
        let res = std::fs::write(&tmp, format!("{value}\n"))
            .and_then(|()| std::fs::rename(&tmp, path));
        if let Err(e) = res {
            tracing::warn!(
                "failed to persist inbound watermark to {}: {e:#}",
                path.display()
            );
        }
    }

    /// `<file>.tmp`: appended, not `with_extension("tmp")`, which would map
    /// every room file (`inbound-watermark.room.<id>`) onto the ONE temp file
    /// `inbound-watermark.room.tmp`, so two concurrent advances could rename
    /// one room's value into the other's file. For the global
    /// `inbound-watermark` (no extension) both give `inbound-watermark.tmp`.
    fn tmp_path(path: &Path) -> PathBuf {
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(".tmp");
        PathBuf::from(tmp)
    }

    /// Current watermark (epoch ms).
    fn get(&self) -> u64 {
        self.value.load(Ordering::Relaxed)
    }

    /// Advance to `ts_ms` if it is newer, mirroring the result to disk. The
    /// persisted value is re-read from the atomic AFTER the update so a slower
    /// concurrent advancer tends to write the freshest value; the residual
    /// write race (stale value persisted last) is accepted — its worst case is
    /// one already-handled message re-dispatched after a restart, never a lost
    /// message.
    fn advance(&self, ts_ms: u64) {
        let advanced = self
            .value
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                (ts_ms > v).then_some(ts_ms)
            })
            .is_ok();
        if advanced {
            Self::persist(&self.path, self.get());
        }
    }
}

/// The inbound dedupe watermarks [`dispatch`] and [`backfill_missed`] gate on:
/// the global [`Watermark`], plus one per [`MessageHandler::bound_rooms`] entry.
///
/// One watermark for every room is only safe while every admitted message
/// comes from one sender in one DM. matrix-sdk 0.17 hands a sync's rooms to the
/// handlers in room-id order, not timestamp order, so with a second room in
/// play a newer message in one room advances the shared watermark past an older
/// one still waiting in the other, which is then dropped as already seen, and
/// backfill (which skips `ts <= watermark`) never brings it back. A bound room
/// therefore keeps its own: its messages read and advance only that one, and
/// no other message ever touches it. With no bound rooms this is the global
/// watermark alone, loaded, seeded and persisted exactly as before.
///
/// A room's watermark lives in `<store>/inbound-watermark.room.<escaped id>`
/// (see [`room_watermark_file`]) and is seeded and persisted by the same code
/// as the global one: restored from its file, else seeded to "now" (the local
/// clock, like the global seed) and written at once, then advanced and
/// rewritten atomically on every dispatch.
struct InboundWatermarks {
    global: Watermark,
    rooms: HashMap<String, Watermark>,
}

impl InboundWatermarks {
    fn load_or_seed(store_dir: &Path, bound_rooms: &[String]) -> Self {
        let global = Watermark::load_or_seed(store_dir);
        let mut rooms = HashMap::new();
        for room_id in bound_rooms {
            // A duplicate entry must not open a second watermark on one file.
            if !rooms.contains_key(room_id) {
                let path = store_dir.join(room_watermark_file(room_id));
                rooms.insert(room_id.clone(), Watermark::load_or_seed_file(path));
            }
        }
        Self { global, rooms }
    }

    /// The watermark that gates a message in `room_id`: the room's own when it
    /// is a bound room (exact string compare), the global one otherwise.
    fn for_room(&self, room_id: &str) -> &Watermark {
        self.rooms.get(room_id).unwrap_or(&self.global)
    }

    /// Is `room_id` one of the bound rooms?
    fn is_bound(&self, room_id: &str) -> bool {
        self.rooms.contains_key(room_id)
    }

    /// The global watermark, which every message outside the bound rooms uses.
    fn global(&self) -> &Watermark {
        &self.global
    }
}

/// File name of a bound room's watermark: `inbound-watermark.room.` plus the
/// room id with every byte outside `[A-Za-z0-9_-]` written as `%XX`. Injective
/// (a `%` is escaped too), never a path separator, and no `.` after the prefix,
/// so no room file can collide with another, with the global
/// `inbound-watermark`, or with any of their `.tmp` files.
fn room_watermark_file(room_id: &str) -> String {
    let mut name = String::from("inbound-watermark.room.");
    for byte in room_id.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-' {
            name.push(char::from(byte));
        } else {
            name.push_str(&format!("%{byte:02X}"));
        }
    }
    name
}

#[cfg(test)]
mod auth_tests {
    use super::{
        async_trait, declined_invite_line, invite_decision, is_case_only_mismatch,
        mxid_authorized, validate_target, AgentClient, InboundMessage, InviteDecision,
        MessageHandler,
    };

    // The real fleet's two contrasting peers: one all-lowercase localpart, one
    // mixed-case `did:key`. Synapse delivers `ev.sender` lowercased in both
    // cases (verified against the live state stores), so authorization must
    // accept the lowercased sender against EITHER configured form.
    const TARGET_LOWER: &str =
        "@did-key-zdnaezp2zvct2tp3zvjkqxynzyzbxnuuz3zw5mhf6cysgyfio:matrix.inblock.io";
    pub(super) const TARGET_MIXED: &str =
        "@did-key-zDnaef1WiYi9AXZgz55kptPRnTUkt3iZ7U6bqkjmoDMkpvdSL:matrix.inblock.io";

    #[test]
    fn lowercase_sender_matches_lowercase_target() {
        // Trivial exact match: the all-lowercase peer.
        assert!(mxid_authorized(TARGET_LOWER, TARGET_LOWER));
    }

    #[test]
    fn synapse_lowercased_sender_matches_mixed_case_target() {
        // The crux of the bug report: Synapse delivers the mixed-case did:key
        // peer's MXID lowercased. A case-SENSITIVE compare would drop it; the
        // canonical compare must accept it.
        let delivered = TARGET_MIXED.to_ascii_lowercase();
        assert_ne!(delivered, TARGET_MIXED, "fixture must actually differ in case");
        assert!(
            mxid_authorized(&delivered, TARGET_MIXED),
            "lowercased sender must authorize against a mixed-case did:key target"
        );
    }

    #[test]
    fn distinct_peer_is_rejected() {
        // The core security property: a different peer must NOT be authorized.
        assert!(!mxid_authorized(TARGET_LOWER, TARGET_MIXED));
        assert!(!mxid_authorized(
            "@did-key-zeviltwin:matrix.inblock.io",
            TARGET_MIXED
        ));
        // Same localpart, different homeserver — a distinct MXID, must reject.
        assert!(!mxid_authorized(
            "@did-key-zdnaef1wiyi9axzgz55kptprntukt3iz7u6bqkjmodmkpvdsl:evil.example.com",
            TARGET_MIXED
        ));
    }

    #[test]
    fn fold_is_ascii_only_no_unicode_conflation() {
        // We must fold ASCII case ONLY. A non-ASCII codepoint that a Unicode
        // fold might equate to an ASCII letter must NOT match — Synapse keeps
        // such codepoints distinct, so widening here would be a real hole.
        // 'İ' (U+0130) Unicode-lowercases toward 'i'; ASCII fold leaves it alone.
        assert!(!mxid_authorized("@\u{0130}:matrix.inblock.io", "@i:matrix.inblock.io"));
    }

    #[test]
    fn near_miss_is_flagged() {
        // A case-only near-miss: same up to ASCII case but not byte-identical.
        // This is exactly the situation that used to be a SILENT drop under a
        // case-sensitive compare; `is_case_only_mismatch` is what lets the relay
        // surface it as a WARN.
        let delivered = TARGET_MIXED.to_ascii_lowercase();
        assert!(is_case_only_mismatch(&delivered, TARGET_MIXED));
        // An exact match is NOT a near-miss (nothing to warn about).
        assert!(!is_case_only_mismatch(TARGET_LOWER, TARGET_LOWER));
        // A genuinely different sender is NOT a near-miss either.
        assert!(!is_case_only_mismatch(TARGET_LOWER, TARGET_MIXED));
    }

    #[test]
    fn validate_target_accepts_well_formed() {
        assert!(validate_target(TARGET_LOWER, "test"));
        // Mixed-case is still "well-formed" (it only logs an advisory WARN).
        assert!(validate_target(TARGET_MIXED, "test"));
    }

    #[test]
    fn validate_target_rejects_malformed() {
        assert!(!validate_target("not-an-mxid", "test"));
        assert!(!validate_target("@no-server-part", "test"));
        assert!(!validate_target("missing-at:matrix.inblock.io", "test"));
        assert!(!validate_target("@:matrix.inblock.io", "test")); // empty localpart
        assert!(!validate_target("@user:", "test")); // empty server
    }

    // Room-scoped admission (`authorize_in_room`). Three rooms: the DM with the
    // target, the one group room a policy lists, and an unrelated room. Shared
    // with `backfill_verdict_tests`, which checks the backfill path against the
    // same two handlers.
    pub(super) const DM_ROOM: &str = "!dmroom:matrix.inblock.io";
    pub(super) const GROUP_ROOM: &str = "!grouproom:matrix.inblock.io";
    pub(super) const OTHER_ROOM: &str = "!otherroom:matrix.inblock.io";
    pub(super) const COLLABORATOR: &str = "@collaborator:matrix.inblock.io";
    pub(super) const STRANGER: &str = "@stranger:matrix.inblock.io";
    const ROOMS: [&str; 4] = [DM_ROOM, GROUP_ROOM, OTHER_ROOM, ""];

    /// Overrides nothing it does not have to: every consultant in the fleet.
    pub(super) struct DefaultHandler;

    #[async_trait]
    impl MessageHandler for DefaultHandler {
        fn role(&self) -> &str {
            "test-default"
        }
        async fn handle_message(
            &self,
            _agent: &AgentClient,
            _target: &str,
            _msg: &InboundMessage<'_>,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    /// A room policy: `target` everywhere, plus `COLLABORATOR` in `GROUP_ROOM`
    /// and nowhere else. The shape a consultant with one external collaborator
    /// in one group room would use.
    pub(super) struct RoomPolicyHandler;

    #[async_trait]
    impl MessageHandler for RoomPolicyHandler {
        fn role(&self) -> &str {
            "test-room-policy"
        }
        fn authorize_in_room(&self, sender_mxid: &str, room_id: &str, target: &str) -> bool {
            self.authorize(sender_mxid, target)
                || (room_id == GROUP_ROOM && mxid_authorized(sender_mxid, COLLABORATOR))
        }
        async fn handle_message(
            &self,
            _agent: &AgentClient,
            _target: &str,
            _msg: &InboundMessage<'_>,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    /// The default must be `authorize` (so `mxid_authorized`) for every sender
    /// in every room, the case fold included: the fleet's firewall may not move
    /// by a byte because a room id is now passed along.
    #[test]
    fn default_authorize_in_room_is_exactly_authorize() {
        let h = DefaultHandler;
        let delivered = TARGET_MIXED.to_ascii_lowercase();
        let senders = [
            TARGET_MIXED,
            delivered.as_str(),
            TARGET_LOWER,
            COLLABORATOR,
            STRANGER,
            "",
            "@\u{0130}:matrix.inblock.io",
        ];
        for target in [TARGET_MIXED, TARGET_LOWER, "@i:matrix.inblock.io"] {
            for sender in senders {
                for room in ROOMS {
                    assert_eq!(
                        h.authorize_in_room(sender, room, target),
                        mxid_authorized(sender, target),
                        "{sender:?} in {room:?} against {target:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn default_admits_target_in_any_room() {
        let h = DefaultHandler;
        let delivered = TARGET_MIXED.to_ascii_lowercase();
        for room in ROOMS {
            assert!(h.authorize_in_room(&delivered, room, TARGET_MIXED), "{room:?}");
            assert!(h.authorize_in_room(TARGET_LOWER, room, TARGET_LOWER), "{room:?}");
        }
    }

    /// Including `GROUP_ROOM`: without an override, being in the room a policy
    /// would list admits nobody.
    #[test]
    fn default_denies_every_non_target_in_every_room() {
        let h = DefaultHandler;
        for room in ROOMS {
            for sender in [COLLABORATOR, STRANGER, TARGET_LOWER] {
                assert!(
                    !h.authorize_in_room(sender, room, TARGET_MIXED),
                    "{sender:?} must not be admitted in {room:?}"
                );
            }
        }
    }

    #[test]
    fn room_policy_admits_collaborator_only_in_its_room() {
        let h = RoomPolicyHandler;
        assert!(h.authorize_in_room(COLLABORATOR, GROUP_ROOM, TARGET_MIXED));
        assert!(!h.authorize_in_room(COLLABORATOR, DM_ROOM, TARGET_MIXED));
        assert!(!h.authorize_in_room(COLLABORATOR, OTHER_ROOM, TARGET_MIXED));
        assert!(!h.authorize_in_room(COLLABORATOR, "", TARGET_MIXED));
    }

    #[test]
    fn room_policy_keeps_target_everywhere() {
        let h = RoomPolicyHandler;
        let delivered = TARGET_MIXED.to_ascii_lowercase();
        for room in ROOMS {
            assert!(h.authorize_in_room(&delivered, room, TARGET_MIXED), "{room:?}");
        }
    }

    #[test]
    fn room_policy_denies_unrelated_sender_in_its_room() {
        let h = RoomPolicyHandler;
        assert!(!h.authorize_in_room(STRANGER, GROUP_ROOM, TARGET_MIXED));
        assert!(!h.authorize_in_room(TARGET_LOWER, GROUP_ROOM, TARGET_MIXED));
    }

    /// Invite auto-join and call signaling call `authorize`, which a room
    /// policy leaves at `{target}`: the collaborator can never make the agent
    /// join a room, become its `m.direct` peer, or ring it.
    #[test]
    fn room_policy_does_not_widen_authorize() {
        let h = RoomPolicyHandler;
        assert!(!h.authorize(COLLABORATOR, TARGET_MIXED));
        assert!(h.authorize(&TARGET_MIXED.to_ascii_lowercase(), TARGET_MIXED));
    }

    /// R17 invite gate (the OwnerOnly rule), inviter x handler x room: only
    /// the target's invites are joined (case folded like every other
    /// authorize), everyone else's are declined, an unknown inviter is
    /// neither. A room-scoped collaborator is declined too: admitted to talk
    /// in one room, never to pull the agent into one. Neither handler binds a
    /// room, so the room never matters here (bound rooms: `invite_policy_tests`).
    /// Same table for the cycle-start join and the live auto-join.
    #[test]
    fn invite_gate_joins_only_authorized_inviters() {
        use InviteDecision::{Decline, Join, Undecided};
        let delivered = TARGET_MIXED.to_ascii_lowercase();
        let cases: &[(Option<&str>, InviteDecision)] = &[
            (Some(&delivered), Join),
            (Some(TARGET_MIXED), Join),
            (Some(STRANGER), Decline),
            (Some(COLLABORATOR), Decline),
            (Some(TARGET_LOWER), Decline),
            (Some(""), Decline),
            (None, Undecided),
        ];
        let handlers: [&dyn MessageHandler; 2] = [&DefaultHandler, &RoomPolicyHandler];
        for h in handlers {
            for room in ROOMS {
                for (inviter, want) in cases {
                    assert_eq!(
                        invite_decision(h, room, *inviter, TARGET_MIXED),
                        *want,
                        "{} room {room:?} inviter {inviter:?}",
                        h.role()
                    );
                }
            }
        }
    }

    /// The declined-invite INFO line names role, room and inviter in a fixed
    /// shape (the canary greps it).
    #[test]
    fn declined_invite_line_names_room_and_inviter() {
        assert_eq!(
            declined_invite_line("aqua-consultant", GROUP_ROOM, STRANGER),
            "aqua-consultant: declined invite to !grouproom:matrix.inblock.io from @stranger:matrix.inblock.io (inviter not authorized)"
        );
    }
}

#[cfg(test)]
mod invite_policy_tests {
    use super::auth_tests::{
        DefaultHandler, RoomPolicyHandler, COLLABORATOR, DM_ROOM, GROUP_ROOM, OTHER_ROOM, STRANGER,
        TARGET_MIXED,
    };
    use super::{
        accept_pending_invites, async_trait, invite_decision, live_invite_decision, AgentClient,
        InboundMessage, InviteDecision, InviteOps, InvitePolicy, MessageHandler, PendingInvite,
    };
    use std::sync::Mutex;

    const UNKNOWN_ROOM: &str = "!unknowninviter:matrix.inblock.io";

    /// A consultant that binds `GROUP_ROOM` (its `rooms` config) under either
    /// invite policy. Everything else is the trait default.
    struct PolicyHandler(InvitePolicy);

    #[async_trait]
    impl MessageHandler for PolicyHandler {
        fn role(&self) -> &str {
            "test-invite-policy"
        }
        fn bound_rooms(&self) -> Vec<String> {
            vec![GROUP_ROOM.to_string()]
        }
        fn invite_policy(&self) -> InvitePolicy {
            self.0
        }
        async fn handle_message(
            &self,
            _agent: &AgentClient,
            _target: &str,
            _msg: &InboundMessage<'_>,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    /// One pending invite per decision-table row, as `pending_invites` would
    /// report them.
    fn pending() -> Vec<PendingInvite> {
        let inv = |room: &str, inviter: Option<&str>| PendingInvite {
            room_id: room.to_string(),
            inviter: inviter.map(str::to_string),
        };
        vec![
            inv(DM_ROOM, Some(TARGET_MIXED)),
            inv(OTHER_ROOM, Some(STRANGER)),
            inv(GROUP_ROOM, Some(STRANGER)),
            inv(UNKNOWN_ROOM, None),
        ]
    }

    /// Records every `InviteOps` call in order. `join_invited_rooms` joins
    /// every pending invite, like the real one.
    struct FakeInvites {
        pending: Vec<PendingInvite>,
        calls: Mutex<Vec<String>>,
    }

    impl FakeInvites {
        fn new() -> Self {
            Self {
                pending: pending(),
                calls: Mutex::new(Vec::new()),
            }
        }
        fn log(&self, call: String) {
            self.calls.lock().unwrap().push(call);
        }
        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl InviteOps for FakeInvites {
        async fn join_invited_rooms(&self) -> anyhow::Result<Vec<String>> {
            self.log("join_invited_rooms".into());
            Ok(self.pending.iter().map(|i| i.room_id.clone()).collect())
        }
        async fn pending_invites(&self) -> Vec<PendingInvite> {
            self.log("pending_invites".into());
            self.pending.clone()
        }
        async fn join_invited_room(&self, room_id: &str) -> anyhow::Result<()> {
            self.log(format!("join {room_id}"));
            Ok(())
        }
        async fn decline_invite(&self, room_id: &str) -> anyhow::Result<()> {
            self.log(format!("decline {room_id}"));
            Ok(())
        }
        async fn mark_dm(&self, room_id: &str, target: &str) -> anyhow::Result<()> {
            self.log(format!("mark_dm {room_id} {target}"));
            Ok(())
        }
    }

    /// The code default is Legacy, for the enum and for a handler that does
    /// not override `invite_policy` (every consultant today).
    #[test]
    fn default_invite_policy_is_legacy() {
        assert_eq!(InvitePolicy::default(), InvitePolicy::Legacy);
        assert_eq!(DefaultHandler.invite_policy(), InvitePolicy::Legacy);
        assert_eq!(RoomPolicyHandler.invite_policy(), InvitePolicy::Legacy);
    }

    /// The decision table, both policies, for a handler that binds
    /// `GROUP_ROOM`. Columns: Legacy live auto-join, OwnerOnly (cycle start
    /// and live share `invite_decision`). Legacy cycle start joins every row
    /// (`legacy_cycle_start_is_the_join_all_path`). `None` in the Legacy live
    /// column: a live invite event always names its sender.
    #[test]
    fn invite_decision_table_both_policies() {
        use InviteDecision::{Decline, Ignore, Join, Undecided};
        let delivered = TARGET_MIXED.to_ascii_lowercase();
        #[rustfmt::skip]
        let rows: &[(&str, Option<&str>, Option<InviteDecision>, InviteDecision)] = &[
            // room,       inviter,                Legacy live,   OwnerOnly
            (DM_ROOM,      Some(TARGET_MIXED),     Some(Join),    Join),
            (DM_ROOM,      Some(&delivered),       Some(Join),    Join),
            (GROUP_ROOM,   Some(TARGET_MIXED),     Some(Join),    Join),
            (OTHER_ROOM,   Some(STRANGER),         Some(Ignore),  Decline),
            (DM_ROOM,      Some(STRANGER),         Some(Ignore),  Decline),
            (GROUP_ROOM,   Some(STRANGER),         Some(Ignore),  Join),
            (GROUP_ROOM,   Some(COLLABORATOR),     Some(Ignore),  Join),
            (OTHER_ROOM,   Some(COLLABORATOR),     Some(Ignore),  Decline),
            (OTHER_ROOM,   None,                   None,          Undecided),
            (GROUP_ROOM,   None,                   None,          Undecided),
        ];
        let legacy = PolicyHandler(InvitePolicy::Legacy);
        let owner_only = PolicyHandler(InvitePolicy::OwnerOnly);
        for (room, inviter, legacy_live, owner) in rows {
            assert_eq!(
                invite_decision(&owner_only, room, *inviter, TARGET_MIXED),
                *owner,
                "owner_only room {room} inviter {inviter:?}"
            );
            if let Some(inviter) = inviter {
                assert_eq!(
                    live_invite_decision(&owner_only, room, inviter, TARGET_MIXED),
                    *owner,
                    "owner_only live room {room} inviter {inviter}"
                );
                assert_eq!(
                    live_invite_decision(&legacy, room, inviter, TARGET_MIXED),
                    legacy_live.expect("a known inviter has a Legacy live verdict"),
                    "legacy live room {room} inviter {inviter}"
                );
            }
        }
    }

    /// Legacy live auto-join is the pre-R17 check, nothing else: Join exactly
    /// when `authorize` admits the inviter, otherwise Ignore. It never
    /// declines, whatever the room (bound or not) and whatever the handler.
    #[test]
    fn legacy_live_path_never_declines() {
        let delivered = TARGET_MIXED.to_ascii_lowercase();
        let inviters = [TARGET_MIXED, delivered.as_str(), STRANGER, COLLABORATOR, ""];
        let rooms = [DM_ROOM, GROUP_ROOM, OTHER_ROOM, UNKNOWN_ROOM, ""];
        let handlers: [&dyn MessageHandler; 3] = [
            &DefaultHandler,
            &RoomPolicyHandler,
            &PolicyHandler(InvitePolicy::Legacy),
        ];
        for h in handlers {
            assert_eq!(h.invite_policy(), InvitePolicy::Legacy);
            for room in rooms {
                for inviter in inviters {
                    let want = if h.authorize(inviter, TARGET_MIXED) {
                        InviteDecision::Join
                    } else {
                        InviteDecision::Ignore
                    };
                    assert_eq!(
                        live_invite_decision(h, room, inviter, TARGET_MIXED),
                        want,
                        "{} room {room:?} inviter {inviter:?}",
                        h.role()
                    );
                }
            }
        }
    }

    /// Legacy cycle start is the pre-R17 join-all path: one
    /// `join_invited_rooms` (every pending invite, inviter never consulted),
    /// then `mark_dm` for each room it joined. No `pending_invites`, no
    /// per-invite decision, no decline.
    #[tokio::test]
    async fn legacy_cycle_start_is_the_join_all_path() {
        let handlers: [&dyn MessageHandler; 3] = [
            &DefaultHandler,
            &RoomPolicyHandler,
            &PolicyHandler(InvitePolicy::Legacy),
        ];
        for h in handlers {
            let fake = FakeInvites::new();
            accept_pending_invites(&fake, h, TARGET_MIXED).await;
            let mut want = vec!["join_invited_rooms".to_string()];
            want.extend(
                pending()
                    .iter()
                    .map(|i| format!("mark_dm {} {TARGET_MIXED}", i.room_id)),
            );
            assert_eq!(fake.calls(), want, "{}", h.role());
        }
    }

    /// OwnerOnly cycle start: each pending invite decided by
    /// `invite_decision`. The target's and the bound room's are joined (and
    /// handed to `mark_dm`, which refuses any non 1:1), the stranger's is
    /// declined, the unknown inviter's is left pending.
    #[tokio::test]
    async fn owner_only_cycle_start_gates_each_invite() {
        let fake = FakeInvites::new();
        accept_pending_invites(&fake, &PolicyHandler(InvitePolicy::OwnerOnly), TARGET_MIXED).await;
        assert_eq!(
            fake.calls(),
            vec![
                "pending_invites".to_string(),
                format!("join {DM_ROOM}"),
                format!("decline {OTHER_ROOM}"),
                format!("join {GROUP_ROOM}"),
                format!("mark_dm {DM_ROOM} {TARGET_MIXED}"),
                format!("mark_dm {GROUP_ROOM} {TARGET_MIXED}"),
            ]
        );
    }
}

#[cfg(test)]
mod watermark_tests {
    use super::auth_tests::{DM_ROOM, GROUP_ROOM, OTHER_ROOM};
    use super::{now_epoch_ms, room_watermark_file, InboundWatermarks, Watermark};
    use std::path::PathBuf;

    /// Fresh per-test store dir under the OS temp dir (no tempfile dep: the
    /// crate has none, and pid + counter is unique enough for `cargo test`).
    fn temp_store(tag: &str) -> PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "aqua-relay-wm-{}-{}-{tag}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed),
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn absent_file_falls_back_to_now_and_seeds() {
        let dir = temp_store("absent");
        let before = now_epoch_ms();
        let wm = Watermark::load_or_seed(&dir);
        let after = now_epoch_ms();
        // Seeded to "now" (old behavior preserved on first run)...
        assert!(wm.get() >= before && wm.get() <= after);
        // ...and the seed is already on disk, so an immediate restart resumes
        // from it instead of re-seeding.
        assert_eq!(Watermark::load(&dir.join(Watermark::FILE_NAME)), Some(wm.get()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The backfill's ascending sort is load-bearing, not tidiness.
    ///
    /// `dispatch` gates on `ts <= watermark` and advances the watermark on every
    /// dispatch, so handing it the NEWEST missed message first marks that instant
    /// as seen and turns every older missed message into backlog. `/messages`
    /// pages BACKWARD (newest first), which is exactly the order that loses data,
    /// so `backfill_missed` sorts by timestamp before it dispatches. Removing
    /// that sort is silent: the code still compiles, still logs the same count,
    /// and drops everything but the newest message per cycle.
    #[test]
    fn backfill_order_matters_newest_first_would_swallow_the_rest() {
        let dir = temp_store("backfill-order");
        let path = dir.join(Watermark::FILE_NAME);
        // Three missed messages, as `/messages` returns them: newest first.
        let as_paginated = [300_u64, 200, 100];

        // Wrong order: the first advance buries the other two.
        std::fs::write(&path, "50\n").unwrap();
        let wm = Watermark::load_or_seed(&dir);
        let delivered: Vec<u64> = as_paginated
            .iter()
            .copied()
            .filter(|ts| {
                let fresh = *ts > wm.get();
                if fresh {
                    wm.advance(*ts);
                }
                fresh
            })
            .collect();
        assert_eq!(delivered, vec![300], "newest-first drops the older two");

        // What `backfill_missed` actually does: oldest first, all three land.
        std::fs::write(&path, "50\n").unwrap();
        let wm = Watermark::load_or_seed(&dir);
        let mut ordered = as_paginated;
        ordered.sort();
        let delivered: Vec<u64> = ordered
            .iter()
            .copied()
            .filter(|ts| {
                let fresh = *ts > wm.get();
                if fresh {
                    wm.advance(*ts);
                }
                fresh
            })
            .collect();
        assert_eq!(delivered, vec![100, 200, 300]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn unparsable_file_falls_back_to_now() {
        let dir = temp_store("garbage");
        let path = dir.join(Watermark::FILE_NAME);
        std::fs::write(&path, "not-a-timestamp\n").unwrap();
        let before = now_epoch_ms();
        let wm = Watermark::load_or_seed(&dir);
        assert!(wm.get() >= before, "garbage must fall back to now");
        // The garbage was replaced by the fresh seed.
        assert_eq!(Watermark::load(&path), Some(wm.get()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn advance_persists_and_reloads_across_restart() {
        let dir = temp_store("roundtrip");
        let wm = Watermark::load_or_seed(&dir);
        let ts = wm.get() + 60_000;
        wm.advance(ts);
        assert_eq!(wm.get(), ts);
        // A "restarted daemon" (fresh load from the same store dir) resumes
        // from the persisted value, not from "now".
        let reloaded = Watermark::load_or_seed(&dir);
        assert_eq!(reloaded.get(), ts);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn advance_is_monotonic_in_memory_and_on_disk() {
        let dir = temp_store("monotonic");
        let path = dir.join(Watermark::FILE_NAME);
        let wm = Watermark::load_or_seed(&dir);
        let newer = wm.get() + 1_000;
        wm.advance(newer);
        // An older (or equal) timestamp must neither regress memory nor disk.
        wm.advance(newer - 500);
        wm.advance(newer);
        assert_eq!(wm.get(), newer);
        assert_eq!(Watermark::load(&path), Some(newer));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_handles_trailing_whitespace() {
        let dir = temp_store("trim");
        let path = dir.join(Watermark::FILE_NAME);
        std::fs::write(&path, "1749740000000\n").unwrap();
        assert_eq!(Watermark::load(&path), Some(1_749_740_000_000));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `dispatch`'s gate, against the watermark it picks for `room`: drop
    /// `ts <= watermark`, else advance and deliver.
    fn offer(wms: &InboundWatermarks, room: &str, ts: u64) -> bool {
        let wm = wms.for_room(room);
        let fresh = ts > wm.get();
        if fresh {
            wm.advance(ts);
        }
        fresh
    }

    fn file_names(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    /// The bug a bound room exists for: matrix-sdk hands a sync's rooms over in
    /// room-id order, so a newer message in one room can be dispatched before
    /// an older one in another. With a watermark of its own, neither buries the
    /// other, in either order, and each one advances only its own on disk.
    #[test]
    fn bound_room_and_dm_do_not_bury_each_other() {
        let dir = temp_store("bound-order");
        std::fs::write(dir.join(Watermark::FILE_NAME), "50\n").unwrap();
        let room_file = dir.join(room_watermark_file(GROUP_ROOM));
        std::fs::write(&room_file, "50\n").unwrap();
        let wms = InboundWatermarks::load_or_seed(&dir, &[GROUP_ROOM.to_string()]);

        // A newer DM message first, then an older one in the bound room.
        assert!(offer(&wms, DM_ROOM, 300));
        assert!(offer(&wms, GROUP_ROOM, 200), "the DM must not bury the bound room");
        // A newer bound-room message first, then an older DM message.
        assert!(offer(&wms, GROUP_ROOM, 500));
        assert!(offer(&wms, DM_ROOM, 400), "the bound room must not bury the DM");

        // Each still dedupes on its own.
        assert!(!offer(&wms, DM_ROOM, 400));
        assert!(!offer(&wms, GROUP_ROOM, 500));
        // Any room that is not bound shares the global watermark, as before.
        assert!(!offer(&wms, OTHER_ROOM, 350));
        assert!(offer(&wms, OTHER_ROOM, 450));

        assert_eq!(Watermark::load(&dir.join(Watermark::FILE_NAME)), Some(450));
        assert_eq!(Watermark::load(&room_file), Some(500));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// No bound rooms: one global watermark for every room, nothing else on
    /// disk, and the cross-room burying it has always had (documented on
    /// `authorize_in_room`) is unchanged.
    #[test]
    fn without_bound_rooms_one_global_watermark_as_before() {
        let dir = temp_store("unbound");
        std::fs::write(dir.join(Watermark::FILE_NAME), "50\n").unwrap();
        let wms = InboundWatermarks::load_or_seed(&dir, &[]);
        for room in [DM_ROOM, GROUP_ROOM, OTHER_ROOM, ""] {
            assert!(std::ptr::eq(wms.for_room(room), wms.global()), "{room:?}");
            assert!(!wms.is_bound(room), "{room:?}");
        }
        assert!(offer(&wms, DM_ROOM, 300));
        assert!(!offer(&wms, GROUP_ROOM, 200), "one shared watermark, as today");
        assert_eq!(file_names(&dir), vec![Watermark::FILE_NAME.to_string()]);
        assert_eq!(Watermark::load(&dir.join(Watermark::FILE_NAME)), Some(300));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A bound room's watermark is seeded and persisted exactly like the global
    /// one: absent file -> "now", written at once; advances survive a restart;
    /// the global file is a separate value it never writes.
    #[test]
    fn bound_room_watermark_seeds_persists_and_reloads() {
        let dir = temp_store("bound-persist");
        let bound = [GROUP_ROOM.to_string()];
        let room_file = dir.join(room_watermark_file(GROUP_ROOM));
        let before = now_epoch_ms();
        let wms = InboundWatermarks::load_or_seed(&dir, &bound);
        let after = now_epoch_ms();
        let seeded = wms.for_room(GROUP_ROOM).get();
        assert!(seeded >= before && seeded <= after);
        assert_eq!(Watermark::load(&room_file), Some(seeded));
        let global = wms.global().get();

        wms.for_room(GROUP_ROOM).advance(seeded + 60_000);
        let reloaded = InboundWatermarks::load_or_seed(&dir, &bound);
        assert_eq!(reloaded.for_room(GROUP_ROOM).get(), seeded + 60_000);
        assert_eq!(reloaded.global().get(), global);
        assert_eq!(Watermark::load(&dir.join(Watermark::FILE_NAME)), Some(global));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn duplicate_bound_room_opens_one_watermark() {
        let dir = temp_store("bound-dup");
        let wms = InboundWatermarks::load_or_seed(
            &dir,
            &[GROUP_ROOM.to_string(), GROUP_ROOM.to_string()],
        );
        assert_eq!(wms.rooms.len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Room ids differing anywhere map to different files; none leaves the
    /// store dir; none collides with the global file or any `.tmp` file.
    #[test]
    fn room_watermark_file_is_injective_and_flat() {
        let ids = [
            GROUP_ROOM,
            "!grouproom:matrix.inblock.org",
            "!grouproom:matrix.inblock.io.tmp",
            "!group.room:x",
            "!group%2Eroom:x",
            "!GroupRoom:x",
            "!grouproom:x",
            "!../../etc:x",
            "!r\u{00e4}um:x",
        ];
        let names: Vec<String> = ids.iter().map(|id| room_watermark_file(id)).collect();
        let mut unique = names.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), names.len(), "{names:?}");
        let prefix = "inbound-watermark.room.";
        for name in &names {
            let escaped = name.strip_prefix(prefix).unwrap();
            assert!(!escaped.contains(['/', '.']), "{name}");
            assert_ne!(name, Watermark::FILE_NAME);
        }
        assert_eq!(
            room_watermark_file(GROUP_ROOM),
            "inbound-watermark.room.%21grouproom%3Amatrix%2Einblock%2Eio"
        );
        // The global temp file name is what it always was.
        let global = std::path::Path::new("/s").join(Watermark::FILE_NAME);
        assert_eq!(Watermark::tmp_path(&global), std::path::Path::new("/s/inbound-watermark.tmp"));
        assert_eq!(global.with_extension("tmp"), Watermark::tmp_path(&global));
        // Each room has its own temp file, not one shared `.room.tmp`.
        let tmps: Vec<PathBuf> =
            names.iter().map(|n| Watermark::tmp_path(&std::path::Path::new("/s").join(n))).collect();
        let mut unique_tmps = tmps.clone();
        unique_tmps.sort();
        unique_tmps.dedup();
        assert_eq!(unique_tmps.len(), tmps.len());
    }
}

#[cfg(test)]
mod restart_path_tests {
    use super::auth_tests::{
        DefaultHandler, RoomPolicyHandler, COLLABORATOR, DM_ROOM, GROUP_ROOM, OTHER_ROOM,
    };
    use super::{
        journal_sender, redelivery_for, redelivery_target, replay_admitted, replay_sender,
        InboundMessage, MessageHandler, Redelivery, ReplyTarget, ThreadReply, WorkItem,
        WorkState,
    };

    const TARGET: &str = "@did-key-zDnaePeer:matrix.inblock.io";

    fn item(room: &str, sender: Option<&str>) -> WorkItem {
        WorkItem {
            event_id: "$e".to_string(),
            room_id: room.to_string(),
            ts_ms: 1,
            msgtype: "m.text".to_string(),
            body: "b".to_string(),
            state: WorkState::Pending,
            sender: sender.map(str::to_string),
            thread_root: None,
        }
    }

    /// Only someone other than the target, only in a bound room. The target's
    /// own (lowercased, as Synapse delivers it) MXID never counts as someone
    /// else, and outside a bound room nothing is journalled whoever sent it,
    /// so a handler without bound rooms writes exactly the old journal.
    #[test]
    fn journal_sender_only_for_others_in_bound_rooms() {
        let delivered = TARGET.to_ascii_lowercase();
        assert_eq!(journal_sender(COLLABORATOR, true, TARGET).as_deref(), Some(COLLABORATOR));
        assert_eq!(journal_sender(&delivered, true, TARGET), None);
        assert_eq!(journal_sender(TARGET, true, TARGET), None);
        assert_eq!(journal_sender(COLLABORATOR, false, TARGET), None);
        assert_eq!(journal_sender(&delivered, false, TARGET), None);
    }

    #[test]
    fn replay_presents_the_journalled_sender() {
        assert_eq!(replay_sender(&item(GROUP_ROOM, Some(COLLABORATOR)), TARGET), COLLABORATOR);
        // No journalled sender (the target's, or an item from before the
        // field): the target, exactly as before.
        assert_eq!(replay_sender(&item(GROUP_ROOM, None), TARGET), TARGET);
        assert_eq!(replay_sender(&item(DM_ROOM, None), TARGET), TARGET);
    }

    /// A journalled sender is replayed only while the policy still admits them
    /// in that room; a narrowed policy (here: the override gone) drops it. An
    /// item without one is replayed unchecked, as before.
    #[test]
    fn replay_rechecks_only_a_journalled_sender() {
        let collab_in_group = item(GROUP_ROOM, Some(COLLABORATOR));
        assert!(replay_admitted(&RoomPolicyHandler, &collab_in_group, TARGET));
        assert!(!replay_admitted(&DefaultHandler, &collab_in_group, TARGET));
        assert!(!replay_admitted(&RoomPolicyHandler, &item(DM_ROOM, Some(COLLABORATOR)), TARGET));
        for room in [DM_ROOM, GROUP_ROOM, OTHER_ROOM] {
            assert!(replay_admitted(&DefaultHandler, &item(room, None), TARGET));
            assert!(replay_admitted(&RoomPolicyHandler, &item(room, None), TARGET));
        }
    }

    /// A message in a thread is answered in that thread when it arrived in a
    /// room the answer belongs in (the DM with the target, or a bound room); a
    /// thread in any other room is answered in the DM as before, and a message
    /// outside a thread keeps the old routing exactly.
    #[test]
    fn redelivery_of_a_threaded_message_goes_back_into_its_thread() {
        let bound = [GROUP_ROOM.to_string()];
        let threaded = |room| WorkItem {
            thread_root: Some("$root:x".to_string()),
            ..item(room, None)
        };
        let thread_in = |room: &str| {
            Redelivery::Thread(ThreadReply {
                room_id: room.to_string(),
                target: ReplyTarget {
                    event_id: "$e".to_string(),
                    thread_root: Some("$root:x".to_string()),
                },
            })
        };
        // the DM with the target, and a bound room: into the thread
        assert_eq!(redelivery_for(&threaded(DM_ROOM), &bound, Some(DM_ROOM)), thread_in(DM_ROOM));
        assert_eq!(redelivery_for(&threaded(GROUP_ROOM), &bound, Some(DM_ROOM)), thread_in(GROUP_ROOM));
        assert_eq!(redelivery_for(&threaded(GROUP_ROOM), &bound, None), thread_in(GROUP_ROOM));
        // a thread in some other room (or no DM known): the DM, as before
        assert_eq!(redelivery_for(&threaded(OTHER_ROOM), &bound, Some(DM_ROOM)), Redelivery::TargetDm);
        assert_eq!(redelivery_for(&threaded(DM_ROOM), &bound, None), Redelivery::TargetDm);
        // no thread: the old routing, whatever the DM room is
        for room in [DM_ROOM, GROUP_ROOM, OTHER_ROOM] {
            for dm in [None, Some(DM_ROOM)] {
                assert_eq!(
                    redelivery_for(&item(room, None), &bound, dm),
                    redelivery_target(room, &bound)
                );
            }
        }
    }

    /// The thread an answer goes to comes from the inbound message: only a
    /// threaded one yields a target, so a plain message is answered with no
    /// reply relation at all.
    #[test]
    fn thread_reply_only_for_a_threaded_message() {
        let msg = |thread_root| InboundMessage {
            sender_mxid: TARGET,
            sender_did: None,
            event_id: "$q:x",
            room_id: DM_ROOM,
            timestamp_ms: 1,
            msgtype: "m.text",
            body: "hi",
            media: None,
            thread_root,
        };
        assert_eq!(msg(None).thread_reply(), None);
        assert_eq!(
            msg(Some("$root:x")).thread_reply(),
            Some(ThreadReply {
                room_id: DM_ROOM.to_string(),
                target: ReplyTarget {
                    event_id: "$q:x".to_string(),
                    thread_root: Some("$root:x".to_string()),
                },
            })
        );
    }

    #[test]
    fn redelivery_goes_back_into_a_bound_room_only() {
        let bound = [GROUP_ROOM.to_string()];
        assert_eq!(redelivery_target(GROUP_ROOM, &bound), Redelivery::Room(GROUP_ROOM));
        assert_eq!(redelivery_target(DM_ROOM, &bound), Redelivery::TargetDm);
        assert_eq!(redelivery_target(OTHER_ROOM, &bound), Redelivery::TargetDm);
        // Exact compare: no case fold, no prefix match.
        assert_eq!(
            redelivery_target(&GROUP_ROOM.to_ascii_uppercase(), &bound),
            Redelivery::TargetDm
        );
        assert_eq!(redelivery_target("!grouproom", &bound), Redelivery::TargetDm);
        // No bound rooms: every reply goes to the target DM, as before.
        for room in [DM_ROOM, GROUP_ROOM, OTHER_ROOM, ""] {
            assert_eq!(redelivery_target(room, &[]), Redelivery::TargetDm);
        }
    }

    #[test]
    fn default_handler_binds_no_room() {
        assert!(DefaultHandler.bound_rooms().is_empty());
    }
}

#[cfg(test)]
mod backfill_verdict_tests {
    use super::auth_tests::{
        DefaultHandler, RoomPolicyHandler, COLLABORATOR, DM_ROOM, GROUP_ROOM, OTHER_ROOM,
    };
    use super::{
        backfill_sender_admitted, backfill_verdict, mxid_authorized, BackfillVerdict,
        MessageHandler,
    };

    const PEER: &str = "@did-key-z6mkpeer:matrix.inblock.io";
    const AGENT: &str = "@did-key-z6mkagent:matrix.inblock.io";
    const WATERMARK: u64 = 1_789_333_555_964;

    fn verdict(ts: u64, sender: &str, utd: bool) -> BackfillVerdict {
        backfill_verdict(ts, WATERMARK, mxid_authorized(sender, PEER), utd)
    }

    /// The fleet symptom of 2026-09-25: after the peer's last message the DM
    /// fills with the agent's own replies and streaming edits, all newer than
    /// the watermark. They must not be counted as owed (they were: "backfill
    /// found 8 message(s)" on every cycle for Marina, with 0 dispatched).
    #[test]
    fn own_messages_newer_than_the_watermark_are_not_owed() {
        for i in 1..=8 {
            assert_eq!(verdict(WATERMARK + i * 1_000, AGENT, false), BackfillVerdict::Skip);
        }
    }

    #[test]
    fn peer_message_newer_than_the_watermark_is_dispatched() {
        assert_eq!(verdict(WATERMARK + 1, PEER, false), BackfillVerdict::Dispatch);
    }

    /// Synapse lowercases localparts; the peer check must stay case-insensitive
    /// here exactly as it is in `dispatch`, or backfill would skip the peer.
    #[test]
    fn peer_check_matches_dispatch_authorization() {
        let lowered = PEER.to_ascii_lowercase();
        assert_eq!(
            backfill_verdict(WATERMARK + 1, WATERMARK, mxid_authorized(&lowered, PEER), false),
            BackfillVerdict::Dispatch
        );
    }

    #[test]
    fn already_handled_peer_message_is_skipped() {
        assert_eq!(verdict(WATERMARK, PEER, false), BackfillVerdict::Skip);
        assert_eq!(verdict(WATERMARK - 1, PEER, false), BackfillVerdict::Skip);
    }

    /// Only the peer's undecryptable events are a key-sharing signal worth a
    /// warning; the agent's own are not the peer's problem.
    #[test]
    fn undecryptable_counts_only_for_the_peer() {
        assert_eq!(verdict(WATERMARK + 1, PEER, true), BackfillVerdict::Undecryptable);
        assert_eq!(verdict(WATERMARK + 1, AGENT, true), BackfillVerdict::Skip);
        assert_eq!(verdict(WATERMARK - 1, PEER, true), BackfillVerdict::Skip);
    }

    /// Verdict for one event in `room`, through the same room-aware sender
    /// check `backfill_missed` uses.
    fn room_verdict<H: MessageHandler>(
        h: &H,
        ts: u64,
        sender: &str,
        room: &str,
        utd: bool,
    ) -> BackfillVerdict {
        backfill_verdict(ts, WATERMARK, backfill_sender_admitted(h, Some(sender), room, PEER), utd)
    }

    /// Backfill must agree with `dispatch` about who is admitted where: a
    /// sender a room policy admits is owed its missed messages in that room,
    /// and only there, or a message it sent during the handler-less window
    /// would be lost (or, the other way round, admitted in the wrong room).
    #[test]
    fn backfill_owes_room_scoped_sender_only_in_its_room() {
        use BackfillVerdict::{Dispatch, Skip, Undecryptable};
        let h = RoomPolicyHandler;
        let fresh = WATERMARK + 1;
        assert_eq!(room_verdict(&h, fresh, COLLABORATOR, GROUP_ROOM, false), Dispatch);
        assert_eq!(room_verdict(&h, fresh, COLLABORATOR, DM_ROOM, false), Skip);
        assert_eq!(room_verdict(&h, fresh, COLLABORATOR, OTHER_ROOM, false), Skip);
        // Its undecryptable events count as a key-sharing signal only where it
        // is admitted.
        assert_eq!(room_verdict(&h, fresh, COLLABORATOR, GROUP_ROOM, true), Undecryptable);
        assert_eq!(room_verdict(&h, fresh, COLLABORATOR, DM_ROOM, true), Skip);
        // The watermark still gates it like any other sender.
        assert_eq!(room_verdict(&h, WATERMARK, COLLABORATOR, GROUP_ROOM, false), Skip);
        // The target stays owed everywhere; the agent's own messages nowhere.
        for room in [DM_ROOM, GROUP_ROOM, OTHER_ROOM] {
            assert_eq!(room_verdict(&h, fresh, PEER, room, false), Dispatch);
            assert_eq!(room_verdict(&h, fresh, AGENT, room, false), Skip);
        }
    }

    /// Without an override the room-aware backfill check is the old peer
    /// check: the target in any room, nobody else in any room.
    #[test]
    fn backfill_default_handler_owes_only_the_target() {
        use BackfillVerdict::{Dispatch, Skip};
        let h = DefaultHandler;
        let fresh = WATERMARK + 1;
        for room in [DM_ROOM, GROUP_ROOM, OTHER_ROOM] {
            assert_eq!(room_verdict(&h, fresh, PEER, room, false), Dispatch);
            assert_eq!(room_verdict(&h, fresh, COLLABORATOR, room, false), Skip);
            assert_eq!(room_verdict(&h, fresh, AGENT, room, false), Skip);
        }
    }

    #[test]
    fn backfill_event_without_sender_is_never_admitted() {
        assert!(!backfill_sender_admitted(&DefaultHandler, None, DM_ROOM, PEER));
        assert!(!backfill_sender_admitted(&RoomPolicyHandler, None, GROUP_ROOM, PEER));
    }
}
