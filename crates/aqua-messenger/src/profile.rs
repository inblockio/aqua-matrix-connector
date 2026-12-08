//! A messenger **profile**: which identity the tools speak for, who may be
//! messaged by default, which tools are exposed, and the limits. The host
//! "Aqua System" bridge and an embedded agent differ only in their profile;
//! the policy code ([`crate::engine`]) and the tool surface
//! ([`crate::jsonrpc`]) are shared.
//!
//! `wait_for_reply` is OFF in the default profile and in
//! [`Profile::embedded_agent`] (Tim, 2026-09-29): a turn-based agent receives
//! its owner's answer as its next turn, and a blocking wait inside a turn
//! stalls it. Only the host bridge profile ([`Profile::host`]) turns it on,
//! explicitly, so the host behaviour is unchanged. A disabled tool is not
//! listed at all, and the engine refuses it if called anyway.
//!
//! What the inbox holds and whether sessions mark messages processed is the
//! profile's [`InboxPolicy`] (instance config, default = the behaviour from
//! before those settings). `mark_processed` is offered exactly when the policy
//! tracks processing ([`Profile::with_inbox`]), so the tool list cannot drift
//! from the policy.

use crate::attachments::AttachmentPolicy;
use crate::inbox::InboxPolicy;
use crate::jsonrpc::{
    TOOL_NAMES, T_DELETE_MESSAGE, T_FETCH_ATTACHMENT, T_LIST_RECIPIENTS, T_MARK_PROCESSED,
    T_READ_INBOX, T_SEND_FILE, T_SEND_MESSAGE, T_WAIT_FOR_REPLY,
};

/// Size, rate and wait limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Largest Markdown body accepted by `send_message`, in bytes.
    pub max_message_bytes: usize,
    /// Largest file accepted by `send_file`, in bytes.
    pub max_file_bytes: u64,
    /// Per-target (person or room) send budget: at most this many sends ...
    pub rate_count: usize,
    /// ... per this many seconds (sliding window).
    pub rate_window_secs: u64,
    /// Longest `wait_for_reply` (only relevant where it is enabled).
    pub max_wait_secs: u64,
}

impl Limits {
    /// Human-readable description of `rate_window_secs` (preserves exact `"N minutes"`
    /// wording for whole-minute windows and falls back to `"Ns"` otherwise).
    pub fn format_rate_window(&self) -> String {
        if self.rate_window_secs >= 60 && self.rate_window_secs % 60 == 0 {
            format!("{} minutes", self.rate_window_secs / 60)
        } else {
            format!("{}s", self.rate_window_secs)
        }
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_message_bytes: 20_000,
            max_file_bytes: 10 * 1024 * 1024,
            rate_count: 20,
            rate_window_secs: 600,
            max_wait_secs: 600,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Profile {
    /// Identity name used in texts and framing ("Aqua System").
    pub label: String,
    /// MCP `serverInfo.name`.
    pub server_name: String,
    /// Who must approve messaging anyone new ("Tim", "your owner").
    pub approver: String,
    /// Allow-list name used when `to` is omitted (the embedded agent's owner).
    /// `None` = `to` is required (host bridge).
    pub default_to: Option<String>,
    /// Append the `<sub>via cwd@host</sub>` origin tag to outgoing messages
    /// (host: many sessions share one identity; an agent speaks for itself).
    pub tag_origin: bool,
    /// Extra sentence on `read_inbox` about who shares the inbox.
    pub inbox_note: String,
    /// The tools exposed. Always listed in canonical [`TOOL_NAMES`] order.
    pub tools: Vec<&'static str>,
    pub limits: Limits,
    pub attachments: AttachmentPolicy,
    /// What the inbox holds, and whether handled messages are marked
    /// processed. Set with [`Profile::with_inbox`].
    pub inbox: InboxPolicy,
}

impl Default for Profile {
    /// The shared default: [`Profile::embedded_agent`] for an unnamed agent
    /// whose owner is `owner`. No `wait_for_reply`.
    fn default() -> Self {
        Self::embedded_agent("this agent", "owner")
    }
}

impl Profile {
    /// The host-wide "Aqua System" bridge: the six base tools
    /// (`wait_for_reply` enabled explicitly here and only here) plus
    /// `delete_message` (host only), origin tags, no default recipient.
    pub fn host() -> Self {
        Self {
            label: "Aqua System".into(),
            server_name: "aqua-system-bridge-mcp".into(),
            approver: "Tim".into(),
            default_to: None,
            tag_origin: true,
            inbox_note: "The inbox is shared by all sessions on this host.".into(),
            tools: vec![
                T_SEND_MESSAGE,
                T_SEND_FILE,
                T_LIST_RECIPIENTS,
                T_READ_INBOX,
                T_FETCH_ATTACHMENT,
                T_DELETE_MESSAGE,
            ],
            limits: Limits::default(),
            attachments: AttachmentPolicy::default(),
            inbox: InboxPolicy::default(),
        }
        .with_wait_for_reply()
    }

    /// The default tooling of an agent embedding the connector: its own
    /// identity, `to` defaults to the owner, no origin tag. `wait_for_reply`
    /// is OFF (an embedded agent receives its owner's replies as its next
    /// turn); enable it explicitly with [`Profile::with_wait_for_reply`].
    pub fn embedded_agent(label: &str, owner_name: &str) -> Self {
        Self {
            label: label.into(),
            server_name: "aqua-messenger-mcp".into(),
            approver: "your owner".into(),
            default_to: Some(owner_name.into()),
            tag_origin: false,
            inbox_note:
                "The inbox holds messages to this agent from allow-listed people and rooms.".into(),
            tools: vec![
                T_SEND_MESSAGE,
                T_SEND_FILE,
                T_LIST_RECIPIENTS,
                T_READ_INBOX,
                T_FETCH_ATTACHMENT,
            ],
            limits: Limits::default(),
            attachments: AttachmentPolicy::default(),
            inbox: InboxPolicy::default(),
        }
    }

    /// Opt in to `wait_for_reply` (explicit configuration only).
    pub fn with_wait_for_reply(mut self) -> Self {
        if !self.tools.contains(&T_WAIT_FOR_REPLY) {
            self.tools.push(T_WAIT_FOR_REPLY);
        }
        self.normalize();
        self
    }

    /// Set the inbox policy; `mark_processed` is offered exactly when it
    /// tracks processing.
    pub fn with_inbox(mut self, policy: InboxPolicy) -> Self {
        self.inbox = policy;
        self.tools.retain(|t| *t != T_MARK_PROCESSED);
        if policy.track_processed {
            self.tools.push(T_MARK_PROCESSED);
        }
        self.normalize();
        self
    }

    /// Drop `wait_for_reply`.
    pub fn without_wait_for_reply(mut self) -> Self {
        self.tools.retain(|t| *t != T_WAIT_FOR_REPLY);
        self
    }

    /// Keep `tools` deduplicated and in canonical order.
    fn normalize(&mut self) {
        let mut out: Vec<&'static str> = TOOL_NAMES
            .iter()
            .copied()
            .filter(|t| self.tools.contains(t))
            .collect();
        out.dedup();
        self.tools = out;
    }

    pub fn has_tool(&self, name: &str) -> bool {
        self.tools.contains(&name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wait_for_reply_is_host_only() {
        assert!(!Profile::default().has_tool(T_WAIT_FOR_REPLY));
        assert!(!Profile::embedded_agent("A", "owner").has_tool(T_WAIT_FOR_REPLY));
        let host = Profile::host();
        assert!(host.has_tool(T_WAIT_FOR_REPLY));
        // canonical order, wait_for_reply before fetch_attachment as before
        let mut host_tools = TOOL_NAMES[..6].to_vec();
        host_tools.push(T_DELETE_MESSAGE);
        assert_eq!(host.tools, host_tools);
        let opted = Profile::embedded_agent("A", "o").with_wait_for_reply();
        assert_eq!(opted.tools, TOOL_NAMES[..6].to_vec());
        assert!(!opted.without_wait_for_reply().has_tool(T_WAIT_FOR_REPLY));
    }

    #[test]
    fn delete_message_is_host_only() {
        assert!(Profile::host().has_tool(T_DELETE_MESSAGE));
        assert!(!Profile::default().has_tool(T_DELETE_MESSAGE));
        let embedded = Profile::embedded_agent("A", "owner").with_wait_for_reply();
        assert!(!embedded.has_tool(T_DELETE_MESSAGE));
        // it survives the inbox policy and the wait_for_reply switches
        let host = Profile::host().without_wait_for_reply();
        assert!(host.has_tool(T_DELETE_MESSAGE));
        assert!(host.with_wait_for_reply().has_tool(T_DELETE_MESSAGE));
    }

    #[test]
    fn mark_processed_follows_the_inbox_policy() {
        for p in [Profile::host(), Profile::default()] {
            assert!(!p.inbox.track_processed);
            assert!(!p.has_tool(T_MARK_PROCESSED));
        }
        let track = InboxPolicy {
            track_processed: true,
            ..InboxPolicy::default()
        };
        let host = Profile::host().with_inbox(track);
        assert!(host.has_tool(T_MARK_PROCESSED));
        assert_eq!(host.tools, TOOL_NAMES.to_vec());
        let off = host.with_inbox(InboxPolicy::default());
        assert!(!off.has_tool(T_MARK_PROCESSED));
        assert!(off.has_tool(T_WAIT_FOR_REPLY));
    }

    #[test]
    fn format_rate_window_preserves_minutes_and_handles_seconds() {
        let mut l = Limits::default();
        assert_eq!(l.format_rate_window(), "10 minutes");
        l.rate_window_secs = 60;
        assert_eq!(l.format_rate_window(), "1 minutes");
        l.rate_window_secs = 45;
        assert_eq!(l.format_rate_window(), "45s");
        l.rate_window_secs = 90;
        assert_eq!(l.format_rate_window(), "90s");
    }
}
