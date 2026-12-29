use crate::agents::{ChildTracking, EventSource, profile};
use crate::children::child_key;
use crate::normalize::capped;
use crate::protocol::Agent;
use std::io;

pub(crate) const OPENCODE_PLUGIN_UNLOADED: &str = "session.plugin.unloaded";

#[derive(Clone, Copy)]
pub(crate) enum SessionContext {
    Foreground,
    Background,
    Parallel,
    StartedParallel,
    Selected,
    SelectedParallel,
    Relocated(u64),
    Withdrawn,
}

// These fields only hint at a session's role. Reading them leniently keeps a wrongly typed
// hint from discarding a status event that normalize already accepted.
struct Hints<'a>(&'a serde_json::Value);

impl<'a> Hints<'a> {
    fn present(&self, name: &str) -> bool {
        self.0.get(name).is_some_and(|value| !value.is_null())
    }

    fn text(&self, name: &str) -> Option<&'a str> {
        self.0.get(name).and_then(serde_json::Value::as_str)
    }
}

pub(crate) fn subagent_id(input: &serde_json::Value) -> Option<&str> {
    input
        .get("agent_id")
        .and_then(serde_json::Value::as_str)
        .filter(|id| !id.is_empty())
}

#[cfg(test)]
fn invalid_metadata(e: &serde_json::Error) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "invalid lifecycle metadata at line {} column {}",
            e.line(),
            e.column()
        ),
    )
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ChildClaim {
    Root,
    Agent {
        child_key: String,
        starts: bool,
    },
    Spawned {
        child_key: String,
        parent_session_id: String,
    },
    MaybeLinked {
        child_key: String,
    },
}

impl ChildClaim {
    pub(crate) fn from_value(
        agent: Agent,
        event: &str,
        native: &serde_json::Value,
        session_id: &str,
    ) -> Self {
        let hints = Hints(native);
        match profile(agent).child_tracking {
            ChildTracking::Untracked => Self::Root,
            ChildTracking::SharedSession { child_start, .. } => {
                subagent_id(hints.0).map_or(Self::Root, |agent_id| Self::Agent {
                    child_key: child_key(agent_id),
                    starts: event == child_start,
                })
            }
            ChildTracking::LinkedSessions { .. } => {
                if event != "SessionStart" {
                    return Self::MaybeLinked {
                        child_key: child_key(session_id),
                    };
                }
                match hints
                    .text("calling_session_id")
                    .map(|value| capped(value.to_string()))
                {
                    Some(parent) if !parent.is_empty() && parent != session_id => Self::Spawned {
                        child_key: child_key(session_id),
                        parent_session_id: parent,
                    },
                    _ => Self::Root,
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn parse(
        agent: Agent,
        event: &str,
        input: &str,
        session_id: &str,
    ) -> io::Result<Self> {
        match profile(agent).child_tracking {
            ChildTracking::Untracked => Ok(Self::Root),
            ChildTracking::LinkedSessions { .. } if event != "SessionStart" => {
                Ok(Self::MaybeLinked {
                    child_key: child_key(session_id),
                })
            }
            ChildTracking::SharedSession { .. } | ChildTracking::LinkedSessions { .. } => {
                let value: serde_json::Value =
                    serde_json::from_str(input).map_err(|e| invalid_metadata(&e))?;
                Ok(Self::from_value(agent, event, &value, session_id))
            }
        }
    }
}

pub(crate) fn tool_use_id_value(native: &serde_json::Value) -> Option<String> {
    Hints(native)
        .text("tool_use_id")
        .filter(|id| !id.trim().is_empty())
        .map(|id| capped(id.to_string()))
}

#[cfg(test)]
pub(crate) fn tool_use_id(input: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(input)
        .ok()
        .and_then(|value| tool_use_id_value(&value))
}

pub(crate) fn awaits_user_value(agent: Agent, event: &str, native: &serde_json::Value) -> bool {
    agent == Agent::Codex
        && event == "PreToolUse"
        && Hints(native).text("tool_name") == Some("request_user_input")
}

#[cfg(test)]
pub(crate) fn awaits_user(agent: Agent, event: &str, input: &str) -> bool {
    agent == Agent::Codex
        && event == "PreToolUse"
        && serde_json::from_str::<serde_json::Value>(input)
            .is_ok_and(|value| awaits_user_value(agent, event, &value))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum UserWaitResolution {
    None,
    Force,
    ToolUse { tool_use_id: Option<String> },
}

pub(crate) fn resolves_user_wait_value(
    agent: Agent,
    event: &str,
    native: &serde_json::Value,
) -> UserWaitResolution {
    if agent != Agent::Codex {
        return UserWaitResolution::None;
    }
    if matches!(event, "UserPromptSubmit" | "Interrupt") {
        UserWaitResolution::Force
    } else if event == "PostToolUse"
        && Hints(native).text("tool_name") == Some("request_user_input")
    {
        UserWaitResolution::ToolUse {
            tool_use_id: tool_use_id_value(native),
        }
    } else {
        UserWaitResolution::None
    }
}

#[cfg(test)]
pub(crate) fn resolves_user_wait(agent: Agent, event: &str, input: &str) -> UserWaitResolution {
    if agent != Agent::Codex {
        return UserWaitResolution::None;
    }
    if matches!(event, "UserPromptSubmit" | "Interrupt") {
        return UserWaitResolution::Force;
    }
    if event == "PostToolUse" {
        return serde_json::from_str::<serde_json::Value>(input)
            .map_or(UserWaitResolution::None, |value| {
                resolves_user_wait_value(agent, event, &value)
            });
    }
    UserWaitResolution::None
}

pub(crate) const fn tracks_prompt_time(agent: Agent) -> bool {
    matches!(agent, Agent::Claude | Agent::Codex | Agent::Pi)
}

pub(crate) fn is_prompt_event(agent: Agent, event: &str) -> bool {
    matches!(
        (agent, event),
        (Agent::Claude | Agent::Codex, "UserPromptSubmit") | (Agent::Pi, "agent_start")
    )
}

// Codex runs a `compact` SessionStart mid-turn, while the root's children keep running.
pub(crate) fn clears_children_value(event: &str, native: &serde_json::Value) -> bool {
    event == "SessionStart" && Hints(native).text("source") != Some("compact")
}

#[cfg(test)]
pub(crate) fn clears_children(event: &str, input: &str) -> bool {
    event == "SessionStart"
        && !serde_json::from_str::<serde_json::Value>(input)
            .is_ok_and(|value| !clears_children_value(event, &value))
}

impl SessionContext {
    pub(crate) const fn in_shared_process(self) -> Self {
        match self {
            Self::Selected | Self::SelectedParallel => Self::SelectedParallel,
            Self::StartedParallel | Self::Relocated(_) | Self::Withdrawn => self,
            _ => Self::Parallel,
        }
    }

    pub(crate) fn from_value(
        agent: Agent,
        event: &str,
        native: &serde_json::Value,
    ) -> io::Result<Self> {
        let hints = Hints(native);
        let profile = profile(agent);
        match profile.event_source {
            EventSource::Pi => Ok(
                if event == "session_start" && hints.text("reason") == Some("resume") {
                    Self::Selected
                } else {
                    Self::Foreground
                },
            ),
            EventSource::OpenCode => Ok(match (agent, event) {
                (_, "tui.session.select") => Self::SelectedParallel,
                (Agent::Opencode, "session.moved") => {
                    let seq = hints
                        .0
                        .get("move_seq")
                        .and_then(serde_json::Value::as_u64)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                "OpenCode move requires a sequence",
                            )
                        })?;
                    Self::Relocated(seq)
                }
                (Agent::Opencode, OPENCODE_PLUGIN_UNLOADED) => Self::Withdrawn,
                _ => Self::Background,
            }),
            EventSource::Native => {
                if agent == Agent::Cursor {
                    return Ok(if event == "sessionStart" {
                        Self::StartedParallel
                    } else {
                        Self::Parallel
                    });
                }
                if agent == Agent::Goose && event == "SessionStart" {
                    return Ok(Self::Selected);
                }
                if matches!(agent, Agent::Devin | Agent::Copilot | Agent::Antigravity) {
                    return Ok(
                        if event == "SessionStart" && hints.text("source") == Some("resume") {
                            Self::SelectedParallel
                        } else {
                            Self::Parallel
                        },
                    );
                }
                let role = if subagent_id(hints.0).is_some() {
                    Self::Background
                } else if event == "SessionStart" && hints.text("source") == Some("resume") {
                    Self::Selected
                } else if profile.fork_starts_parallel
                    && event == "SessionStart"
                    && hints.text("source") == Some("fork")
                {
                    Self::Parallel
                } else {
                    Self::Foreground
                };
                let attributed = hints.present("source_type") || hints.present("source_id");
                Ok(
                    if profile.attributed_sessions_share_process && attributed
                        || profile.ambiguous_sessions_share_process && !attributed
                    {
                        role.in_shared_process()
                    } else {
                        role
                    },
                )
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn parse(agent: Agent, event: &str, input: &str) -> io::Result<Self> {
        let needs_json = !matches!(profile(agent).event_source, EventSource::OpenCode)
            || (agent == Agent::Opencode && event == "session.moved");
        if !needs_json {
            return Self::from_value(agent, event, &serde_json::Value::Null);
        }
        let value: serde_json::Value =
            serde_json::from_str(input).map_err(|e| invalid_metadata(&e))?;
        Self::from_value(agent, event, &value)
    }
}
