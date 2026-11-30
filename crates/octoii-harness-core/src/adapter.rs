use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::PathBuf;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::HarnessConfiguration;

/// A process adapter emits observations. The host owns durable delivery and authorization.
#[async_trait(?Send)]
pub trait HarnessAdapter {
    fn capabilities(&self) -> &HarnessCapabilities;

    async fn open_session(&self, request: OpenSession) -> Result<String, HarnessError>;

    /// Successful submission can emit events before this call returns.
    async fn start_turn(&self, request: StartTurn) -> Result<(), HarnessError>;

    /// Returns `None` after the event source closes.
    async fn next_event(&self) -> Result<Option<CanonicalTurnEvent>, HarnessError>;

    async fn control(&self, request: ControlRequest) -> Result<(), HarnessError>;

    async fn resolve_interaction(
        &self,
        resolution: InteractionResolution,
    ) -> Result<(), HarnessError>;

    /// Applies a provider-supported configuration change to a live session.
    async fn switch_session(
        &self,
        _provider_handle: &str,
        _configuration: HarnessConfiguration,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported(
            "in-session configuration switch".into(),
        ))
    }
}

#[derive(Clone, Debug, Error)]
pub enum HarnessError {
    #[error("harness unavailable: {0}")]
    Unavailable(String),
    #[error("unsupported harness operation: {0}")]
    Unsupported(String),
    #[error("invalid harness protocol: {0}")]
    Protocol(String),
    #[error("harness process error: {0}")]
    Process(String),
    /// A transport failure after a write may have delivered the request.
    #[error("harness delivery outcome unknown: {0}")]
    Unknown(String),
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessCapabilities {
    pub permission_modes: BTreeSet<String>,
    pub controls: BTreeSet<HarnessControl>,
    pub continuation: BTreeSet<ContinuationOperation>,
    pub interactions: BTreeSet<NativeInteraction>,
}

impl HarnessCapabilities {
    /// A provider announcement cannot add capabilities beyond the declared upper bound.
    pub fn narrow(&self, negotiated: &Self) -> Self {
        Self {
            permission_modes: self
                .permission_modes
                .intersection(&negotiated.permission_modes)
                .cloned()
                .collect(),
            controls: self
                .controls
                .intersection(&negotiated.controls)
                .copied()
                .collect(),
            continuation: self
                .continuation
                .intersection(&negotiated.continuation)
                .copied()
                .collect(),
            interactions: self
                .interactions
                .intersection(&negotiated.interactions)
                .copied()
                .collect(),
        }
    }

    pub fn require_permission_mode(&self, mode: &str) -> Result<(), HarnessError> {
        if self.permission_modes.contains(mode) {
            Ok(())
        } else {
            Err(HarnessError::Unsupported(format!("permission mode {mode}")))
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessControl {
    Steer,
    Interrupt,
    Wake,
    Stop,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContinuationOperation {
    Resume,
    SwitchModel,
    SwitchPermissionMode,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeInteraction {
    Question,
    Approval,
    StepList,
    Exploration,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenSession {
    pub cwd: PathBuf,
    pub continuation: SessionContinuation,
    pub model: Option<String>,
    pub permission_mode: Option<String>,
    pub mcp_servers: Vec<McpStdio>,
}

/// A host-authorized stdio MCP server scoped to this provider session.
#[derive(Clone, PartialEq, Eq)]
pub struct McpStdio {
    pub name: String,
    pub command: PathBuf,
    pub args: Vec<String>,
    pub environment: BTreeMap<String, String>,
}

impl fmt::Debug for McpStdio {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("McpStdio")
            .field("name", &self.name)
            .field("command", &self.command)
            .field("arg_count", &self.args.len())
            .field("environment_count", &self.environment.len())
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionContinuation {
    Create,
    Resume { provider_handle: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartTurn {
    pub correlation: TurnCorrelation,
    pub prompt: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlRequest {
    pub correlation: TurnCorrelation,
    pub control: Control,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Control {
    Steer { prompt: String },
    Interrupt,
    Wake,
    Stop,
}

impl Control {
    pub fn capability(&self) -> HarnessControl {
        match self {
            Self::Steer { .. } => HarnessControl::Steer,
            Self::Interrupt => HarnessControl::Interrupt,
            Self::Wake => HarnessControl::Wake,
            Self::Stop => HarnessControl::Stop,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InteractionResolution {
    pub correlation: TurnCorrelation,
    pub request_id: String,
    pub response: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TurnCorrelation {
    pub provider_handle: String,
    pub logical_turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalTurnEvent {
    pub correlation: TurnCorrelation,
    pub kind: TurnEventKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TurnEventKind {
    TextDelta {
        text: String,
    },
    ThoughtDelta {
        text: String,
    },
    TextReplacement {
        text: String,
    },
    ThoughtReplacement {
        text: String,
    },
    ToolCall {
        request_id: String,
        name: String,
        input: Value,
    },
    ToolUpdate {
        request_id: String,
        status: String,
        output: Option<Value>,
    },
    Question {
        request_id: String,
        payload: Value,
    },
    Approval {
        request_id: String,
        payload: Value,
    },
    StepList {
        request_id: String,
        payload: Value,
    },
    Exploration {
        request_id: String,
        payload: Value,
    },
    ProviderHandle {
        provider_handle: String,
    },
    Completed,
    Cancelled,
    Failed {
        message: String,
    },
    Unknown {
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negotiation_can_only_narrow_each_capability_set() {
        let declared = HarnessCapabilities {
            permission_modes: ["ask".into(), "restricted".into()].into(),
            controls: [HarnessControl::Interrupt, HarnessControl::Wake].into(),
            continuation: [
                ContinuationOperation::Resume,
                ContinuationOperation::SwitchModel,
            ]
            .into(),
            interactions: [NativeInteraction::Approval, NativeInteraction::Question].into(),
        };
        let negotiated = HarnessCapabilities {
            permission_modes: ["ask".into(), "automatic".into()].into(),
            controls: [HarnessControl::Interrupt, HarnessControl::Steer].into(),
            continuation: [
                ContinuationOperation::Resume,
                ContinuationOperation::SwitchPermissionMode,
            ]
            .into(),
            interactions: [NativeInteraction::Question, NativeInteraction::Exploration].into(),
        };
        let narrowed = declared.narrow(&negotiated);
        assert_eq!(
            narrowed,
            HarnessCapabilities {
                permission_modes: ["ask".into()].into(),
                controls: [HarnessControl::Interrupt].into(),
                continuation: [ContinuationOperation::Resume].into(),
                interactions: [NativeInteraction::Question].into(),
            }
        );
        assert!(narrowed.require_permission_mode("ask").is_ok());
        assert!(matches!(
            narrowed.require_permission_mode("automatic"),
            Err(HarnessError::Unsupported(_))
        ));
    }

    #[test]
    fn canonical_event_preserves_provider_and_turn_correlation() {
        let event = CanonicalTurnEvent {
            correlation: TurnCorrelation {
                provider_handle: "session".into(),
                logical_turn_id: "turn".into(),
            },
            kind: TurnEventKind::Approval {
                request_id: "native-request".into(),
                payload: serde_json::json!({ "action": "write" }),
            },
        };
        let wire = serde_json::to_value(&event).unwrap();
        assert_eq!(wire["kind"]["type"], "approval");
        assert_eq!(wire["kind"]["request_id"], "native-request");
        assert_eq!(
            serde_json::from_value::<CanonicalTurnEvent>(wire).unwrap(),
            event
        );
    }

    #[test]
    fn mcp_debug_omits_arguments_and_environment_values() {
        let server = McpStdio {
            name: "workspace".into(),
            command: "/usr/bin/mcp".into(),
            args: vec!["secret-argument".into()],
            environment: [("TOKEN".into(), "secret-value".into())].into(),
        };
        assert!(!format!("{server:?}").contains("secret"));
    }
}
