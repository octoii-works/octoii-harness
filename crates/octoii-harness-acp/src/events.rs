use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use agent_client_protocol::v1::{Responder, schema as acp};
use agent_client_protocol::{Error, ErrorCode, RequestCancellation};
use octoii_harness_core::{
    CanonicalTurnEvent, HarnessError, InteractionResolution, TurnCorrelation, TurnEventKind,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, oneshot};

use crate::session::Session;
use crate::{connection_lost, request_error};

pub(crate) type SharedState = Arc<Mutex<State>>;

#[derive(Default)]
pub(crate) struct State {
    pub(crate) session: Option<Session>,
    pub(crate) closed: bool,
    pub(crate) active: Option<ActiveTurn>,
    pub(crate) terminal: Option<CanonicalTurnEvent>,
    pending: BTreeMap<String, PendingPermission>,
    request_sequence: u64,
}

pub(crate) struct ActiveTurn {
    pub(crate) correlation: TurnCorrelation,
    phase: TurnPhase,
    text_bytes: usize,
    thought_bytes: usize,
}

#[derive(PartialEq, Eq)]
enum TurnPhase {
    Prompting,
    Cancelling,
}

struct PendingPermission {
    responder: Responder<acp::RequestPermissionResponse>,
    options: Vec<acp::PermissionOption>,
    _resolved: oneshot::Sender<()>,
}

pub(crate) struct WatchCancellation {
    id: String,
    cancellation: RequestCancellation,
    resolution: oneshot::Receiver<()>,
}

impl WatchCancellation {
    pub(crate) async fn observe(self, state: SharedState) -> agent_client_protocol::Result<()> {
        tokio::select! {
            () = self.cancellation.cancelled() => {
                let mut state = state.lock().expect("ACP state lock poisoned");
                if let Some(pending) = state.pending.remove(&self.id) {
                    pending.cancel();
                }
            }
            _ = self.resolution => {}
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum PermissionDecision {
    Host(HostPermission),
    Explicit(PermissionResolution),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HostPermission {
    approved: bool,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum PermissionResolution {
    Select { option_id: String },
    Cancel,
}

impl ActiveTurn {
    pub(crate) fn new(correlation: TurnCorrelation) -> Self {
        Self {
            correlation,
            phase: TurnPhase::Prompting,
            text_bytes: 0,
            thought_bytes: 0,
        }
    }

    fn belongs_to(&self, session_id: &acp::SessionId) -> bool {
        self.correlation.provider_handle == session_id.0.as_ref()
    }

    fn update(
        &mut self,
        update: acp::SessionUpdate,
        events: &mpsc::Sender<CanonicalTurnEvent>,
        project_steps: bool,
    ) -> agent_client_protocol::Result<()> {
        let kind = match update {
            acp::SessionUpdate::AgentMessageChunk(chunk) => {
                text_fragment(chunk, &mut self.text_bytes)?
                    .map(|text| TurnEventKind::TextDelta { text })
            }
            acp::SessionUpdate::AgentThoughtChunk(chunk) => {
                text_fragment(chunk, &mut self.thought_bytes)?
                    .map(|text| TurnEventKind::ThoughtDelta { text })
            }
            acp::SessionUpdate::ToolCall(call) => {
                let request_id = call.tool_call_id.to_string();
                send_event(
                    events,
                    self.correlation.clone(),
                    TurnEventKind::ToolCall {
                        request_id: request_id.clone(),
                        name: call.name.unwrap_or(call.title),
                        input: call.raw_input.unwrap_or(Value::Null),
                    },
                )?;
                let status = (call.status != acp::ToolCallStatus::Pending).then_some(call.status);
                let content = (!call.content.is_empty()).then_some(call.content);
                tool_update(request_id, status, call.raw_output, content)?
            }
            acp::SessionUpdate::ToolCallUpdate(update) => tool_update(
                update.tool_call_id.to_string(),
                update.fields.status,
                update.fields.raw_output,
                update.fields.content,
            )?,
            acp::SessionUpdate::Plan(plan) if project_steps => Some(TurnEventKind::StepList {
                request_id: self.correlation.logical_turn_id.clone(),
                payload: wire_value(&plan)?,
            }),
            _ => None,
        };
        if let Some(kind) = kind {
            send_event(events, self.correlation.clone(), kind)?;
        }
        Ok(())
    }
}

impl State {
    pub(crate) fn update(
        &mut self,
        notification: acp::SessionNotification,
        events: &mpsc::Sender<CanonicalTurnEvent>,
        project_steps: bool,
    ) -> agent_client_protocol::Result<()> {
        if let Some(session) = &mut self.session
            && session.id == notification.session_id
        {
            session.update_config(&notification.update);
        }
        if let Some(turn) = self
            .active
            .as_mut()
            .filter(|turn| turn.belongs_to(&notification.session_id))
        {
            turn.update(notification.update, events, project_steps)?;
        }
        Ok(())
    }

    pub(crate) fn acknowledge(
        &mut self,
        correlation: &TurnCorrelation,
        result: agent_client_protocol::Result<acp::PromptResponse>,
        events: &mpsc::Sender<CanonicalTurnEvent>,
    ) -> agent_client_protocol::Result<()> {
        let Some(turn) = self
            .active
            .as_ref()
            .filter(|turn| &turn.correlation == correlation)
        else {
            return Ok(());
        };
        let kind = match result {
            Ok(response) => stop_outcome(response.stop_reason),
            Err(error) if connection_lost(&error) => unknown(),
            Err(error) if error.code == ErrorCode::REQUEST_CANCELLED => TurnEventKind::Cancelled,
            Err(error) => TurnEventKind::Failed {
                message: request_error(error).to_string(),
            },
        };
        send_event(events, turn.correlation.clone(), kind)?;
        self.active = None;
        self.cancel_pending();
        Ok(())
    }

    pub(crate) fn permission(
        &mut self,
        request: acp::RequestPermissionRequest,
        responder: Responder<acp::RequestPermissionResponse>,
        events: &mpsc::Sender<CanonicalTurnEvent>,
        enabled: bool,
    ) -> agent_client_protocol::Result<Option<WatchCancellation>> {
        let cancellation = responder.cancellation();
        let Some(turn) = self.active.as_ref().filter(|turn| {
            enabled && turn.phase == TurnPhase::Prompting && turn.belongs_to(&request.session_id)
        }) else {
            responder.respond(cancelled_permission())?;
            return Ok(None);
        };
        if cancellation.is_cancelled() {
            responder.respond(cancelled_permission())?;
            return Ok(None);
        }

        let correlation = turn.correlation.clone();
        let request_id = self.request_id(responder.id())?;
        let payload = wire_value(&request)?;
        if let Err(error) = send_event(
            events,
            correlation,
            TurnEventKind::Approval {
                request_id: request_id.clone(),
                payload,
            },
        ) {
            let _ = responder.respond(cancelled_permission());
            return Err(error);
        }
        let (resolved, resolution) = oneshot::channel();
        self.pending.insert(
            request_id.clone(),
            PendingPermission {
                responder,
                options: request.options,
                _resolved: resolved,
            },
        );
        Ok(Some(WatchCancellation {
            id: request_id,
            cancellation,
            resolution,
        }))
    }

    pub(crate) fn resolve(
        &mut self,
        resolution: InteractionResolution,
    ) -> Result<(), HarnessError> {
        if self
            .active
            .as_ref()
            .is_none_or(|turn| turn.correlation != resolution.correlation)
        {
            return Err(HarnessError::Unavailable(
                "ACP interaction belongs to another turn".into(),
            ));
        }
        let pending = self.pending.get(&resolution.request_id).ok_or_else(|| {
            HarnessError::Unavailable("ACP interaction is no longer pending".into())
        })?;
        let response = permission_response(&pending.options, resolution.response);
        if pending.responder.cancellation().is_cancelled() {
            self.pending
                .remove(&resolution.request_id)
                .expect("validated pending request")
                .cancel();
            return Err(HarnessError::Unavailable(
                "ACP agent cancelled the interaction".into(),
            ));
        }

        let response = response?;
        let pending = self
            .pending
            .remove(&resolution.request_id)
            .expect("validated pending request");
        pending.responder.respond(response).map_err(|_| {
            HarnessError::Unknown("ACP interaction response delivery could not be confirmed".into())
        })
    }

    fn request_id(&mut self, wire: &acp::RequestId) -> agent_client_protocol::Result<String> {
        self.request_sequence = self
            .request_sequence
            .checked_add(1)
            .ok_or_else(|| protocol_error("ACP interaction sequence exhausted"))?;
        let wire_id =
            serde_json::to_string(wire).map_err(|_| protocol_error("invalid ACP request id"))?;
        // Keep repeated wire IDs distinct in the host. The responder echoes the original ID.
        Ok(format!("{wire_id}/{}", self.request_sequence))
    }

    pub(crate) fn disconnected(&mut self, events: &mpsc::Sender<CanonicalTurnEvent>) {
        self.closed = true;
        if let Some(turn) = self.active.take() {
            let terminal = CanonicalTurnEvent {
                correlation: turn.correlation,
                kind: unknown(),
            };
            if let Err(mpsc::error::TrySendError::Full(event)) = events.try_send(terminal) {
                self.terminal = Some(event);
            }
        }
        self.cancel_pending();
    }

    pub(crate) fn cancel_turn_permissions(&mut self) {
        if let Some(turn) = &mut self.active {
            turn.phase = TurnPhase::Cancelling;
        }
        self.cancel_pending();
    }

    fn cancel_pending(&mut self) {
        for pending in std::mem::take(&mut self.pending).into_values() {
            pending.cancel();
        }
    }
}

impl PendingPermission {
    fn cancel(self) {
        let _ = self.responder.respond(cancelled_permission());
    }
}

fn permission_response(
    options: &[acp::PermissionOption],
    value: Value,
) -> Result<acp::RequestPermissionResponse, HarnessError> {
    let decision: PermissionDecision = serde_json::from_value(value)
        .map_err(|_| HarnessError::Protocol("invalid ACP permission resolution".into()))?;
    let option_id = match &decision {
        PermissionDecision::Host(HostPermission { approved }) => {
            let wanted = if *approved {
                acp::PermissionOptionKind::AllowOnce
            } else {
                acp::PermissionOptionKind::RejectOnce
            };
            match options.iter().find(|option| option.kind == wanted) {
                Some(option) => option.option_id.0.as_ref(),
                None if *approved => {
                    return Err(HarnessError::Unsupported(
                        "ACP agent did not offer a one-time approval".into(),
                    ));
                }
                None => return Ok(cancelled_permission()),
            }
        }
        PermissionDecision::Explicit(PermissionResolution::Select { option_id }) => option_id,
        PermissionDecision::Explicit(PermissionResolution::Cancel) => {
            return Ok(cancelled_permission());
        }
    };
    let mut matching = options
        .iter()
        .filter(|option| option.option_id.0.as_ref() == option_id);
    let option = matching
        .next()
        .filter(|_| !option_id.is_empty())
        .ok_or_else(|| HarnessError::Protocol("ACP permission option was not offered".into()))?;
    if matching.next().is_some() {
        return Err(HarnessError::Protocol(
            "ACP permission option ID is ambiguous".into(),
        ));
    }
    Ok(acp::RequestPermissionResponse::new(
        acp::RequestPermissionOutcome::Selected(acp::SelectedPermissionOutcome::new(
            option.option_id.clone(),
        )),
    ))
}

fn cancelled_permission() -> acp::RequestPermissionResponse {
    acp::RequestPermissionResponse::new(acp::RequestPermissionOutcome::Cancelled)
}

fn unknown() -> TurnEventKind {
    TurnEventKind::Unknown {
        message: "ACP connection lost before the turn outcome was confirmed".into(),
    }
}

fn stop_outcome(reason: acp::StopReason) -> TurnEventKind {
    match reason {
        acp::StopReason::EndTurn => TurnEventKind::Completed,
        acp::StopReason::Cancelled => TurnEventKind::Cancelled,
        acp::StopReason::MaxTokens => TurnEventKind::Failed {
            message: "ACP turn reached the token limit".into(),
        },
        acp::StopReason::MaxTurnRequests => TurnEventKind::Failed {
            message: "ACP turn reached the request limit".into(),
        },
        acp::StopReason::Refusal => TurnEventKind::Failed {
            message: "ACP agent refused the turn".into(),
        },
        _ => TurnEventKind::Unknown {
            message: "ACP prompt response had an unrecognized stop reason".into(),
        },
    }
}

/// A queue overflow cannot silently discard an event from a successful turn.
pub(crate) fn dispatch<T>(
    state: &SharedState,
    events: &mpsc::Sender<CanonicalTurnEvent>,
    shutdown: &Notify,
    handle: impl FnOnce(&mut State) -> agent_client_protocol::Result<T>,
) -> agent_client_protocol::Result<T> {
    let mut state = state.lock().expect("ACP state lock poisoned");
    let result = handle(&mut state);
    if result.is_err() {
        state.disconnected(events);
        shutdown.notify_one();
    }
    result
}

fn text_fragment(
    chunk: acp::ContentChunk,
    bytes: &mut usize,
) -> agent_client_protocol::Result<Option<String>> {
    let acp::ContentBlock::Text(content) = chunk.content else {
        return Ok(None);
    };
    if content.text.is_empty() {
        return Ok(None);
    }
    let next = bytes.saturating_add(content.text.len());
    if next > 4 * 1024 * 1024 {
        return Err(protocol_error("ACP turn exceeded its text stream limit"));
    }
    *bytes = next;
    Ok(Some(content.text))
}

fn tool_update(
    request_id: String,
    status: Option<acp::ToolCallStatus>,
    raw_output: Option<Value>,
    content: Option<Vec<acp::ToolCallContent>>,
) -> agent_client_protocol::Result<Option<TurnEventKind>> {
    let output = match (raw_output, content) {
        (raw, None) => raw,
        (None, Some(content)) => Some(wire_value(&content)?),
        (Some(raw), Some(content)) => Some(json!({
            "rawOutput": raw,
            "content": wire_value(&content)?,
        })),
    };
    if status.is_none() && output.is_none() {
        return Ok(None);
    }
    let status = match status {
        Some(acp::ToolCallStatus::Pending) => "pending",
        Some(acp::ToolCallStatus::InProgress) => "in_progress",
        Some(acp::ToolCallStatus::Completed) => "completed",
        Some(acp::ToolCallStatus::Failed) => "failed",
        _ => "updated",
    };
    Ok(Some(TurnEventKind::ToolUpdate {
        request_id,
        status: status.into(),
        output,
    }))
}

fn send_event(
    events: &mpsc::Sender<CanonicalTurnEvent>,
    correlation: TurnCorrelation,
    kind: TurnEventKind,
) -> agent_client_protocol::Result<()> {
    events
        .try_send(CanonicalTurnEvent { correlation, kind })
        .map_err(|_| protocol_error("ACP event receiver unavailable"))
}

fn wire_value(value: &impl Serialize) -> agent_client_protocol::Result<Value> {
    serde_json::to_value(value).map_err(|_| protocol_error("invalid ACP event payload"))
}

fn protocol_error(message: &str) -> Error {
    Error::new(ErrorCode::INTERNAL_ERROR, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_update_preserves_both_file_diff_and_raw_output() {
        let diff = acp::Diff::new("/repo/file", "updated").old_text("original".to_owned());
        let event = tool_update(
            "tool".into(),
            Some(acp::ToolCallStatus::Completed),
            Some(json!("ok")),
            Some(vec![diff.into()]),
        )
        .unwrap();

        assert_eq!(
            event,
            Some(TurnEventKind::ToolUpdate {
                request_id: "tool".into(),
                status: "completed".into(),
                output: Some(json!({
                    "rawOutput": "ok",
                    "content": [{"type": "diff", "path": "/repo/file", "oldText": "original", "newText": "updated"}],
                })),
            })
        );
    }

    #[test]
    fn ambiguous_wire_permission_option_fails_closed() {
        let offered = [
            acp::PermissionOption::new("same", "Allow", acp::PermissionOptionKind::AllowOnce),
            acp::PermissionOption::new("same", "Reject", acp::PermissionOptionKind::RejectOnce),
        ];

        for decision in [
            json!({"approved": true}),
            json!({"action": "select", "option_id": "same"}),
        ] {
            assert!(matches!(
                permission_response(&offered, decision),
                Err(HarnessError::Protocol(_))
            ));
        }
        assert_eq!(
            permission_response(&offered, json!({"action": "cancel"})).unwrap(),
            cancelled_permission()
        );
    }

    #[test]
    fn overflowing_prompt_result_preserves_correlated_unknown_outcome() {
        let correlation = TurnCorrelation {
            provider_handle: "session".into(),
            logical_turn_id: "turn".into(),
        };
        let state = SharedState::default();
        state.lock().unwrap().active = Some(ActiveTurn::new(correlation.clone()));
        let (events, mut receiver) = mpsc::channel(1);
        let shutdown = Notify::new();

        dispatch(&state, &events, &shutdown, |state| {
            state.update(
                acp::SessionNotification::new(
                    "session",
                    acp::SessionUpdate::AgentMessageChunk(acp::ContentChunk::new(
                        acp::ContentBlock::Text(acp::TextContent::new("fragment")),
                    )),
                ),
                &events,
                false,
            )
        })
        .unwrap();
        assert!(
            dispatch(&state, &events, &shutdown, |state| {
                state.acknowledge(
                    &correlation,
                    Ok(acp::PromptResponse::new(acp::StopReason::EndTurn)),
                    &events,
                )
            })
            .is_err()
        );

        assert_eq!(
            receiver.try_recv().unwrap(),
            CanonicalTurnEvent {
                correlation: correlation.clone(),
                kind: TurnEventKind::TextDelta {
                    text: "fragment".into()
                },
            }
        );
        let mut state = state.lock().unwrap();
        assert!(state.closed);
        assert!(state.active.is_none());
        assert_eq!(
            state.terminal.take().unwrap(),
            CanonicalTurnEvent {
                correlation,
                kind: unknown()
            }
        );
    }
}
