use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use agent_client_protocol::schema::MaybeUndefined;
use agent_client_protocol::v2::{Responder, schema as acp};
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
    pending: BTreeMap<String, Pending>,
    background: Background,
    request_sequence: u64,
}

pub(crate) struct ActiveTurn {
    pub(crate) correlation: TurnCorrelation,
    started: bool,
    acknowledgement: Option<acp::MessageId>,
    user_message: Option<acp::MessageId>,
    idle_outcome: Option<TurnEventKind>,
    text: MessageStream,
    thoughts: MessageStream,
    tools: HashMap<acp::ToolCallId, Item>,
    terminals: HashMap<acp::TerminalId, Item>,
}

#[derive(Default)]
struct Item {
    cancellable: bool,
    finished: bool,
}

#[derive(Default)]
struct Background {
    tools: HashSet<acp::ToolCallId>,
    terminals: HashSet<acp::TerminalId>,
    subagents: HashSet<acp::SessionId>,
}

impl Background {
    fn replace(&mut self, work: Vec<acp::BackgroundWork>) {
        *self = Self::default();
        for entry in work {
            match entry {
                acp::BackgroundWork::ToolCall(tool) => {
                    self.tools.insert(tool.tool_call_id);
                }
                acp::BackgroundWork::Terminal(terminal) => {
                    self.terminals.insert(terminal.terminal_id);
                }
                acp::BackgroundWork::Subagent(subagent) => {
                    self.subagents.insert(subagent.session_id);
                }
                _ => {}
            }
        }
    }

    fn contains(&self, update: &acp::SessionUpdate) -> bool {
        match update {
            acp::SessionUpdate::ToolCallUpdate(update) => self.tools.contains(&update.tool_call_id),
            acp::SessionUpdate::ToolCallContentChunk(update) => {
                self.tools.contains(&update.tool_call_id)
            }
            acp::SessionUpdate::TerminalUpdate(update) => {
                self.terminals.contains(&update.terminal_id)
            }
            acp::SessionUpdate::TerminalOutputChunk(update) => {
                self.terminals.contains(&update.terminal_id)
            }
            acp::SessionUpdate::SubagentUpdate(update) => {
                self.subagents.contains(&update.session_id)
            }
            _ => false,
        }
    }
}

struct Pending {
    interaction: PendingInteraction,
    _resolution: oneshot::Sender<()>,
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
                    pending.interaction.cancel();
                }
            }
            _ = self.resolution => {}
        }
        Ok(())
    }
}

enum PendingInteraction {
    Approval {
        responder: Responder<acp::RequestPermissionResponse>,
        options: Vec<acp::PermissionOption>,
    },
    Question {
        responder: Responder<acp::CreateElicitationResponse>,
        schema: acp::ElicitationSchema,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HostPermission {
    approved: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HostQuestion {
    approved: bool,
    answer: Option<String>,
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
            started: false,
            acknowledgement: None,
            user_message: None,
            idle_outcome: None,
            text: MessageStream::default(),
            thoughts: MessageStream::default(),
            tools: HashMap::new(),
            terminals: HashMap::new(),
        }
    }

    fn belongs_to(&self, session_id: &acp::SessionId) -> bool {
        self.correlation.provider_handle == session_id.0.as_ref()
    }

    pub(crate) fn can_cancel_tool(&self, id: &acp::ToolCallId) -> bool {
        self.idle_outcome.is_none() && self.tools.get(id).is_some_and(Item::can_cancel)
    }

    pub(crate) fn can_cancel_terminal(&self, id: &acp::TerminalId) -> bool {
        self.idle_outcome.is_none() && self.terminals.get(id).is_some_and(Item::can_cancel)
    }
}

impl Item {
    fn can_cancel(&self) -> bool {
        self.cancellable && !self.finished
    }
}

impl State {
    pub(crate) fn update(
        &mut self,
        notification: acp::UpdateSessionNotification,
        events: &mpsc::Sender<CanonicalTurnEvent>,
        project_steps: bool,
        project_exploration: bool,
    ) -> agent_client_protocol::Result<()> {
        if let Some(session) = &mut self.session
            && session.id == notification.session_id
        {
            session.update_config(&notification.update);
        }
        let Some(turn) = self
            .active
            .as_mut()
            .filter(|turn| turn.belongs_to(&notification.session_id))
        else {
            return Ok(());
        };
        if turn.idle_outcome.is_some() {
            return Ok(());
        }
        match notification.update {
            acp::SessionUpdate::StateUpdate(
                acp::StateUpdate::Running(_) | acp::StateUpdate::RequiresAction(_),
            ) => {
                turn.started = true;
            }
            acp::SessionUpdate::StateUpdate(acp::StateUpdate::Idle(idle)) if turn.started => {
                if let Some(background) = idle.background {
                    self.background.replace(background);
                }
                let kind = stop_outcome(idle.stop_reason);
                if turn.acknowledgement.is_some() {
                    return self.finish(kind, events);
                }
                // The notification stream can reach idle before the prompt acknowledgement.
                turn.idle_outcome = Some(kind);
            }
            acp::SessionUpdate::UserMessage(message) if turn.started => {
                if turn
                    .acknowledgement
                    .as_ref()
                    .is_some_and(|id| *id != message.message_id)
                {
                    return Err(protocol_error(
                        "ACP user message does not match the acknowledged prompt",
                    ));
                }
                turn.user_message = Some(message.message_id);
            }
            update if turn.started && !self.background.contains(&update) => {
                for kind in normalize(turn, update, project_steps, project_exploration)? {
                    send_event(events, turn.correlation.clone(), kind)?;
                }
            }
            _ => {}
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
            .as_mut()
            .filter(|turn| &turn.correlation == correlation)
        else {
            return Ok(());
        };
        match result {
            Ok(response) => {
                if response.message_id.0.is_empty()
                    || turn
                        .user_message
                        .as_ref()
                        .is_some_and(|id| *id != response.message_id)
                {
                    return Err(protocol_error(
                        "ACP prompt acknowledgement did not match the user message",
                    ));
                }
                turn.acknowledgement = Some(response.message_id);
                if let Some(kind) = turn.idle_outcome.take() {
                    self.finish(kind, events)?;
                }
                Ok(())
            }
            Err(error) => {
                let kind = if connection_lost(&error) {
                    unknown()
                } else if error.code == ErrorCode::REQUEST_CANCELLED {
                    TurnEventKind::Cancelled
                } else {
                    TurnEventKind::Failed {
                        message: request_error(error).to_string(),
                    }
                };
                self.finish(kind, events)
            }
        }
    }

    pub(crate) fn permission(
        &mut self,
        request: acp::RequestPermissionRequest,
        responder: Responder<acp::RequestPermissionResponse>,
        events: &mpsc::Sender<CanonicalTurnEvent>,
        enabled: bool,
    ) -> agent_client_protocol::Result<Option<WatchCancellation>> {
        let Some(correlation) = self.interaction_turn(enabled, &request.session_id) else {
            responder.respond(cancelled_permission())?;
            return Ok(None);
        };
        let request_id = self.request_id(responder.id())?;
        let payload = wire_value(&request)?;
        send_event(
            events,
            correlation,
            TurnEventKind::Approval {
                request_id: request_id.clone(),
                payload,
            },
        )?;
        Ok(Some(self.register(
            request_id,
            PendingInteraction::Approval {
                responder,
                options: request.options,
            },
        )))
    }

    pub(crate) fn question(
        &mut self,
        request: acp::CreateElicitationRequest,
        responder: Responder<acp::CreateElicitationResponse>,
        events: &mpsc::Sender<CanonicalTurnEvent>,
        enabled: bool,
    ) -> agent_client_protocol::Result<Option<WatchCancellation>> {
        let acp::ElicitationMode::Form(form) = &request.mode else {
            responder.respond(cancelled_question())?;
            return Ok(None);
        };
        let acp::ElicitationScope::Session(scope) = &form.scope else {
            responder.respond(cancelled_question())?;
            return Ok(None);
        };
        let Some(correlation) = self.interaction_turn(enabled, &scope.session_id) else {
            responder.respond(cancelled_question())?;
            return Ok(None);
        };
        let request_id = self.request_id(responder.id())?;
        let payload = wire_value(&request)?;
        send_event(
            events,
            correlation,
            TurnEventKind::Question {
                request_id: request_id.clone(),
                payload,
            },
        )?;
        Ok(Some(self.register(
            request_id,
            PendingInteraction::Question {
                responder,
                schema: form.requested_schema.clone(),
            },
        )))
    }

    fn register(&mut self, id: String, interaction: PendingInteraction) -> WatchCancellation {
        let cancellation = interaction.cancellation();
        let (resolved, resolution) = oneshot::channel();
        self.pending.insert(
            id.clone(),
            Pending {
                interaction,
                _resolution: resolved,
            },
        );
        WatchCancellation {
            id,
            cancellation,
            resolution,
        }
    }

    pub(crate) fn resolve(
        &mut self,
        resolution: InteractionResolution,
    ) -> Result<(), HarnessError> {
        if self.active.as_ref().is_none_or(|turn| {
            turn.correlation != resolution.correlation || turn.idle_outcome.is_some()
        }) {
            return Err(HarnessError::Unavailable(
                "ACP interaction belongs to another turn".into(),
            ));
        }
        let pending = self.pending.get(&resolution.request_id).ok_or_else(|| {
            HarnessError::Unavailable("ACP interaction is no longer pending".into())
        })?;
        if pending.interaction.cancellation().is_cancelled() {
            self.pending
                .remove(&resolution.request_id)
                .expect("validated pending request")
                .interaction
                .cancel();
            return Err(HarnessError::Unavailable(
                "ACP agent cancelled the interaction".into(),
            ));
        }
        let response = pending.interaction.response(resolution.response)?;
        let pending = self
            .pending
            .remove(&resolution.request_id)
            .expect("validated pending request");
        pending.interaction.send(response).map_err(|_| {
            HarnessError::Unknown("ACP interaction response delivery could not be confirmed".into())
        })
    }

    fn interaction_turn(&self, enabled: bool, id: &acp::SessionId) -> Option<TurnCorrelation> {
        self.active
            .as_ref()
            .filter(|turn| enabled && turn.idle_outcome.is_none() && turn.belongs_to(id))
            .map(|turn| turn.correlation.clone())
    }

    fn request_id(&mut self, wire: &acp::RequestId) -> agent_client_protocol::Result<String> {
        self.request_sequence = self
            .request_sequence
            .checked_add(1)
            .ok_or_else(|| protocol_error("ACP interaction sequence exhausted"))?;
        let wire_id =
            serde_json::to_string(wire).map_err(|_| protocol_error("invalid ACP request id"))?;
        // The responder retains the precise JSON-RPC ID, including its wire type.
        Ok(format!("{wire_id}/{}", self.request_sequence))
    }

    fn finish(
        &mut self,
        kind: TurnEventKind,
        events: &mpsc::Sender<CanonicalTurnEvent>,
    ) -> agent_client_protocol::Result<()> {
        if let Some(turn) = &self.active {
            send_event(events, turn.correlation.clone(), kind)?;
        }
        self.active = None;
        self.cancel_pending();
        Ok(())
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

    fn cancel_pending(&mut self) {
        for (_, pending) in std::mem::take(&mut self.pending) {
            pending.interaction.cancel();
        }
    }
}

enum InteractionResponse {
    Approval(acp::RequestPermissionResponse),
    Question(acp::CreateElicitationResponse),
}

impl PendingInteraction {
    fn cancellation(&self) -> RequestCancellation {
        match self {
            Self::Approval { responder, .. } => responder.cancellation(),
            Self::Question { responder, .. } => responder.cancellation(),
        }
    }

    fn response(&self, value: Value) -> Result<InteractionResponse, HarnessError> {
        match self {
            Self::Approval { options, .. } => {
                if let Ok(host) = serde_json::from_value::<HostPermission>(value.clone()) {
                    let wanted = if host.approved {
                        acp::PermissionOptionKind::AllowOnce
                    } else {
                        acp::PermissionOptionKind::RejectOnce
                    };
                    let response = match options.iter().find(|option| option.kind == wanted) {
                        Some(option) => acp::RequestPermissionResponse::new(
                            acp::RequestPermissionOutcome::Selected(
                                acp::SelectedPermissionOutcome::new(option.option_id.clone()),
                            ),
                        ),
                        None if host.approved => {
                            return Err(HarnessError::Unsupported(
                                "ACP agent did not offer a one-time approval".into(),
                            ));
                        }
                        None => cancelled_permission(),
                    };
                    return Ok(InteractionResponse::Approval(response));
                }
                let decision: PermissionResolution =
                    serde_json::from_value(value).map_err(|_| {
                        HarnessError::Protocol("invalid ACP permission resolution".into())
                    })?;
                let response = match decision {
                    PermissionResolution::Cancel => cancelled_permission(),
                    PermissionResolution::Select { option_id } => {
                        let option = options
                            .iter()
                            .find(|option| option.option_id.0.as_ref() == option_id)
                            .ok_or_else(|| {
                                HarnessError::Protocol(
                                    "ACP permission option was not offered".into(),
                                )
                            })?;
                        acp::RequestPermissionResponse::new(
                            acp::RequestPermissionOutcome::Selected(
                                acp::SelectedPermissionOutcome::new(option.option_id.clone()),
                            ),
                        )
                    }
                };
                Ok(InteractionResponse::Approval(response))
            }
            Self::Question { schema, .. } => {
                let value = if let Ok(host) = serde_json::from_value::<HostQuestion>(value.clone())
                {
                    host.question_response(schema)?
                } else {
                    value
                };
                let response: acp::CreateElicitationResponse = serde_json::from_value(value)
                    .map_err(|_| {
                        HarnessError::Protocol("invalid ACP elicitation resolution".into())
                    })?;
                match &response.action {
                    acp::ElicitationAction::Accept(answer) => {
                        if answer.content.as_ref().is_some_and(|fields| {
                            fields
                                .keys()
                                .any(|key| !schema.properties.contains_key(key))
                        }) || schema.required.iter().flatten().any(|key| {
                            answer
                                .content
                                .as_ref()
                                .is_none_or(|fields| !fields.contains_key(key))
                        }) {
                            return Err(HarnessError::Protocol(
                                "ACP elicitation response fields do not match the request".into(),
                            ));
                        }
                    }
                    acp::ElicitationAction::Decline | acp::ElicitationAction::Cancel => {}
                    _ => {
                        return Err(HarnessError::Unsupported(
                            "ACP elicitation action is unsupported".into(),
                        ));
                    }
                }
                Ok(InteractionResponse::Question(response))
            }
        }
    }

    fn send(self, response: InteractionResponse) -> agent_client_protocol::Result<()> {
        match (self, response) {
            (Self::Approval { responder, .. }, InteractionResponse::Approval(response)) => {
                responder.respond(response)
            }
            (Self::Question { responder, .. }, InteractionResponse::Question(response)) => {
                responder.respond(response)
            }
            _ => Err(protocol_error("ACP interaction response type mismatch")),
        }
    }

    fn cancel(self) {
        let _ = match self {
            Self::Approval { responder, .. } => responder.respond(cancelled_permission()),
            Self::Question { responder, .. } => responder.respond(cancelled_question()),
        };
    }
}

impl HostQuestion {
    fn question_response(self, schema: &acp::ElicitationSchema) -> Result<Value, HarnessError> {
        if !self.approved {
            return Ok(json!({"action": "decline"}));
        }
        let Some(answer) = self.answer else {
            return Ok(json!({"action": "accept"}));
        };
        let structured = serde_json::from_str::<Value>(&answer).ok();
        if let Some(object @ Value::Object(_)) = structured {
            return Ok(json!({"action":"accept", "content":object}));
        }
        let Some((field, property)) = schema
            .properties
            .first()
            .filter(|_| schema.properties.len() == 1)
        else {
            return Err(HarnessError::Protocol(
                "ACP form requires a JSON object answer".into(),
            ));
        };
        let property_type = wire_value(property)
            .ok()
            .and_then(|property| property.get("type").cloned());
        let field_value = if property_type.as_ref().and_then(Value::as_str) == Some("string") {
            Value::String(answer)
        } else {
            structured
                .ok_or_else(|| HarnessError::Protocol("ACP form answer is not valid JSON".into()))?
        };
        let mut content = serde_json::Map::new();
        content.insert(field.clone(), field_value);
        Ok(json!({"action":"accept", "content":content}))
    }
}

fn cancelled_permission() -> acp::RequestPermissionResponse {
    acp::RequestPermissionResponse::new(acp::CancelledPermissionOutcome::new().into())
}

fn cancelled_question() -> acp::CreateElicitationResponse {
    acp::CreateElicitationResponse::new(acp::ElicitationAction::Cancel)
}

fn unknown() -> TurnEventKind {
    TurnEventKind::Unknown {
        message: "ACP connection lost before the turn outcome was confirmed".into(),
    }
}

fn stop_outcome(reason: Option<acp::StopReason>) -> TurnEventKind {
    match reason {
        Some(acp::StopReason::EndTurn) => TurnEventKind::Completed,
        Some(acp::StopReason::Cancelled) => TurnEventKind::Cancelled,
        Some(acp::StopReason::MaxTokens) => TurnEventKind::Failed {
            message: "ACP turn reached the token limit".into(),
        },
        Some(acp::StopReason::MaxTurnRequests) => TurnEventKind::Failed {
            message: "ACP turn reached the request limit".into(),
        },
        Some(acp::StopReason::Refusal) => TurnEventKind::Failed {
            message: "ACP agent refused the turn".into(),
        },
        Some(acp::StopReason::Error(_)) => TurnEventKind::Failed {
            message: "ACP agent reported a failed turn".into(),
        },
        _ => TurnEventKind::Unknown {
            message: "ACP idle update had no recognized stop reason".into(),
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

fn normalize(
    turn: &mut ActiveTurn,
    update: acp::SessionUpdate,
    project_steps: bool,
    project_exploration: bool,
) -> agent_client_protocol::Result<Vec<TurnEventKind>> {
    let event = match update {
        acp::SessionUpdate::AgentMessageChunk(chunk) => {
            turn.text.chunk(chunk)?.map(TextUpdate::message)
        }
        acp::SessionUpdate::AgentThoughtChunk(chunk) => {
            turn.thoughts.chunk(chunk)?.map(TextUpdate::thought)
        }
        acp::SessionUpdate::AgentMessage(message) => turn
            .text
            .snapshot(message.message_id, message.content)?
            .map(TextUpdate::message),
        acp::SessionUpdate::AgentThought(thought) => turn
            .thoughts
            .snapshot(thought.message_id, thought.content)?
            .map(TextUpdate::thought),
        acp::SessionUpdate::ToolCallUpdate(update) => return tool_events(turn, update),
        acp::SessionUpdate::ToolCallContentChunk(chunk) => Some(TurnEventKind::ToolUpdate {
            request_id: chunk.tool_call_id.to_string(),
            status: "content".into(),
            output: Some(wire_value(&chunk.content)?),
        }),
        acp::SessionUpdate::TerminalUpdate(update) => {
            let item = turn
                .terminals
                .entry(update.terminal_id.clone())
                .or_default();
            if !update.capabilities.is_undefined() {
                item.cancellable = update
                    .capabilities
                    .value()
                    .is_some_and(|capabilities| capabilities.cancel.is_some());
            }
            item.finished |= update.exit_status.is_value();
            Some(TurnEventKind::ToolUpdate {
                request_id: format!("terminal:{}", update.terminal_id),
                status: if item.finished {
                    "exited".into()
                } else {
                    "terminal".into()
                },
                output: Some(wire_value(&update)?),
            })
        }
        acp::SessionUpdate::TerminalOutputChunk(chunk) => Some(TurnEventKind::ToolUpdate {
            request_id: format!("terminal:{}", chunk.terminal_id),
            status: "terminal_output".into(),
            output: Some(wire_value(&chunk)?),
        }),
        acp::SessionUpdate::PlanUpdate(update) if project_steps => {
            let id = match &update.plan {
                acp::PlanUpdateContent::Items(items) => &items.plan_id,
                acp::PlanUpdateContent::Markdown(plan) => &plan.plan_id,
                acp::PlanUpdateContent::Other(plan) => &plan.plan_id,
                _ => return Ok(Vec::new()),
            };
            Some(TurnEventKind::StepList {
                request_id: id.to_string(),
                payload: wire_value(&update.plan)?,
            })
        }
        acp::SessionUpdate::PlanRemoved(update) if project_steps => Some(TurnEventKind::StepList {
            request_id: update.plan_id.to_string(),
            payload: json!({"removed": true}),
        }),
        acp::SessionUpdate::SubagentUpdate(update) if project_exploration => {
            Some(TurnEventKind::Exploration {
                request_id: update.session_id.to_string(),
                payload: wire_value(&update)?,
            })
        }
        _ => None,
    };
    Ok(event.into_iter().collect())
}

fn tool_events(
    turn: &mut ActiveTurn,
    update: acp::ToolCallUpdate,
) -> agent_client_protocol::Result<Vec<TurnEventKind>> {
    let first = !turn.tools.contains_key(&update.tool_call_id);
    let item = turn.tools.entry(update.tool_call_id.clone()).or_default();
    if !update.capabilities.is_undefined() {
        item.cancellable = update
            .capabilities
            .value()
            .is_some_and(|capabilities| capabilities.cancel.is_some());
    }
    item.finished |= matches!(
        update.status.value(),
        Some(
            acp::ToolCallStatus::Completed
                | acp::ToolCallStatus::Failed
                | acp::ToolCallStatus::Cancelled
        )
    );
    let request_id = update.tool_call_id.to_string();
    let mut events = Vec::with_capacity(2);
    if first {
        events.push(TurnEventKind::ToolCall {
            request_id: request_id.clone(),
            name: update
                .name
                .take()
                .or_else(|| update.title.take())
                .unwrap_or_default(),
            input: update.raw_input.take().unwrap_or(Value::Null),
        });
    }
    let output = match (update.raw_output, update.content) {
        (MaybeUndefined::Value(output), _) => Some(output),
        (MaybeUndefined::Null, _) => Some(Value::Null),
        (MaybeUndefined::Undefined, MaybeUndefined::Value(content)) => Some(wire_value(&content)?),
        (MaybeUndefined::Undefined, MaybeUndefined::Null) => Some(Value::Null),
        _ => None,
    };
    if output.is_some() || !update.status.is_undefined() {
        let status = match update.status {
            MaybeUndefined::Value(status) => wire_value(&status)?,
            MaybeUndefined::Null => Value::String("pending".into()),
            MaybeUndefined::Undefined => Value::String("updated".into()),
        };
        events.push(TurnEventKind::ToolUpdate {
            request_id,
            status: status.as_str().unwrap_or("updated").into(),
            output,
        });
    }
    Ok(events)
}

enum TextUpdate {
    Delta(String),
    Replace(String),
}

impl TextUpdate {
    fn message(self) -> TurnEventKind {
        match self {
            Self::Delta(text) => TurnEventKind::TextDelta { text },
            Self::Replace(text) => TurnEventKind::TextReplacement { text },
        }
    }

    fn thought(self) -> TurnEventKind {
        match self {
            Self::Delta(text) => TurnEventKind::ThoughtDelta { text },
            Self::Replace(text) => TurnEventKind::ThoughtReplacement { text },
        }
    }
}

#[derive(Default)]
struct MessageStream {
    order: Vec<String>,
    positions: HashMap<acp::MessageId, usize>,
    bytes: usize,
}

impl MessageStream {
    fn position(&mut self, id: acp::MessageId) -> agent_client_protocol::Result<usize> {
        if let Some(&index) = self.positions.get(&id) {
            return Ok(index);
        }
        if self.order.len() >= 4096 {
            return Err(protocol_error("ACP turn exceeded its message count limit"));
        }
        let index = self.order.len();
        self.order.push(String::new());
        self.positions.insert(id, index);
        Ok(index)
    }

    fn resize(&mut self, previous: usize, next: usize) -> agent_client_protocol::Result<()> {
        let bytes = self.bytes.saturating_sub(previous).saturating_add(next);
        if bytes > 4 * 1024 * 1024 {
            return Err(protocol_error("ACP turn exceeded its text stream limit"));
        }
        self.bytes = bytes;
        Ok(())
    }

    fn append(
        &mut self,
        id: acp::MessageId,
        text: String,
    ) -> agent_client_protocol::Result<Option<TextUpdate>> {
        if text.is_empty() {
            return Ok(None);
        }
        let index = self.position(id)?;
        self.resize(0, text.len())?;
        self.order[index].push_str(&text);
        if index + 1 == self.order.len() {
            Ok(Some(TextUpdate::Delta(text)))
        } else {
            Ok(Some(TextUpdate::Replace(self.order.concat())))
        }
    }

    fn chunk(
        &mut self,
        chunk: acp::ContentChunk,
    ) -> agent_client_protocol::Result<Option<TextUpdate>> {
        let acp::ContentBlock::Text(content) = chunk.content else {
            return Ok(None);
        };
        self.append(chunk.message_id, content.text)
    }

    fn snapshot(
        &mut self,
        id: acp::MessageId,
        content: MaybeUndefined<Vec<acp::ContentBlock>>,
    ) -> agent_client_protocol::Result<Option<TextUpdate>> {
        let replacement = match content {
            MaybeUndefined::Undefined => return Ok(None),
            MaybeUndefined::Null => String::new(),
            MaybeUndefined::Value(blocks) => blocks
                .into_iter()
                .filter_map(|block| match block {
                    acp::ContentBlock::Text(content) => Some(content.text),
                    _ => None,
                })
                .collect(),
        };
        self.replace(id, replacement)
    }

    fn replace(
        &mut self,
        id: acp::MessageId,
        replacement: String,
    ) -> agent_client_protocol::Result<Option<TextUpdate>> {
        let index = self.position(id)?;
        if self.order[index] == replacement {
            return Ok(None);
        }
        self.resize(self.order[index].len(), replacement.len())?;
        let delta = (index + 1 == self.order.len())
            .then(|| {
                replacement
                    .strip_prefix(self.order[index].as_str())
                    .map(str::to_owned)
            })
            .flatten();
        self.order[index] = replacement;
        Ok(Some(match delta {
            Some(delta) => TextUpdate::Delta(delta),
            None => TextUpdate::Replace(self.order.concat()),
        }))
    }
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
    fn authoritative_message_changes_preserve_order_and_can_clear_text() {
        let a = acp::MessageId::new("a");
        let b = acp::MessageId::new("b");
        let mut stream = MessageStream::default();
        assert!(matches!(
            stream.append(a.clone(), "old".into()).unwrap(),
            Some(TextUpdate::Delta(_))
        ));
        assert!(matches!(
            stream.append(b.clone(), " second".into()).unwrap(),
            Some(TextUpdate::Delta(_))
        ));
        let correction = stream
            .replace(a.clone(), "corrected".into())
            .unwrap()
            .unwrap()
            .message();
        assert_eq!(
            correction,
            TurnEventKind::TextReplacement {
                text: "corrected second".into()
            }
        );
        let clear = stream
            .snapshot(b, MaybeUndefined::Null)
            .unwrap()
            .unwrap()
            .thought();
        assert_eq!(
            clear,
            TurnEventKind::ThoughtReplacement {
                text: "corrected".into()
            }
        );
        assert!(stream.replace(a, "corrected".into()).unwrap().is_none());
    }
}
