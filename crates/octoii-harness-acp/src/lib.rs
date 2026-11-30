//! Stable ACP v1 over a local subprocess. The host authorizes the executable, profile,
//! workspace, and approval resolutions. No client filesystem or terminal methods
//! are advertised or served over ACP.
mod dialect;
mod events;
mod session;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::{ConnectionTo, schema as acp};
use agent_client_protocol::{Agent, ByteStreams, Client, Error, ErrorCode};
use octoii_harness_core::{
    AccountStatus, CanonicalTurnEvent, ContinuationOperation, Control, ControlRequest,
    HarnessAdapter, HarnessCapabilities, HarnessConfiguration, HarnessControl, HarnessError,
    InteractionResolution, McpStdio, NativeInteraction, OpenSession, SessionContinuation,
    StartTurn,
};
use tokio::sync::{Mutex as AsyncMutex, Notify, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

use crate::events::{ActiveTurn, SharedState, State, dispatch};
use crate::session::Session;
pub use dialect::{AcpDialect, AcpProvider, CustomAcpDialect, GOOGLE_GEMINI_ENVIRONMENT};

const INITIALIZE_TIMEOUT: Duration = Duration::from_secs(15);
const SESSION_TIMEOUT: Duration = Duration::from_secs(30);
const EVENT_CAPACITY: usize = 1024;

/// Host-owned inputs for one ACP subprocess. Environment values must come from
/// the selected account or the host's authorization for this instance.
pub struct AcpLaunch {
    pub profile_dir: PathBuf,
    pub cwd: PathBuf,
    pub account: AccountStatus,
    pub allowed_environment: BTreeMap<OsString, OsString>,
}

/// A negotiated ACP process serving one live provider session and one turn at a time.
pub struct AcpAdapter {
    connection: ConnectionTo<Agent>,
    capabilities: HarnessCapabilities,
    agent_info: Option<acp::Implementation>,
    cwd: PathBuf,
    state: SharedState,
    events: AsyncMutex<mpsc::Receiver<CanonicalTurnEvent>>,
    event_source: mpsc::WeakSender<CanonicalTurnEvent>,
    operations: AsyncMutex<()>,
    worker: AsyncMutex<Option<Worker>>,
    shutdown: Arc<Notify>,
}

struct Worker {
    task: JoinHandle<()>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl AcpAdapter {
    pub async fn launch(dialect: AcpDialect, launch: AcpLaunch) -> Result<Self, HarnessError> {
        let cwd = launch
            .cwd
            .canonicalize()
            .map_err(|_| HarnessError::Unavailable("ACP workspace is inaccessible".into()))?;
        let mut command = dialect.command(
            &launch.profile_dir,
            &cwd,
            launch.account,
            launch.allowed_environment,
        )?;
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| {
                HarnessError::Unavailable(format!(
                    "failed to launch {} ACP executable: {error}",
                    dialect.id(),
                ))
            })?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| HarnessError::Process("ACP stdin unavailable".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| HarnessError::Process("ACP stdout unavailable".into()))?;
        let transport = ByteStreams::new(stdin.compat_write(), stdout.compat());

        let state = Arc::new(Mutex::new(State::default()));
        let (events, event_rx) = mpsc::channel(EVENT_CAPACITY);
        let event_source = events.downgrade();
        let (ready_tx, ready_rx) = oneshot::channel();
        let shutdown = Arc::new(Notify::new());
        let worker_shutdown = shutdown.clone();
        let worker_state = state.clone();
        let task = tokio::spawn(async move {
            let update_state = worker_state.clone();
            let update_events = events.clone();
            let update_shutdown = worker_shutdown.clone();
            let approval_state = worker_state.clone();
            let approval_events = events.clone();
            let approval_shutdown = worker_shutdown.clone();
            let steps = dialect
                .declared_capabilities()
                .interactions
                .contains(&NativeInteraction::StepList);
            let approvals = dialect
                .declared_capabilities()
                .interactions
                .contains(&NativeInteraction::Approval);
            let client = Client
                .v1()
                .on_receive_notification(
                    async move |notification: acp::SessionNotification, _| {
                        dispatch(&update_state, &update_events, &update_shutdown, |state| {
                            state.update(notification, &update_events, steps)
                        })
                    },
                    agent_client_protocol::on_receive_notification!(),
                )
                .on_receive_request(
                    async move |request: acp::RequestPermissionRequest,
                                responder,
                                connection: ConnectionTo<Agent>| {
                        let pending = dispatch(
                            &approval_state,
                            &approval_events,
                            &approval_shutdown,
                            |state| {
                                state.permission(request, responder, &approval_events, approvals)
                            },
                        )?;
                        if let Some(pending) = pending {
                            connection.spawn(pending.observe(approval_state.clone()))?;
                        }
                        Ok(())
                    },
                    agent_client_protocol::on_receive_request!(),
                );
            let _ = client
                .connect_with(transport, async move |connection| {
                    let result = initialize(connection, &dialect).await;
                    let Ok((connection, capabilities, initialized)) = result else {
                        let _ = ready_tx.send(result);
                        return Ok(());
                    };
                    if ready_tx
                        .send(Ok((connection.clone(), capabilities, initialized)))
                        .is_ok()
                    {
                        tokio::select! {
                            () = connection.incoming_closed() => {}
                            () = worker_shutdown.notified() => {}
                        }
                    }
                    Ok(())
                })
                .await;
            worker_state
                .lock()
                .expect("ACP state lock poisoned")
                .disconnected(&events);
            let _ = child.kill().await;
        });
        let worker = Worker { task };
        let (connection, capabilities, initialized) =
            tokio::time::timeout(INITIALIZE_TIMEOUT, ready_rx)
                .await
                .map_err(|_| HarnessError::Unavailable("ACP initialization timed out".into()))?
                .map_err(|_| {
                    HarnessError::Process("ACP process closed during initialization".into())
                })??;
        Ok(Self {
            connection,
            capabilities,
            agent_info: initialized.agent_info,
            cwd,
            state,
            events: AsyncMutex::new(event_rx),
            event_source,
            operations: AsyncMutex::new(()),
            worker: AsyncMutex::new(Some(worker)),
            shutdown,
        })
    }

    pub fn agent_info(&self) -> Option<&acp::Implementation> {
        self.agent_info.as_ref()
    }

    /// Read the current provider session's narrower model and permission mode capabilities.
    pub fn session_capabilities(&self) -> Option<HarnessCapabilities> {
        self.state
            .lock()
            .expect("ACP state lock poisoned")
            .session
            .as_ref()
            .map(|session| session.capabilities(&self.capabilities))
    }

    async fn open(&self, request: OpenSession) -> Result<String, HarnessError> {
        let cwd = request
            .cwd
            .canonicalize()
            .map_err(|_| HarnessError::Unavailable("ACP workspace is inaccessible".into()))?;
        if self.cwd != cwd || !cwd.is_dir() {
            return Err(HarnessError::Unsupported(
                "ACP session cwd differs from the authorized launch workspace".into(),
            ));
        }
        if request
            .permission_mode
            .as_ref()
            .is_some_and(|mode| !self.capabilities.permission_modes.contains(mode))
        {
            return Err(HarnessError::Unsupported(
                "ACP permission mode exceeds the declared capabilities".into(),
            ));
        }

        let existing = {
            let mut state = self.state.lock().expect("ACP state lock poisoned");
            if state.closed || state.active.is_some() {
                return Err(HarnessError::Unavailable("ACP turn is still active".into()));
            }
            match (&state.session, &request.continuation) {
                (Some(session), SessionContinuation::Resume { provider_handle })
                    if &*session.id.0 == provider_handle && session.cwd == cwd =>
                {
                    if !request.mcp_servers.is_empty() {
                        return Err(HarnessError::Unsupported(
                            "ACP cannot change attached MCP servers in an open session".into(),
                        ));
                    }
                    state.session.take()
                }
                (Some(_), _) => {
                    return Err(HarnessError::Unavailable(
                        "ACP process already serves another live session".into(),
                    ));
                }
                (None, _) => None,
            }
        };

        let mcp_servers = request
            .mcp_servers
            .iter()
            .map(mcp_stdio)
            .collect::<Result<_, _>>()?;
        let mut session = match (existing, &request.continuation) {
            (Some(session), _) => session,
            (None, SessionContinuation::Create) => {
                let response = self
                    .connection
                    .send_request(acp::NewSessionRequest::new(cwd.clone()).mcp_servers(mcp_servers))
                    .block_task()
                    .await
                    .map_err(request_error)?;
                Session::new(
                    response.session_id,
                    cwd,
                    response.config_options.unwrap_or_default(),
                )?
            }
            (None, SessionContinuation::Resume { provider_handle }) => {
                if provider_handle.trim().is_empty()
                    || !self
                        .capabilities
                        .continuation
                        .contains(&ContinuationOperation::Resume)
                {
                    return Err(HarnessError::Unsupported(
                        "ACP agent did not advertise session resume".into(),
                    ));
                }
                let id = acp::SessionId::new(provider_handle.as_str());
                let response = self
                    .connection
                    .send_request(
                        acp::LoadSessionRequest::new(id.clone(), cwd.clone())
                            .mcp_servers(mcp_servers),
                    )
                    .block_task()
                    .await
                    .map_err(request_error)?;
                Session::new(id, cwd, response.config_options.unwrap_or_default())?
            }
        };
        session
            .configure(&self.connection, &self.capabilities, &request)
            .await?;
        let provider_handle = session.id.to_string();
        self.state.lock().expect("ACP state lock poisoned").session = Some(session);
        Ok(provider_handle)
    }

    async fn stop(&self) {
        if let Some(mut worker) = self.worker.lock().await.take() {
            self.shutdown.notify_one();
            if tokio::time::timeout(INITIALIZE_TIMEOUT, &mut worker.task)
                .await
                .is_err()
            {
                worker.task.abort();
            }
        }
    }
}

#[async_trait::async_trait(?Send)]
impl HarnessAdapter for AcpAdapter {
    fn capabilities(&self) -> &HarnessCapabilities {
        &self.capabilities
    }

    async fn open_session(&self, request: OpenSession) -> Result<String, HarnessError> {
        let _operation = self.operations.lock().await;
        if self.connection.termination().is_some() || self.connection.is_incoming_closed() {
            return Err(HarnessError::Unavailable("ACP process is closed".into()));
        }
        match tokio::time::timeout(SESSION_TIMEOUT, self.open(request)).await {
            Ok(result) => result,
            Err(_) => {
                self.stop().await;
                Err(HarnessError::Unknown(
                    "ACP session request timed out".into(),
                ))
            }
        }
    }

    async fn start_turn(&self, request: StartTurn) -> Result<(), HarnessError> {
        let _operation = self.operations.lock().await;
        let mut state = self.state.lock().expect("ACP state lock poisoned");
        if request.correlation.logical_turn_id.trim().is_empty() {
            return Err(HarnessError::Protocol(
                "ACP turn correlation is empty".into(),
            ));
        }
        if state.closed
            || state.active.is_some()
            || self.connection.termination().is_some()
            || self.connection.is_incoming_closed()
        {
            return Err(HarnessError::Unavailable(
                "ACP process is busy or closed".into(),
            ));
        }
        let session = state
            .session
            .as_ref()
            .filter(|session| session.id.0.as_ref() == request.correlation.provider_handle.as_str())
            .ok_or_else(|| HarnessError::Unavailable("ACP turn has no matching session".into()))?;
        let prompt = acp::PromptRequest::new(
            session.id.clone(),
            vec![acp::ContentBlock::Text(acp::TextContent::new(
                request.prompt,
            ))],
        );
        let events = self
            .event_source
            .upgrade()
            .ok_or_else(|| HarnessError::Unavailable("ACP event source is closed".into()))?;
        let correlation = request.correlation;
        state.active = Some(ActiveTurn::new(correlation.clone()));
        let state_ref = self.state.clone();
        let shutdown = self.shutdown.clone();
        let callbacks =
            self.connection
                .prepare_request(prompt)
                .on_receiving_result(async move |result| {
                    dispatch(&state_ref, &events, &shutdown, |state| {
                        state.acknowledge(&correlation, result, &events)
                    })
                });
        if callbacks.is_err() {
            state.active = None;
            return Err(HarnessError::Unknown(
                "ACP prompt dispatch could not be confirmed".into(),
            ));
        }
        Ok(())
    }

    async fn next_event(&self) -> Result<Option<CanonicalTurnEvent>, HarnessError> {
        let mut events = self.events.lock().await;
        if let Some(event) = events.recv().await {
            return Ok(Some(event));
        }
        Ok(self
            .state
            .lock()
            .expect("ACP state lock poisoned")
            .terminal
            .take())
    }

    async fn control(&self, request: ControlRequest) -> Result<(), HarnessError> {
        let _operation = self.operations.lock().await;
        match request.control {
            Control::Interrupt
                if self
                    .capabilities
                    .controls
                    .contains(&HarnessControl::Interrupt) =>
            {
                let mut state = self.state.lock().expect("ACP state lock poisoned");
                if state.active.as_ref().map(|turn| &turn.correlation) != Some(&request.correlation)
                {
                    return Err(HarnessError::Unavailable(
                        "ACP interrupt belongs to another turn".into(),
                    ));
                }
                let delivered = self
                    .connection
                    .send_notification(acp::CancelNotification::new(
                        request.correlation.provider_handle,
                    ))
                    .map_err(|_| {
                        HarnessError::Unknown(
                            "ACP interrupt delivery could not be confirmed".into(),
                        )
                    });
                state.cancel_turn_permissions();
                delivered
            }
            Control::Stop if self.capabilities.controls.contains(&HarnessControl::Stop) => {
                {
                    let state = self.state.lock().expect("ACP state lock poisoned");
                    if state.session.as_ref().is_none_or(|session| {
                        session.id.0.as_ref() != request.correlation.provider_handle.as_str()
                    }) || state
                        .active
                        .as_ref()
                        .is_some_and(|active| active.correlation != request.correlation)
                    {
                        return Err(HarnessError::Unavailable(
                            "ACP stop belongs to another session or turn".into(),
                        ));
                    }
                }
                self.stop().await;
                Ok(())
            }
            _ => Err(HarnessError::Unsupported(
                "ACP control was not negotiated".into(),
            )),
        }
    }

    async fn switch_session(
        &self,
        provider_handle: &str,
        configuration: HarnessConfiguration,
    ) -> Result<(), HarnessError> {
        let _operation = self.operations.lock().await;
        {
            let state = self.state.lock().expect("ACP state lock poisoned");
            if state
                .session
                .as_ref()
                .is_none_or(|session| &*session.id.0 != provider_handle)
            {
                return Err(HarnessError::Unavailable(
                    "ACP switch requires an open session".into(),
                ));
            }
        }
        let request = OpenSession {
            cwd: self.cwd.clone(),
            continuation: SessionContinuation::Resume {
                provider_handle: provider_handle.into(),
            },
            model: configuration.model,
            permission_mode: configuration.permission_mode,
            mcp_servers: Vec::new(),
        };
        match tokio::time::timeout(SESSION_TIMEOUT, self.open(request)).await {
            Ok(result) => result.map(|_| ()),
            Err(_) => {
                self.stop().await;
                Err(HarnessError::Unknown(
                    "ACP configuration request timed out".into(),
                ))
            }
        }
    }

    async fn resolve_interaction(
        &self,
        resolution: InteractionResolution,
    ) -> Result<(), HarnessError> {
        self.state
            .lock()
            .expect("ACP state lock poisoned")
            .resolve(resolution)
    }
}

async fn initialize(
    connection: ConnectionTo<Agent>,
    dialect: &AcpDialect,
) -> Result<
    (
        ConnectionTo<Agent>,
        HarnessCapabilities,
        acp::InitializeResponse,
    ),
    HarnessError,
> {
    let initialized = connection
        .send_request(
            acp::InitializeRequest::new(ProtocolVersion::V1).client_info(acp::Implementation::new(
                "octoii-harness",
                env!("CARGO_PKG_VERSION"),
            )),
        )
        .block_task()
        .await
        .map_err(|error| {
            if error.code == ErrorCode::INVALID_REQUEST {
                HarnessError::Unsupported("ACP initialization requires protocol 1".into())
            } else {
                request_error(error)
            }
        })?;
    let capabilities = dialect.negotiate(&initialized)?;
    Ok((connection, capabilities, initialized))
}

fn mcp_stdio(server: &McpStdio) -> Result<acp::McpServer, HarnessError> {
    if server.name.trim().is_empty() || !server.command.is_absolute() {
        return Err(HarnessError::Unsupported(
            "ACP requires a named MCP server and an absolute command".into(),
        ));
    }
    let environment = server
        .environment
        .iter()
        .map(|(name, value)| acp::EnvVariable::new(name, value))
        .collect();
    Ok(acp::McpServer::Stdio(
        acp::McpServerStdio::new(&server.name, &server.command)
            .args(server.args.clone())
            .env(environment),
    ))
}

fn connection_lost(error: &Error) -> bool {
    agent_client_protocol::is_connection_terminated(error)
        || agent_client_protocol::is_incoming_transport_closed(error)
}

fn request_error(error: Error) -> HarnessError {
    if connection_lost(&error) {
        HarnessError::Unknown("ACP connection closed before the response".into())
    } else if error.code == ErrorCode::AUTH_REQUIRED {
        HarnessError::Unavailable("ACP account requires authentication".into())
    } else if error.code == ErrorCode::METHOD_NOT_FOUND {
        HarnessError::Unsupported("ACP agent does not implement the requested operation".into())
    } else if error.code == ErrorCode::RESOURCE_NOT_FOUND {
        HarnessError::Unavailable("ACP agent could not verify the requested resource".into())
    } else {
        HarnessError::Protocol(format!("ACP request returned error {}", error.code.value()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use octoii_harness_core::{TurnCorrelation, TurnEventKind};
    use semver::VersionReq;
    use serde_json::json;
    use std::collections::BTreeSet;

    const MOCK: &str = r#"
import json
import os
import sys

scenario = sys.argv[1]
session = "session-1"
prompt_id = None
mode, model = "ask", "base"

def send(**message):
    print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)

def reply(id, **result):
    send(id=id, result=result)

def update(session, **update):
    send(method="session/update", params={"sessionId": session, "update": update})

def options():
    return [
        {"id":"model","name":"Model","category":"model","type":"select","currentValue":model,
         "options":[{"value":v,"name":v} for v in ["base","next"]]},
        {"id":"mode","name":"Mode","category":"mode","type":"select","currentValue":mode,
         "options":[{"value":v,"name":v} for v in ["ask","plan","unsupported"]]},
    ]

def permission(id, session):
    send(id=id, method="session/request_permission", params={
        "sessionId":session, "toolCall":{"toolCallId":"tool-1","title":"Check"},
        "options":[{"optionId":"allow","name":"Allow once","kind":"allow_once"},
                   {"optionId":"reject","name":"Reject once","kind":"reject_once"}],
    })

assert os.environ["HOME"] == os.environ["XDG_DATA_HOME"]
assert os.environ["ACP_MOCK_KEY"] == "instance-scoped"
assert "127.0.0.1" in os.environ["NO_PROXY"]

for line in sys.stdin:
    message = json.loads(line)
    id = message.get("id")
    method = message.get("method")
    params = message.get("params", {})
    if method == "initialize":
        assert params["protocolVersion"] == 1
        client = params.get("clientCapabilities", {})
        assert not client.get("terminal")
        assert not any(client.get("fs", {}).values())
        assert "elicitation" not in client
        version = "1.5.0" if scenario == "bad-version" else "1.5.1"
        wire = {"version-zero":0, "unexpected-protocol":37}.get(scenario, 1)
        reply(id, protocolVersion=wire, agentCapabilities={"loadSession": scenario != "no-load"},
              agentInfo={"name":"Mock ACP","version":version})
    elif method == "session/new":
        if scenario == "events":
            assert params["mcpServers"] == [{
                "name":"octoii", "command":os.path.join(params["cwd"], "mock-octoii"),
                "args":["mcp","stdio"], "env":[{"name":"OCTOII_TICKET","value":"test-ticket"}],
            }]
        if scenario == "auth":
            send(id=id, error={"code":-32000,"message":"sign in"})
        else:
            reply(id, sessionId=session, configOptions=options())
    elif method == "session/load":
        assert scenario == "resume" and params["sessionId"] == session
        update(session, sessionUpdate="agent_message_chunk", content={"type":"text","text":"old history"})
        reply(id, configOptions=options())
    elif method == "session/set_config_option":
        assert params["sessionId"] == session
        if params["configId"] == "mode":
            mode = params["value"]
        elif params["configId"] == "model":
            model = params["value"]
        else:
            raise AssertionError(params["configId"])
        reply(id, configOptions=options())
    elif method == "session/prompt":
        assert params["sessionId"] == session
        assert params["prompt"] == [{"type":"text","text":"hello"}]
        prompt_id = id
        if scenario == "drop":
            sys.exit(0)
        if scenario == "overflow":
            for _ in range(1200):
                update(session, sessionUpdate="agent_message_chunk", content={"type":"text","text":"fragment"})
            reply(id, stopReason="end_turn")
        elif scenario in ("stream", "resume", "partial-drop"):
            update(session, sessionUpdate="agent_message_chunk", content={"type":"text","text":"fresh chunk"})
            if scenario == "partial-drop":
                sys.exit(0)
            reply(id, stopReason="end_turn")
        elif scenario == "cancel-with-permission":
            permission("cancel-1", session)
        elif scenario == "withdraw":
            permission("withdraw-1", session)
            reply(id, stopReason="cancelled")
        elif scenario == "events":
            assert mode == "plan" and model == "next"
            update("another-session", sessionUpdate="agent_message_chunk", content={"type":"text","text":"wrong"})
            update(session, sessionUpdate="agent_message_chunk", content={"type":"text","text":"hello"})
            update(session, sessionUpdate="agent_thought_chunk", content={"type":"text","text":"thinking"})
            update(session, sessionUpdate="plan",
                   entries=[{"content":"check","priority":"high","status":"pending"}])
            update(session, sessionUpdate="tool_call", toolCallId="tool-1", title="Check",
                   rawInput={"key":"value"})
            permission(77, session)
    elif method == "session/cancel":
        assert scenario in ("cancel", "cancel-with-permission") and params["sessionId"] == session
        if scenario == "cancel":
            reply(prompt_id, stopReason="cancelled")
    elif id == 77:
        assert message["result"] == {"outcome":{"outcome":"selected","optionId":"reject"}}
        update(session, sessionUpdate="tool_call_update", toolCallId="tool-1", status="completed", rawOutput="ok")
        reply(prompt_id, stopReason="end_turn")
    elif id == "cancel-1":
        assert scenario == "cancel-with-permission"
        assert message["result"] == {"outcome":{"outcome":"cancelled"}}
        reply(prompt_id, stopReason="cancelled")
    elif id == "withdraw-1":
        assert message["result"] == {"outcome":{"outcome":"cancelled"}}
    else:
        raise AssertionError(method)
"#;

    fn mock_dialect(scenario: &str) -> AcpDialect {
        AcpDialect::custom(CustomAcpDialect {
            id: "mock".into(),
            executable: "python3".into(),
            argv: ["-u", "-c", MOCK, scenario].map(OsString::from).to_vec(),
            supported_versions: VersionReq::parse(">=1.5.1").unwrap(),
            protocol_versions: vec![1],
            required_environment: BTreeSet::from(["ACP_MOCK_KEY".into()]),
            capabilities: HarnessCapabilities {
                permission_modes: ["ask".into(), "plan".into()].into(),
                controls: [HarnessControl::Interrupt, HarnessControl::Stop].into(),
                continuation: [
                    ContinuationOperation::Resume,
                    ContinuationOperation::SwitchPermissionMode,
                    ContinuationOperation::SwitchModel,
                ]
                .into(),
                interactions: [NativeInteraction::Approval, NativeInteraction::StepList].into(),
            },
        })
        .unwrap()
    }

    fn launch_inputs(root: &std::path::Path) -> AcpLaunch {
        AcpLaunch {
            profile_dir: root.join("profile"),
            cwd: root.to_owned(),
            account: AccountStatus::Ready,
            allowed_environment: [("ACP_MOCK_KEY".into(), "instance-scoped".into())].into(),
        }
    }

    fn workspace() -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("profile")).unwrap();
        root
    }

    fn session(root: &std::path::Path) -> OpenSession {
        OpenSession {
            cwd: root.to_owned(),
            continuation: SessionContinuation::Create,
            model: None,
            permission_mode: None,
            mcp_servers: Vec::new(),
        }
    }

    fn turn(handle: &str) -> StartTurn {
        StartTurn {
            correlation: TurnCorrelation {
                provider_handle: handle.into(),
                logical_turn_id: "turn-1".into(),
            },
            prompt: "hello".into(),
        }
    }

    async fn next(adapter: &AcpAdapter) -> CanonicalTurnEvent {
        tokio::time::timeout(Duration::from_secs(3), adapter.next_event())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn typed_stdio_session_and_fenced_permission_round_trip() {
        let root = workspace();
        let adapter = AcpAdapter::launch(mock_dialect("events"), launch_inputs(root.path()))
            .await
            .unwrap();
        assert!(
            adapter
                .capabilities()
                .continuation
                .contains(&ContinuationOperation::Resume)
        );
        let mut request = session(root.path());
        request.permission_mode = Some("plan".into());
        request.mcp_servers.push(McpStdio {
            name: "octoii".into(),
            command: root.path().canonicalize().unwrap().join("mock-octoii"),
            args: vec!["mcp".into(), "stdio".into()],
            environment: [("OCTOII_TICKET".into(), "test-ticket".into())].into(),
        });
        let handle = adapter.open_session(request).await.unwrap();
        assert_eq!(handle, "session-1");
        let negotiated = adapter.session_capabilities().unwrap();
        assert_eq!(
            negotiated.permission_modes,
            ["ask".into(), "plan".into()].into()
        );
        adapter
            .switch_session(
                &handle,
                HarnessConfiguration {
                    model: Some("next".into()),
                    permission_mode: None,
                },
            )
            .await
            .unwrap();
        let request = turn(&handle);
        let correlation = request.correlation.clone();
        adapter.start_turn(request).await.unwrap();
        for expected in [
            TurnEventKind::TextDelta {
                text: "hello".into(),
            },
            TurnEventKind::ThoughtDelta {
                text: "thinking".into(),
            },
            TurnEventKind::StepList {
                request_id: "turn-1".into(),
                payload: json!({"entries":[{"content":"check","priority":"high","status":"pending"}]}),
            },
            TurnEventKind::ToolCall {
                request_id: "tool-1".into(),
                name: "Check".into(),
                input: json!({"key":"value"}),
            },
        ] {
            let event = next(&adapter).await;
            assert_eq!(event.correlation, correlation);
            assert_eq!(event.kind, expected);
        }
        let approval = next(&adapter).await;
        assert_eq!(approval.correlation, correlation);
        let TurnEventKind::Approval { request_id, .. } = approval.kind else {
            panic!("missing approval")
        };
        assert_eq!(request_id, "77/1");
        let mut resolution = InteractionResolution {
            correlation: correlation.clone(),
            request_id,
            response: json!({"action":"select","option_id":"reject"}),
        };
        resolution.correlation.logical_turn_id = "another-turn".into();
        assert!(matches!(
            adapter.resolve_interaction(resolution.clone()).await,
            Err(HarnessError::Unavailable(_))
        ));
        resolution.correlation = correlation.clone();
        resolution.response = json!({"action":"select","option_id":"unoffered"});
        assert!(matches!(
            adapter.resolve_interaction(resolution.clone()).await,
            Err(HarnessError::Protocol(_))
        ));
        resolution.response = json!({"approved":false});
        adapter.resolve_interaction(resolution).await.unwrap();
        assert!(matches!(
            next(&adapter).await.kind,
            TurnEventKind::ToolUpdate { .. }
        ));
        assert_eq!(next(&adapter).await.kind, TurnEventKind::Completed);
        adapter
            .control(ControlRequest {
                correlation,
                control: Control::Stop,
            })
            .await
            .unwrap();
        assert_eq!(adapter.next_event().await.unwrap(), None);
    }

    #[tokio::test]
    async fn rejects_wrong_versions_and_missing_credentials() {
        for scenario in ["version-zero", "unexpected-protocol", "bad-version"] {
            let root = workspace();
            let result =
                AcpAdapter::launch(mock_dialect(scenario), launch_inputs(root.path())).await;
            let Err(error) = result else {
                panic!("{scenario} unexpectedly negotiated ACP")
            };
            assert!(
                matches!(error, HarnessError::Unsupported(_)),
                "{scenario}: {error}"
            );
        }

        let root = workspace();
        let mut launch = launch_inputs(root.path());
        launch.allowed_environment.clear();
        assert!(matches!(
            AcpAdapter::launch(mock_dialect("auth"), launch).await,
            Err(HarnessError::Unavailable(_))
        ));
        let adapter = AcpAdapter::launch(mock_dialect("auth"), launch_inputs(root.path()))
            .await
            .unwrap();
        assert!(matches!(
            adapter.open_session(session(root.path())).await,
            Err(HarnessError::Unavailable(_))
        ));
    }

    #[tokio::test]
    async fn load_requires_capability_and_does_not_replay_history_into_live_turn() {
        let root = workspace();
        let adapter = AcpAdapter::launch(mock_dialect("resume"), launch_inputs(root.path()))
            .await
            .unwrap();
        assert!(
            adapter
                .capabilities()
                .continuation
                .contains(&ContinuationOperation::Resume)
        );
        let mut request = session(root.path());
        request.continuation = SessionContinuation::Resume {
            provider_handle: "session-1".into(),
        };
        let no_load = AcpAdapter::launch(mock_dialect("no-load"), launch_inputs(root.path()))
            .await
            .unwrap();
        assert!(matches!(
            no_load.open_session(request.clone()).await,
            Err(HarnessError::Unsupported(_))
        ));

        let handle = adapter.open_session(request).await.unwrap();
        assert_eq!(handle, "session-1");
        adapter.start_turn(turn(&handle)).await.unwrap();
        assert_eq!(
            next(&adapter).await.kind,
            TurnEventKind::TextDelta {
                text: "fresh chunk".into()
            }
        );
        assert_eq!(next(&adapter).await.kind, TurnEventKind::Completed);
    }

    #[tokio::test]
    async fn cancellation_and_ambiguous_delivery_have_distinct_terminal_events() {
        for scenario in ["cancel", "cancel-with-permission", "drop", "partial-drop"] {
            let root = workspace();
            let adapter = AcpAdapter::launch(mock_dialect(scenario), launch_inputs(root.path()))
                .await
                .unwrap();
            let handle = adapter.open_session(session(root.path())).await.unwrap();
            let request = turn(&handle);
            let correlation = request.correlation.clone();
            adapter.start_turn(request).await.unwrap();
            if scenario == "cancel-with-permission" {
                assert!(matches!(
                    next(&adapter).await.kind,
                    TurnEventKind::Approval { .. }
                ));
            }
            if scenario.starts_with("cancel") {
                let mut wrong = correlation.clone();
                wrong.logical_turn_id = "another-turn".into();
                assert!(matches!(
                    adapter
                        .control(ControlRequest {
                            correlation: wrong,
                            control: Control::Interrupt
                        })
                        .await,
                    Err(HarnessError::Unavailable(_)),
                ));
                adapter
                    .control(ControlRequest {
                        correlation: correlation.clone(),
                        control: Control::Interrupt,
                    })
                    .await
                    .unwrap();
            }
            if scenario == "partial-drop" {
                assert_eq!(
                    next(&adapter).await.kind,
                    TurnEventKind::TextDelta {
                        text: "fresh chunk".into()
                    }
                );
            }
            let event = next(&adapter).await;
            assert_eq!(event.correlation, correlation);
            if scenario.starts_with("cancel") {
                assert_eq!(event.kind, TurnEventKind::Cancelled);
            } else {
                assert!(matches!(event.kind, TurnEventKind::Unknown { .. }));
                assert_eq!(adapter.next_event().await.unwrap(), None);
            }
        }
    }

    #[tokio::test]
    async fn overflow_preserves_an_unknown_terminal_outcome() {
        let root = workspace();
        let adapter = AcpAdapter::launch(mock_dialect("overflow"), launch_inputs(root.path()))
            .await
            .unwrap();
        let handle = adapter.open_session(session(root.path())).await.unwrap();
        adapter.start_turn(turn(&handle)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), adapter.connection.terminated())
            .await
            .unwrap();
        for _ in 0..EVENT_CAPACITY {
            assert!(matches!(
                next(&adapter).await.kind,
                TurnEventKind::TextDelta { .. }
            ));
        }
        assert!(matches!(
            next(&adapter).await.kind,
            TurnEventKind::Unknown { .. }
        ));
        assert_eq!(adapter.next_event().await.unwrap(), None);
    }

    #[tokio::test]
    async fn streams_updates_before_the_prompt_stop_reason() {
        let root = workspace();
        let adapter = AcpAdapter::launch(mock_dialect("stream"), launch_inputs(root.path()))
            .await
            .unwrap();
        let handle = adapter.open_session(session(root.path())).await.unwrap();
        adapter.start_turn(turn(&handle)).await.unwrap();
        assert_eq!(
            next(&adapter).await.kind,
            TurnEventKind::TextDelta {
                text: "fresh chunk".into()
            }
        );
        assert_eq!(next(&adapter).await.kind, TurnEventKind::Completed);
    }

    #[tokio::test]
    async fn prompt_cancellation_retires_pending_permission() {
        let root = workspace();
        let adapter = AcpAdapter::launch(mock_dialect("withdraw"), launch_inputs(root.path()))
            .await
            .unwrap();
        let handle = adapter.open_session(session(root.path())).await.unwrap();
        adapter.start_turn(turn(&handle)).await.unwrap();
        let approval = next(&adapter).await;
        let TurnEventKind::Approval { request_id, .. } = approval.kind else {
            panic!("missing approval")
        };
        assert_eq!(next(&adapter).await.kind, TurnEventKind::Cancelled);
        assert!(matches!(
            adapter
                .resolve_interaction(InteractionResolution {
                    correlation: approval.correlation,
                    request_id,
                    response: json!({"approved":true}),
                })
                .await,
            Err(HarnessError::Unavailable(_))
        ));
    }

    #[tokio::test]
    #[ignore = "requires the installed AGY binary"]
    async fn installed_agy_negotiates_stable_protocol() {
        let root = workspace();
        let adapter = AcpAdapter::launch(
            AcpProvider::Antigravity.dialect(),
            AcpLaunch {
                allowed_environment: BTreeMap::new(),
                ..launch_inputs(root.path())
            },
        )
        .await
        .unwrap();
        let identity = adapter.agent_info().expect("reported ACP server identity");
        assert_eq!(identity.name, "Antigravity ACP Server");
        assert!(
            VersionReq::parse(">=1.5.1")
                .unwrap()
                .matches(&semver::Version::parse(&identity.version).unwrap())
        );
        assert!(
            adapter
                .capabilities()
                .continuation
                .contains(&ContinuationOperation::Resume)
        );
        println!(
            "{} {} accepted ACP protocol 1; session/load advertised",
            identity.name, identity.version
        );
    }
}
