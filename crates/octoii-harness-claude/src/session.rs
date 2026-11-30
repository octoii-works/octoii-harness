use std::collections::HashMap;
use std::ffi::OsString;
use std::path::Path;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use octoii_harness_core::process::{ChildEnvironment, JsonStdio};
use octoii_harness_core::{
    CanonicalTurnEvent, HarnessError, InteractionResolution, McpStdio, StartTurn, TurnCorrelation,
    TurnEventKind,
};
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::AbortHandle;
use tokio::time::timeout;

use super::protocol::{self, NativeRequest, StreamState};

const CONTROL_TIMEOUT: Duration = Duration::from_secs(20);
const EVENT_LIMIT: usize = 128;
const IN_FLIGHT_LIMIT: usize = 32;

type Reply = oneshot::Sender<Result<Value, HarnessError>>;
type Termination = Arc<StdMutex<Option<CanonicalTurnEvent>>>;

pub(super) enum Launch<'a> {
    Create(&'a str),
    Resume(&'a str),
}

pub(super) async fn launch(
    executable: &Path,
    environment: &ChildEnvironment,
    cwd: &Path,
    launch: Launch<'_>,
    model: Option<&str>,
    mode: &str,
) -> Result<(JsonStdio, Value), HarnessError> {
    let (flag, handle) = match launch {
        Launch::Create(handle) => ("--session-id", handle),
        Launch::Resume(handle) => ("--resume", handle),
    };
    let mut args: Vec<OsString> = [
        "--print",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--include-partial-messages",
        "--permission-prompt-tool",
        "stdio",
        "--setting-sources",
        "",
        "--strict-mcp-config",
        "--permission-mode",
        mode,
        flag,
        handle,
    ]
    .into_iter()
    .map(OsString::from)
    .collect();
    if let Some(model) = model {
        args.push("--model".into());
        args.push(model.into());
    }
    let args: Vec<_> = args.iter().map(OsString::as_os_str).collect();
    let mut process = JsonStdio::spawn(executable, &args, Some(cwd), environment)?;
    let initialization = startup_control(
        &mut process,
        handle,
        "initialize",
        json!({"subtype":"initialize","hooks":null}),
    )
    .await;
    let initialization = match (initialization, launch) {
        (Err(HarnessError::Unavailable(_)), Launch::Resume(_)) => {
            return Err(HarnessError::Unavailable(
                "Claude could not verify the resumed session".into(),
            ));
        }
        (result, _) => result?,
    };
    protocol::check_version(protocol::field(&initialization, "claude_code_version")?)?;
    if initialization
        .get("current_permission_mode")
        .and_then(Value::as_str)
        != Some(mode)
    {
        return Err(HarnessError::Unsupported(
            "Claude did not negotiate the requested permission mode".into(),
        ));
    }
    Ok((process, initialization))
}

pub(super) async fn configure_mcp(
    process: &mut JsonStdio,
    handle: &str,
    servers: &[McpStdio],
) -> Result<(), HarnessError> {
    if servers.is_empty() {
        return Ok(());
    }
    let mut config = serde_json::Map::new();
    for server in servers {
        if !server.command.is_absolute() || server.name.is_empty() {
            return Err(HarnessError::Protocol(
                "Claude MCP requires a name and absolute executable".into(),
            ));
        }
        if config.insert(server.name.clone(), json!({
            "type":"stdio", "command":server.command, "args":server.args, "env":server.environment
        })).is_some() {
            return Err(HarnessError::Protocol("duplicate Claude MCP server name".into()));
        }
    }

    let added = startup_control(
        process,
        handle,
        "configure-mcp",
        json!({"subtype":"mcp_set_servers","servers":config}),
    )
    .await?;
    if !added["errors"]
        .as_object()
        .is_some_and(serde_json::Map::is_empty)
        || !added["added"].as_array().is_some_and(|added| {
            servers
                .iter()
                .all(|server| added.iter().any(|value| value == &server.name))
        })
    {
        return Err(HarnessError::Unavailable(
            "Claude did not register all scoped MCP servers".into(),
        ));
    }
    let status = startup_control(
        process,
        handle,
        "mcp-status",
        json!({"subtype":"mcp_status"}),
    )
    .await?;
    if !status["mcpServers"].as_array().is_some_and(|rows| {
        rows.len() == servers.len()
            && servers.iter().all(|server| {
                rows.iter()
                    .any(|row| row["name"] == server.name && row["status"] == "connected")
            })
    }) {
        return Err(HarnessError::Unavailable(
            "Claude scoped MCP servers did not connect".into(),
        ));
    }
    Ok(())
}

async fn startup_control(
    process: &mut JsonStdio,
    handle: &str,
    request_id: &str,
    request: Value,
) -> Result<Value, HarnessError> {
    timeout(CONTROL_TIMEOUT, async {
        process
            .write(&protocol::control_request(request_id, request))
            .await?;
        while let Some(frame) = process.read().await? {
            protocol::validate_session(&frame, handle)?;
            match frame["type"].as_str() {
                Some("control_response") => {
                    let (id, response) = protocol::control_response(&frame)?;
                    if id != request_id {
                        return Err(HarnessError::Protocol(
                            "Claude startup response ID did not match".into(),
                        ));
                    }
                    return response;
                }
                Some("result") => break,
                Some("control_request") => {
                    let id = protocol::field(&frame, "request_id")?;
                    process.write(&protocol::control_error(id)).await?;
                }
                _ => {}
            }
        }
        Err(HarnessError::Unavailable(
            "Claude exited before confirming stream-json startup".into(),
        ))
    })
    .await
    .map_err(|_| HarnessError::Process("Claude stream-json startup timed out".into()))?
}

pub(super) struct Session {
    handle: String,
    commands: mpsc::Sender<Command>,
    events: Mutex<mpsc::Receiver<CanonicalTurnEvent>>,
    termination: Termination,
    abort: AbortHandle,
}

enum Operation {
    Start(StartTurn),
    Interrupt(TurnCorrelation),
    Switch(Value),
    Resolve(InteractionResolution),
    Stop(TurnCorrelation),
}

struct Command {
    operation: Operation,
    reply: Reply,
}

impl Session {
    pub(super) fn new(handle: String, process: JsonStdio) -> Self {
        let (commands, requests) = mpsc::channel(IN_FLIGHT_LIMIT);
        let (sink, events) = mpsc::channel(EVENT_LIMIT);
        let termination = Termination::default();
        let abort = tokio::spawn(run(
            handle.clone(),
            process,
            requests,
            sink,
            termination.clone(),
        ))
        .abort_handle();
        Self {
            handle,
            commands,
            events: Mutex::new(events),
            termination,
            abort,
        }
    }

    pub(super) fn require_handle(&self, handle: &str) -> Result<(), HarnessError> {
        if self.handle != handle {
            return Err(HarnessError::Unavailable(
                "Claude provider handle does not match the open session".into(),
            ));
        }
        Ok(())
    }

    pub(super) async fn next_event(&self) -> Option<CanonicalTurnEvent> {
        let event = self.events.lock().await.recv().await;
        event.or_else(|| self.termination.lock().ok()?.take())
    }

    pub(super) async fn start_turn(&self, request: StartTurn) -> Result<(), HarnessError> {
        self.require_handle(&request.correlation.provider_handle)?;
        self.exchange(Operation::Start(request)).await?;
        Ok(())
    }

    pub(super) async fn interrupt(&self, correlation: TurnCorrelation) -> Result<(), HarnessError> {
        self.require_handle(&correlation.provider_handle)?;
        self.exchange(Operation::Interrupt(correlation)).await?;
        Ok(())
    }

    pub(super) async fn stop(&self, correlation: TurnCorrelation) -> Result<(), HarnessError> {
        self.require_handle(&correlation.provider_handle)?;
        self.exchange(Operation::Stop(correlation)).await?;
        Ok(())
    }

    pub(super) async fn resolve(
        &self,
        resolution: InteractionResolution,
    ) -> Result<(), HarnessError> {
        self.require_handle(&resolution.correlation.provider_handle)?;
        self.exchange(Operation::Resolve(resolution)).await?;
        Ok(())
    }

    pub(super) async fn switch(&self, request: Value) -> Result<Value, HarnessError> {
        self.exchange(Operation::Switch(request)).await
    }

    async fn exchange(&self, operation: Operation) -> Result<Value, HarnessError> {
        let (reply, response) = oneshot::channel();
        let sent = timeout(
            CONTROL_TIMEOUT,
            self.commands.send(Command { operation, reply }),
        )
        .await;
        match sent {
            Ok(Ok(())) => {}
            _ => {
                return Err(HarnessError::Process(
                    "Claude command queue is unavailable".into(),
                ));
            }
        }
        match timeout(CONTROL_TIMEOUT, response).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(HarnessError::Unknown(
                "Claude stream ended before confirming delivery".into(),
            )),
            Err(_) => {
                self.abort.abort();
                Err(HarnessError::Unknown(
                    "Claude did not confirm delivery before the deadline".into(),
                ))
            }
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

struct Router {
    handle: String,
    events: mpsc::Sender<CanonicalTurnEvent>,
    active: Option<Turn>,
    sequence: u64,
    outgoing: HashMap<String, Reply>,
}

struct Turn {
    correlation: TurnCorrelation,
    incoming: HashMap<String, NativeRequest>,
    stream: StreamState,
    interrupted: bool,
}

async fn run(
    handle: String,
    mut process: JsonStdio,
    mut requests: mpsc::Receiver<Command>,
    events: mpsc::Sender<CanonicalTurnEvent>,
    termination: Termination,
) {
    let mut router = Router {
        handle,
        events,
        active: None,
        sequence: 0,
        outgoing: HashMap::new(),
    };
    loop {
        let result = tokio::select! {
            command = requests.recv() => match command {
                Some(command) => router.command(&mut process, command).await,
                None => break,
            },
            frame = process.read() => match frame {
                Ok(Some(frame)) => router.route(&mut process, frame).await,
                Ok(None) | Err(_) => break,
            },
        };
        if !matches!(result, Ok(true)) {
            break;
        }
    }
    if let Some(active) = router.active.take()
        && let Ok(mut terminal) = termination.lock()
    {
        *terminal = Some(CanonicalTurnEvent {
            correlation: active.correlation,
            kind: TurnEventKind::Unknown {
                message: "Claude stream ended before the turn completed".into(),
            },
        });
    }
    let _ = process.stop().await;
}

impl Router {
    async fn command(
        &mut self,
        process: &mut JsonStdio,
        command: Command,
    ) -> Result<bool, HarnessError> {
        let Command { operation, reply } = command;
        let result = match operation {
            Operation::Start(request) => {
                if self.active.is_some() {
                    Err(HarnessError::Unavailable(
                        "Claude session has a pending turn".into(),
                    ))
                } else {
                    self.active = Some(Turn {
                        correlation: request.correlation,
                        incoming: HashMap::new(),
                        stream: StreamState::default(),
                        interrupted: false,
                    });
                    process
                        .write(&protocol::user_message(&self.handle, &request.prompt))
                        .await?;
                    Ok(Value::Null)
                }
            }
            Operation::Resolve(resolution) => self.resolve(process, resolution).await,
            Operation::Interrupt(correlation) => match self.require_turn(&correlation) {
                Ok(turn) => {
                    turn.interrupted = true;
                    return self
                        .provider_call(process, json!({"subtype":"interrupt"}), reply)
                        .await;
                }
                Err(error) => Err(error),
            },
            Operation::Switch(request) => {
                if self.active.is_some() {
                    Err(HarnessError::Unavailable(
                        "Claude configuration changes require an idle turn".into(),
                    ))
                } else {
                    return self.provider_call(process, request, reply).await;
                }
            }
            Operation::Stop(correlation) => {
                if let Some(turn) = &self.active
                    && turn.correlation != correlation
                {
                    Err(HarnessError::Unavailable(
                        "Claude logical turn identity does not match".into(),
                    ))
                } else {
                    let result = process.stop().await.map(|()| Value::Null);
                    let _ = reply.send(result);
                    return Ok(false);
                }
            }
        };
        let corrupted = matches!(result, Err(HarnessError::Unknown(_)));
        let _ = reply.send(result);
        Ok(!corrupted)
    }

    async fn provider_call(
        &mut self,
        process: &mut JsonStdio,
        request: Value,
        reply: Reply,
    ) -> Result<bool, HarnessError> {
        if self.outgoing.len() >= IN_FLIGHT_LIMIT {
            let _ = reply.send(Err(HarnessError::Process(
                "Claude control capacity reached".into(),
            )));
            return Ok(true);
        }
        self.sequence += 1;
        let id = format!("octoii-{}", self.sequence);
        process
            .write(&protocol::control_request(&id, request))
            .await?;
        self.outgoing.insert(id, reply);
        Ok(true)
    }

    async fn route(&mut self, process: &mut JsonStdio, frame: Value) -> Result<bool, HarnessError> {
        protocol::validate_session(&frame, &self.handle)?;
        match protocol::field(&frame, "type")? {
            "control_response" => {
                let (id, response) = protocol::control_response(&frame)?;
                if let Some(reply) = self.outgoing.remove(id) {
                    let _ = reply.send(response);
                }
            }
            "control_cancel_request" => {
                if let Some(turn) = self.active.as_mut() {
                    turn.incoming.remove(protocol::field(&frame, "request_id")?);
                }
            }
            "control_request" => self.provider_request(process, frame).await?,
            _ => {
                let Some(turn) = self.active.as_mut() else {
                    return Ok(true);
                };
                for kind in turn.stream.events(&frame, turn.interrupted)? {
                    let terminal = matches!(
                        kind,
                        TurnEventKind::Completed
                            | TurnEventKind::Failed { .. }
                            | TurnEventKind::Cancelled
                    );
                    emit(&self.events, &turn.correlation, kind)?;
                    if terminal {
                        self.active = None;
                        break;
                    }
                }
            }
        }
        Ok(true)
    }

    async fn provider_request(
        &mut self,
        process: &mut JsonStdio,
        frame: Value,
    ) -> Result<(), HarnessError> {
        let id = protocol::field(&frame, "request_id")?;
        let request = &frame["request"];
        if let Some(turn) = self.active.as_mut()
            && let Some(native) = NativeRequest::parse(request)?
        {
            if turn.incoming.len() >= IN_FLIGHT_LIMIT || turn.incoming.contains_key(id) {
                return Err(HarnessError::Protocol(
                    "Claude interaction capacity or identity violation".into(),
                ));
            }
            emit(
                &self.events,
                &turn.correlation,
                native.event(id.to_owned(), request.clone()),
            )?;
            turn.incoming.insert(id.into(), native);
        } else {
            process.write(&protocol::control_error(id)).await?;
        }
        Ok(())
    }

    async fn resolve(
        &mut self,
        process: &mut JsonStdio,
        resolution: InteractionResolution,
    ) -> Result<Value, HarnessError> {
        let turn = self.require_turn(&resolution.correlation)?;
        let native = turn.incoming.get(&resolution.request_id).ok_or_else(|| {
            HarnessError::Unavailable("Claude interaction is not pending for this turn".into())
        })?;
        let response = native.response(&resolution.request_id, resolution.response)?;
        turn.incoming.remove(&resolution.request_id);
        process.write(&response).await.map_err(|_| {
            HarnessError::Unknown("Claude interaction delivery could not be verified".into())
        })?;
        Ok(Value::Null)
    }

    fn require_turn(&mut self, correlation: &TurnCorrelation) -> Result<&mut Turn, HarnessError> {
        self.active
            .as_mut()
            .filter(|active| &active.correlation == correlation)
            .ok_or_else(|| {
                HarnessError::Unavailable("Claude logical turn identity does not match".into())
            })
    }
}

fn emit(
    sink: &mpsc::Sender<CanonicalTurnEvent>,
    correlation: &TurnCorrelation,
    kind: TurnEventKind,
) -> Result<(), HarnessError> {
    sink.try_send(CanonicalTurnEvent {
        correlation: correlation.clone(),
        kind,
    })
    .map_err(|_| HarnessError::Process("Claude event stream capacity reached or closed".into()))
}
