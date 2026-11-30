//! Native Codex app-server multiplexing over bounded JSON-line stdio.
//!
//! Use Codex CLI 0.172.0 or a later 0.x release. Each canonical `CODEX_HOME`
//! owns one app-server process, and each adapter owns one provider thread.
//! File credentials stay in that profile. An explicit API key is loaded into
//! the process's ephemeral auth store.
//!
//! Local MCP registrations are scoped to the provider thread. Approval and
//! question resolutions accept an `approved` boolean and a text `answer` for
//! questions. Use a JSON object keyed by question ID for multiple answers.

mod protocol;
mod server;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use octoii_harness_core::process::ChildEnvironment;
use octoii_harness_core::{
    AccountStatus, CanonicalTurnEvent, ContinuationOperation, Control, ControlRequest,
    EnvSanitizer, HarnessAdapter, HarnessCapabilities, HarnessConfiguration, HarnessControl,
    HarnessError, InteractionResolution, McpStdio, NativeInteraction, OpenSession, ProfileBinding,
    SessionContinuation, StartTurn, TurnCorrelation, TurnEventKind,
};
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc};

use self::protocol::{NativeRequest, field};
use self::server::Server;

pub struct CodexAdapter {
    executable: PathBuf,
    profile: PathBuf,
    environment: ChildEnvironment,
    capabilities: HarnessCapabilities,
    session: Mutex<Option<Arc<Session>>>,
}

struct Session {
    handle: String,
    server: Arc<Server>,
    events: Mutex<mpsc::Receiver<Value>>,
    active: Mutex<Option<ActiveTurn>>,
}

struct ActiveTurn {
    correlation: TurnCorrelation,
    provider_id: String,
    pending: HashMap<String, NativeRequest>,
}

impl CodexAdapter {
    pub fn new(
        executable: impl Into<PathBuf>,
        profile_dir: &Path,
        account: AccountStatus,
        allowed_environment: ChildEnvironment,
    ) -> Result<Self, HarnessError> {
        let environment = environment(profile_dir, account, allowed_environment)?;
        let profile = PathBuf::from(&environment[std::ffi::OsStr::new("CODEX_HOME")]);
        Ok(Self {
            executable: executable.into(),
            profile,
            environment,
            capabilities: HarnessCapabilities {
                permission_modes: ["read-only".into(), "workspace-write".into()].into(),
                controls: [
                    HarnessControl::Steer,
                    HarnessControl::Interrupt,
                    HarnessControl::Stop,
                ]
                .into(),
                continuation: [
                    ContinuationOperation::Resume,
                    ContinuationOperation::SwitchModel,
                    ContinuationOperation::SwitchPermissionMode,
                ]
                .into(),
                interactions: [
                    NativeInteraction::Question,
                    NativeInteraction::Approval,
                    NativeInteraction::StepList,
                    NativeInteraction::Exploration,
                ]
                .into(),
            },
            session: Mutex::new(None),
        })
    }

    async fn session(&self) -> Result<Arc<Session>, HarnessError> {
        self.session
            .lock()
            .await
            .clone()
            .ok_or_else(|| HarnessError::Unavailable("no Codex provider thread is open".into()))
    }
}

/// Verify the installed app-server handshake on an isolated throwaway profile.
pub async fn probe(executable: &Path, profile_dir: &Path) -> Result<(), HarnessError> {
    let environment = environment(profile_dir, AccountStatus::Ready, ChildEnvironment::new())?;
    let profile = PathBuf::from(&environment[std::ffi::OsStr::new("CODEX_HOME")]);
    server::probe(executable, &profile, &environment).await
}

fn environment(
    profile: &Path,
    account: AccountStatus,
    allowed: ChildEnvironment,
) -> Result<ChildEnvironment, HarnessError> {
    EnvSanitizer::new(ProfileBinding::Codex).sanitize(
        profile,
        account,
        std::env::vars_os(),
        allowed,
    )
}

#[async_trait(?Send)]
impl HarnessAdapter for CodexAdapter {
    fn capabilities(&self) -> &HarnessCapabilities {
        &self.capabilities
    }

    async fn open_session(&self, request: OpenSession) -> Result<String, HarnessError> {
        let mut current = self.session.lock().await;
        if current.is_some() {
            return Err(HarnessError::Unavailable(
                "Codex provider thread is already open".into(),
            ));
        }

        let mode = request.permission_mode.as_deref().unwrap_or("read-only");
        self.capabilities.require_permission_mode(mode)?;
        let cwd = request
            .cwd
            .canonicalize()
            .map_err(|_| HarnessError::Unavailable("Codex workspace is inaccessible".into()))?;
        if !cwd.is_dir() {
            return Err(HarnessError::Unavailable(
                "Codex workspace is not a directory".into(),
            ));
        }
        let server = Server::connect(&self.executable, &self.profile, &self.environment).await?;
        server.verify_account().await?;
        let config = thread_config(&server, &cwd, &request.mcp_servers).await?;
        let mut params = json!({
            "config":config, "sandbox": mode, "approvalPolicy":"on-request", "approvalsReviewer":"user",
            "model": request.model
        });
        let (result, events) = match request.continuation {
            SessionContinuation::Create => {
                params["cwd"] = json!(cwd);
                params["allowProviderModelFallback"] = json!(false);
                let result = server.call("thread/start", params).await?;
                let handle = field(&result["thread"], "id")?;
                let events = server.bind(handle.to_owned()).await?;
                (result, events)
            }
            SessionContinuation::Resume { provider_handle } => {
                let events = server.bind(provider_handle.clone()).await?;
                let thread = server
                    .call(
                        "thread/read",
                        json!({"threadId":provider_handle,"includeTurns":false}),
                    )
                    .await?;
                verify_thread(&thread, &cwd, Some(&provider_handle))?;
                params["threadId"] = json!(provider_handle);
                params["excludeTurns"] = json!(true);
                let resumed = server.call("thread/resume", params).await?;
                verify_thread(&resumed, &cwd, Some(&provider_handle))?;
                (resumed, events)
            }
        };
        verify_thread(&result, &cwd, None)?;
        let handle = field(&result["thread"], "id")?.to_owned();
        verify_mcp(&server, &handle, &request.mcp_servers).await?;
        *current = Some(Arc::new(Session {
            handle: handle.clone(),
            server,
            events: Mutex::new(events),
            active: Mutex::new(None),
        }));
        Ok(handle)
    }

    async fn start_turn(&self, request: StartTurn) -> Result<(), HarnessError> {
        let session = self.session().await?;
        session.check_handle(&request.correlation.provider_handle)?;
        let mut active = session.active.lock().await;
        if active.is_some() {
            return Err(HarnessError::Unavailable(
                "Codex provider thread has a pending turn".into(),
            ));
        }
        let result = session
            .server
            .call(
                "turn/start",
                json!({"threadId":session.handle,"input":protocol::text_input(&request.prompt),
                   "clientUserMessageId":request.correlation.logical_turn_id}),
            )
            .await
            .map_err(ambiguous_delivery)?;
        let provider_id = field(&result["turn"], "id").map_err(|_| {
            HarnessError::Unknown("Codex turn ID is missing after submission".into())
        })?;
        *active = Some(ActiveTurn {
            correlation: request.correlation,
            provider_id: provider_id.into(),
            pending: HashMap::new(),
        });
        Ok(())
    }

    async fn next_event(&self) -> Result<Option<CanonicalTurnEvent>, HarnessError> {
        let session = match self.session.lock().await.clone() {
            Some(session) => session,
            None => return Ok(None),
        };
        let mut events = session.events.lock().await;
        while let Some(frame) = events.recv().await {
            match session.translate(frame).await {
                Ok(Some(event)) => return Ok(Some(event)),
                Ok(None) => {}
                Err(error) => {
                    let Some(active) = session.active.lock().await.take() else {
                        return Err(error);
                    };
                    let _ = session.interrupt(&active.provider_id).await;
                    let _ = session.server.unbind(session.handle.clone()).await;
                    return Ok(Some(unknown_turn(active)));
                }
            }
        }
        Ok(session.active.lock().await.take().map(unknown_turn))
    }

    async fn control(&self, request: ControlRequest) -> Result<(), HarnessError> {
        if !self
            .capabilities
            .controls
            .contains(&request.control.capability())
        {
            return Err(HarnessError::Unsupported("Codex control".into()));
        }
        let session = self.session().await?;
        session.check_handle(&request.correlation.provider_handle)?;
        let active = session.active.lock().await;
        if matches!(request.control, Control::Stop) {
            if let Some(active) = active.as_ref() {
                active.require_correlation(&request.correlation)?;
                session.interrupt(&active.provider_id).await?;
            }
            session
                .server
                .call("thread/unsubscribe", json!({"threadId":session.handle}))
                .await?;
            session.server.unbind(session.handle.clone()).await?;
            self.session.lock().await.take();
            return Ok(());
        }

        let active = require_active(&active, &request.correlation)?;
        match request.control {
            Control::Steer { prompt } => {
                session
                    .server
                    .call(
                        "turn/steer",
                        json!({
                            "threadId":session.handle, "expectedTurnId":active.provider_id,
                            "input":protocol::text_input(&prompt),
                        }),
                    )
                    .await
                    .map_err(ambiguous_delivery)?;
            }
            Control::Interrupt => session.interrupt(&active.provider_id).await?,
            Control::Wake | Control::Stop => unreachable!("control validated"),
        }
        Ok(())
    }

    async fn resolve_interaction(
        &self,
        resolution: InteractionResolution,
    ) -> Result<(), HarnessError> {
        let session = self.session().await?;
        let mut active = session.active.lock().await;
        let turn = active.as_mut().ok_or_else(no_active_turn)?;
        turn.require_correlation(&resolution.correlation)?;
        let request = turn.pending.get(&resolution.request_id).ok_or_else(|| {
            HarnessError::Unavailable("Codex request is not pending for this turn".into())
        })?;
        let response = request.response(resolution.response)?;
        turn.pending.remove(&resolution.request_id);
        session
            .server
            .write(response)
            .await
            .map_err(ambiguous_delivery)
    }

    async fn switch_session(
        &self,
        provider_handle: &str,
        configuration: HarnessConfiguration,
    ) -> Result<(), HarnessError> {
        let session = self.session().await?;
        session.check_handle(provider_handle)?;
        let mut params = json!({"threadId":session.handle});
        if let Some(mode) = configuration.permission_mode {
            self.capabilities.require_permission_mode(&mode)?;
            params["sandboxPolicy"] = protocol::sandbox_policy(&mode)?;
        }
        if let Some(model) = configuration.model {
            params["model"] = json!(model);
        }
        let active = session.active.lock().await;
        if active.is_some() {
            return Err(HarnessError::Unavailable(
                "Codex configuration changes require an idle turn".into(),
            ));
        }
        session
            .server
            .call("thread/settings/update", params)
            .await
            .map_err(ambiguous_delivery)?;
        Ok(())
    }
}

impl Session {
    fn check_handle(&self, handle: &str) -> Result<(), HarnessError> {
        if handle != self.handle {
            return Err(HarnessError::Unavailable(
                "Codex provider handle does not match the open thread".into(),
            ));
        }
        Ok(())
    }

    async fn interrupt(&self, provider_id: &str) -> Result<(), HarnessError> {
        self.server
            .call(
                "turn/interrupt",
                json!({"threadId":self.handle,"turnId":provider_id}),
            )
            .await
            .map_err(ambiguous_delivery)?;
        Ok(())
    }

    async fn translate(&self, frame: Value) -> Result<Option<CanonicalTurnEvent>, HarnessError> {
        let method = field(&frame, "method")?;
        let params = &frame["params"];
        let provider_id = params
            .get("turnId")
            .and_then(Value::as_str)
            .or_else(|| params.pointer("/turn/id").and_then(Value::as_str));
        let mut active = self.active.lock().await;
        let Some(turn) = active.as_mut() else {
            if let Some(id) = frame.get("id") {
                self.server.write(server::request_error(id.clone())).await?;
            }
            return Ok(None);
        };
        if method == "serverRequest/resolved" {
            turn.pending.remove(&params["requestId"].to_string());
            return Ok(None);
        }
        if provider_id != Some(&turn.provider_id) {
            if let Some(id) = frame.get("id") {
                self.server.write(server::request_error(id.clone())).await?;
            }
            return Ok(None);
        }

        let kind = if let Some(id) = frame.get("id") {
            let Some(request) = NativeRequest::from_method(method, id.clone(), params)? else {
                self.server.write(server::request_error(id.clone())).await?;
                return Ok(None);
            };
            let request_id = id.to_string();
            if turn.pending.contains_key(&request_id) {
                return Err(HarnessError::Protocol(
                    "duplicate Codex provider request".into(),
                ));
            }
            if turn.pending.len() >= 32 {
                self.server.write(server::request_error(id.clone())).await?;
                return Err(HarnessError::Process(
                    "Codex interaction capacity reached".into(),
                ));
            }
            let event = request.event(request_id.clone(), params.clone());
            turn.pending.insert(request_id, request);
            Some(event)
        } else {
            protocol::notification(method, params)?
        };

        let event = kind.map(|kind| CanonicalTurnEvent {
            correlation: turn.correlation.clone(),
            kind,
        });
        if method == "turn/completed" {
            active.take();
        }
        Ok(event)
    }
}

impl ActiveTurn {
    fn require_correlation(&self, correlation: &TurnCorrelation) -> Result<(), HarnessError> {
        if &self.correlation != correlation {
            return Err(HarnessError::Unavailable(
                "Codex logical turn identity does not match".into(),
            ));
        }
        Ok(())
    }
}

fn require_active<'a>(
    active: &'a Option<ActiveTurn>,
    correlation: &TurnCorrelation,
) -> Result<&'a ActiveTurn, HarnessError> {
    let active = active.as_ref().ok_or_else(no_active_turn)?;
    active.require_correlation(correlation)?;
    Ok(active)
}

fn unknown_turn(active: ActiveTurn) -> CanonicalTurnEvent {
    CanonicalTurnEvent {
        correlation: active.correlation,
        kind: TurnEventKind::Unknown {
            message: "Codex event stream ended before the turn completed".into(),
        },
    }
}

fn no_active_turn() -> HarnessError {
    HarnessError::Unavailable("no active Codex logical turn".into())
}

fn ambiguous_delivery(error: HarnessError) -> HarnessError {
    match error {
        HarnessError::Process(_) => HarnessError::Unknown(error.to_string()),
        _ => error,
    }
}

fn verify_thread(result: &Value, cwd: &Path, requested: Option<&str>) -> Result<(), HarnessError> {
    let thread = &result["thread"];
    let actual = field(thread, "id")?;
    if requested.is_some_and(|requested| requested != actual) {
        return Err(HarnessError::Protocol(
            "Codex resume returned a different provider thread".into(),
        ));
    }
    let provider_cwd = Path::new(field(thread, "cwd")?)
        .canonicalize()
        .map_err(|_| {
            HarnessError::Unavailable("Codex continuation workspace is inaccessible".into())
        })?;
    if provider_cwd != cwd {
        return Err(HarnessError::Unavailable(
            "Codex continuation belongs to another workspace".into(),
        ));
    }
    if thread.pointer("/status/type").and_then(Value::as_str) == Some("active") {
        return Err(HarnessError::Unavailable(
            "Codex provider thread already has an active turn".into(),
        ));
    }
    Ok(())
}

async fn thread_config(
    server: &Server,
    cwd: &Path,
    mcp_servers: &[McpStdio],
) -> Result<Value, HarnessError> {
    let base = server
        .call("config/read", json!({"cwd":cwd,"includeLayers":false}))
        .await?;
    let config = base["config"].as_object().ok_or_else(|| {
        HarnessError::Protocol("Codex did not return its effective thread configuration".into())
    })?;
    let mut mcp = disabled_entries(config.get("mcp_servers"))?;
    for entry in mcp_servers {
        if !entry.command.is_absolute() || entry.name.is_empty() || mcp.contains_key(&entry.name) {
            return Err(HarnessError::Protocol(
                "Codex MCP requires an unused name and absolute executable".into(),
            ));
        }
        mcp.insert(
            entry.name.clone(),
            json!({
                "command":entry.command, "args":entry.args, "env":entry.environment,
                "enabled":true, "required":true,
            }),
        );
    }
    let mut plugins = disabled_entries(config.get("plugins"))?;
    plugins.insert("_default".into(), json!({"enabled":false}));
    Ok(json!({
        "mcp_servers":mcp,
        "plugins":plugins,
        "features":{"apps":false}
    }))
}

fn disabled_entries(
    config: Option<&Value>,
) -> Result<serde_json::Map<String, Value>, HarnessError> {
    match config {
        None | Some(Value::Null) => Ok(serde_json::Map::new()),
        Some(Value::Object(config)) => Ok(config
            .keys()
            .map(|name| (name.clone(), json!({"enabled":false})))
            .collect()),
        Some(_) => Err(HarnessError::Protocol(
            "Codex returned an invalid thread configuration table".into(),
        )),
    }
}

async fn verify_mcp(
    server: &Server,
    handle: &str,
    expected: &[McpStdio],
) -> Result<(), HarnessError> {
    let catalog = server
        .call(
            "mcpServerStatus/list",
            json!({
                "threadId":handle, "detail":"toolsAndAuthOnly", "limit":100,
            }),
        )
        .await?;
    let entries = catalog["data"]
        .as_array()
        .ok_or_else(|| HarnessError::Protocol("Codex returned an invalid MCP catalog".into()))?;
    let mut connected = std::collections::BTreeSet::new();
    for entry in entries {
        if entry["runtimeStatus"] == "disabled" {
            continue;
        }
        let name = field(entry, "name")?;
        if entry["runtimeStatus"] != "connected" || !connected.insert(name) {
            return Err(HarnessError::Unavailable(
                "Codex returned an unavailable or duplicate MCP entry".into(),
            ));
        }
    }
    let expected = expected.iter().map(|server| server.name.as_str()).collect();
    if !catalog["nextCursor"].is_null() || connected != expected {
        return Err(HarnessError::Unavailable(
            "Codex effective MCP connections do not match the authorized session".into(),
        ));
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::time::Duration;

    use tempfile::tempdir;
    use tokio::time::timeout;

    use super::*;

    async fn event(adapter: &CodexAdapter) -> CanonicalTurnEvent {
        timeout(Duration::from_secs(5), adapter.next_event())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn multiplexes_only_the_matching_thread_and_turn_on_one_profile() {
        let directory = tempdir().unwrap();
        let profile = directory.path().join("profile");
        fs::create_dir(&profile).unwrap();
        let executable = directory.path().join("app-server");
        fs::write(&executable, include_str!("../tests/fixtures/app_server.py")).unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();

        let first = CodexAdapter::new(
            &executable,
            &profile,
            AccountStatus::Ready,
            ChildEnvironment::new(),
        )
        .unwrap();
        let second = CodexAdapter::new(
            &executable,
            &profile,
            AccountStatus::Ready,
            ChildEnvironment::new(),
        )
        .unwrap();
        let mut request = OpenSession {
            cwd: directory.path().to_owned(),
            continuation: SessionContinuation::Create,
            model: None,
            permission_mode: None,
            mcp_servers: vec![McpStdio {
                name: "octoii".into(),
                command: "/bin/false".into(),
                args: vec![],
                environment: [("MCP_TOKEN".into(), "synthetic-secret".into())].into(),
            }],
        };
        let one = first.open_session(request.clone()).await.unwrap();
        request.mcp_servers.clear();
        let two = second.open_session(request).await.unwrap();
        assert_ne!(one, two);
        assert_eq!(
            fs::read_to_string(profile.join("starts")).unwrap(),
            "started\n"
        );
        assert!(matches!(
            probe(&executable, &profile).await,
            Err(HarnessError::Unavailable(_))
        ));

        let first_turn = TurnCorrelation {
            provider_handle: one,
            logical_turn_id: "logical-one".into(),
        };
        let second_turn = TurnCorrelation {
            provider_handle: two,
            logical_turn_id: "logical-two".into(),
        };
        first
            .start_turn(StartTurn {
                correlation: first_turn.clone(),
                prompt: "ask".into(),
            })
            .await
            .unwrap();
        second
            .start_turn(StartTurn {
                correlation: second_turn.clone(),
                prompt: "other".into(),
            })
            .await
            .unwrap();
        assert_eq!(
            event(&second).await,
            CanonicalTurnEvent {
                correlation: second_turn.clone(),
                kind: TurnEventKind::TextDelta {
                    text: "other".into()
                },
            }
        );
        assert_eq!(
            event(&first).await,
            CanonicalTurnEvent {
                correlation: first_turn.clone(),
                kind: TurnEventKind::TextDelta { text: "ask".into() },
            }
        );
        let TurnEventKind::Approval { request_id, .. } = event(&first).await.kind else {
            panic!("expected Codex approval");
        };
        let mut resolution = InteractionResolution {
            correlation: second_turn.clone(),
            request_id,
            response: json!({"approved":true}),
        };
        assert!(matches!(
            first.resolve_interaction(resolution.clone()).await,
            Err(HarnessError::Unavailable(_))
        ));
        resolution.correlation = first_turn;
        first.resolve_interaction(resolution).await.unwrap();
        assert_eq!(event(&first).await.kind, TurnEventKind::Completed);

        second
            .control(ControlRequest {
                correlation: second_turn.clone(),
                control: Control::Steer {
                    prompt: "steer".into(),
                },
            })
            .await
            .unwrap();
        second
            .control(ControlRequest {
                correlation: second_turn.clone(),
                control: Control::Interrupt,
            })
            .await
            .unwrap();
        assert_eq!(event(&second).await.kind, TurnEventKind::Cancelled);
        second
            .control(ControlRequest {
                correlation: second_turn,
                control: Control::Stop,
            })
            .await
            .unwrap();
        assert!(second.next_event().await.unwrap().is_none());
    }

    #[tokio::test]
    #[ignore = "requires an installed Codex CLI; uses an isolated profile with no login"]
    async fn installed_cli_handshake() {
        let profile = tempdir().unwrap();
        let executable = std::env::var_os("OCTOII_TEST_CODEX").unwrap_or_else(|| "codex".into());
        probe(Path::new(&executable), profile.path()).await.unwrap();
        let adapter = CodexAdapter::new(
            executable,
            profile.path(),
            AccountStatus::Ready,
            ChildEnvironment::new(),
        )
        .unwrap();
        let request = OpenSession {
            cwd: profile.path().to_owned(),
            continuation: SessionContinuation::Create,
            model: None,
            permission_mode: None,
            mcp_servers: vec![],
        };
        // Release the probe's profile lock before trying the execution entry point.
        assert!(matches!(
            adapter.open_session(request).await,
            Err(HarnessError::Unavailable(_))
        ));
    }
}
