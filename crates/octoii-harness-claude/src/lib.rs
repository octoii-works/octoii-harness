//! Native Claude Code driver for its bidirectional stream-json protocol.
//!
//! Use Claude Code 2.1.332 or a later 2.x release. The adapter keeps the host
//! `HOME` and binds Claude configuration to the selected `CLAUDE_CONFIG_DIR`.
//! Each provider session has its own process. Approved local MCP registrations
//! travel over stream-json to that process and stay off the command line.
//!
//! Approval and question resolutions accept an `approved` boolean and a text
//! `answer` for questions. Use a JSON object keyed by question text for
//! multiple questions.

mod protocol;
mod session;

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use octoii_harness_core::process::{ChildEnvironment, probe_text};
use octoii_harness_core::{
    AccountStatus, CanonicalTurnEvent, ContinuationOperation, Control, ControlRequest,
    EnvSanitizer, HarnessAdapter, HarnessCapabilities, HarnessConfiguration, HarnessControl,
    HarnessError, InteractionResolution, NativeInteraction, OpenSession, ProfileBinding,
    SessionContinuation, StartTurn,
};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

use self::session::Session;

pub struct ClaudeAdapter {
    executable: PathBuf,
    environment: ChildEnvironment,
    capabilities: HarnessCapabilities,
    session: Mutex<Option<Arc<Session>>>,
}

impl ClaudeAdapter {
    pub fn new(
        executable: impl Into<PathBuf>,
        profile_dir: &Path,
        account: AccountStatus,
        allowed_environment: ChildEnvironment,
    ) -> Result<Self, HarnessError> {
        Ok(Self {
            executable: executable.into(),
            environment: environment(profile_dir, account, allowed_environment)?,
            capabilities: HarnessCapabilities {
                permission_modes: ["default".into(), "plan".into()].into(),
                controls: [HarnessControl::Interrupt, HarnessControl::Stop].into(),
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
            .ok_or_else(|| HarnessError::Unavailable("no Claude session is open".into()))
    }
}

/// Check the version and initialize an isolated stream-json connection without logging in.
pub async fn probe(executable: &Path, profile_dir: &Path) -> Result<String, HarnessError> {
    let environment = environment(profile_dir, AccountStatus::Ready, ChildEnvironment::new())?;
    let version = probe_text(executable, &[OsStr::new("--version")], &environment).await?;
    protocol::check_version(version.split_whitespace().next().unwrap_or_default())?;
    let handle = Uuid::new_v4().to_string();
    let (mut process, _) = session::launch(
        executable,
        &environment,
        profile_dir,
        session::Launch::Create(&handle),
        None,
        "default",
    )
    .await?;
    process.stop().await?;
    Ok(version.trim().to_owned())
}

fn environment(
    profile_dir: &Path,
    account: AccountStatus,
    allowed: ChildEnvironment,
) -> Result<ChildEnvironment, HarnessError> {
    EnvSanitizer::new(ProfileBinding::Claude).sanitize(
        profile_dir,
        account,
        std::env::vars_os(),
        allowed,
    )
}

#[async_trait(?Send)]
impl HarnessAdapter for ClaudeAdapter {
    fn capabilities(&self) -> &HarnessCapabilities {
        &self.capabilities
    }

    async fn open_session(&self, request: OpenSession) -> Result<String, HarnessError> {
        let mut current = self.session.lock().await;
        if current.is_some() {
            return Err(HarnessError::Unavailable(
                "Claude session is already open".into(),
            ));
        }
        let mode = request.permission_mode.as_deref().unwrap_or("default");
        self.capabilities.require_permission_mode(mode)?;
        let cwd = request
            .cwd
            .canonicalize()
            .map_err(|_| HarnessError::Unavailable("Claude workspace is inaccessible".into()))?;
        if !cwd.is_dir() {
            return Err(HarnessError::Unavailable(
                "Claude workspace is not a directory".into(),
            ));
        }
        let (handle, resume) = match request.continuation {
            SessionContinuation::Create => (Uuid::new_v4().to_string(), false),
            SessionContinuation::Resume { provider_handle } => {
                let handle = Uuid::parse_str(&provider_handle).map_err(|_| {
                    HarnessError::Unavailable("Claude continuation ID is not a session UUID".into())
                })?;
                if handle.to_string() != provider_handle {
                    return Err(HarnessError::Unavailable(
                        "Claude continuation ID is not canonical".into(),
                    ));
                }
                (provider_handle, true)
            }
        };
        let launch = if resume {
            session::Launch::Resume(&handle)
        } else {
            session::Launch::Create(&handle)
        };
        let (mut process, initialization) = session::launch(
            &self.executable,
            &self.environment,
            &cwd,
            launch,
            request.model.as_deref(),
            mode,
        )
        .await?;
        protocol::verify_account(&initialization)?;
        session::configure_mcp(&mut process, &handle, &request.mcp_servers).await?;
        *current = Some(Arc::new(Session::new(handle.clone(), process)));
        Ok(handle)
    }

    async fn start_turn(&self, request: StartTurn) -> Result<(), HarnessError> {
        self.session().await?.start_turn(request).await
    }

    async fn next_event(&self) -> Result<Option<CanonicalTurnEvent>, HarnessError> {
        let session = self.session.lock().await.clone();
        match session {
            Some(session) => Ok(session.next_event().await),
            None => Ok(None),
        }
    }

    async fn control(&self, request: ControlRequest) -> Result<(), HarnessError> {
        if !self
            .capabilities
            .controls
            .contains(&request.control.capability())
        {
            return Err(HarnessError::Unsupported("Claude control".into()));
        }
        let session = self.session().await?;
        match request.control {
            Control::Interrupt => session.interrupt(request.correlation).await,
            Control::Stop => {
                session.stop(request.correlation).await?;
                self.session.lock().await.take();
                Ok(())
            }
            Control::Steer { .. } | Control::Wake => unreachable!("control validated"),
        }
    }

    async fn resolve_interaction(
        &self,
        resolution: InteractionResolution,
    ) -> Result<(), HarnessError> {
        self.session().await?.resolve(resolution).await
    }

    async fn switch_session(
        &self,
        provider_handle: &str,
        configuration: HarnessConfiguration,
    ) -> Result<(), HarnessError> {
        let session = self.session().await?;
        session.require_handle(provider_handle)?;
        if let Some(mode) = &configuration.permission_mode {
            self.capabilities.require_permission_mode(mode)?;
        }

        let model_applied = if let Some(model) = configuration.model {
            session
                .switch(json!({"subtype":"set_model","model":model}))
                .await?;
            true
        } else {
            false
        };
        if let Some(mode) = configuration.permission_mode {
            let response = session
                .switch(json!({"subtype":"set_permission_mode","mode":mode}))
                .await;
            if model_applied && response.is_err() {
                return Err(HarnessError::Unknown(
                    "Claude model changed before permission-mode change failed".into(),
                ));
            }
            let result = response?;
            if result
                .get("current_permission_mode")
                .and_then(Value::as_str)
                .is_some_and(|actual| actual != mode)
            {
                return Err(HarnessError::Unknown(
                    "Claude did not report the requested permission mode".into(),
                ));
            }
        }
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::time::Duration;

    use octoii_harness_core::{McpStdio, TurnCorrelation, TurnEventKind};
    use tempfile::tempdir;
    use tokio::time::timeout;

    use super::*;

    async fn event(adapter: &ClaudeAdapter) -> CanonicalTurnEvent {
        timeout(Duration::from_secs(5), adapter.next_event())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn correlates_questions_and_resumes_the_same_session() {
        let directory = tempdir().unwrap();
        let profile = directory.path().join("profile");
        fs::create_dir(&profile).unwrap();
        let executable = directory.path().join("claude");
        fs::write(
            &executable,
            include_str!("../tests/fixtures/stream_json.py"),
        )
        .unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();

        let adapter = ClaudeAdapter::new(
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
        let handle = adapter.open_session(request.clone()).await.unwrap();
        assert_eq!(fs::read_dir(&profile).unwrap().count(), 0);
        let turn = TurnCorrelation {
            provider_handle: handle.clone(),
            logical_turn_id: "logical-1".into(),
        };
        adapter
            .start_turn(StartTurn {
                correlation: turn.clone(),
                prompt: "ask".into(),
            })
            .await
            .unwrap();
        assert_eq!(
            event(&adapter).await,
            CanonicalTurnEvent {
                correlation: turn.clone(),
                kind: TurnEventKind::TextDelta { text: "ask".into() },
            }
        );
        let TurnEventKind::Question { request_id, .. } = event(&adapter).await.kind else {
            panic!("expected Claude question");
        };
        let mut resolution = InteractionResolution {
            correlation: TurnCorrelation {
                logical_turn_id: "wrong-turn".into(),
                ..turn.clone()
            },
            request_id,
            response: json!({"approved":true,"answer":"yes"}),
        };
        assert!(matches!(
            adapter.resolve_interaction(resolution.clone()).await,
            Err(HarnessError::Unavailable(_))
        ));
        resolution.correlation = turn.clone();
        adapter.resolve_interaction(resolution).await.unwrap();
        assert_eq!(event(&adapter).await.kind, TurnEventKind::Completed);
        adapter
            .control(ControlRequest {
                correlation: turn,
                control: Control::Stop,
            })
            .await
            .unwrap();

        request.continuation = SessionContinuation::Resume {
            provider_handle: handle.clone(),
        };
        assert_eq!(adapter.open_session(request).await.unwrap(), handle);
        let resumed = TurnCorrelation {
            provider_handle: handle,
            logical_turn_id: "logical-2".into(),
        };
        adapter
            .start_turn(StartTurn {
                correlation: resumed.clone(),
                prompt: "drop stream".into(),
            })
            .await
            .unwrap();
        let ended = event(&adapter).await;
        assert_eq!(ended.correlation, resumed);
        assert!(matches!(ended.kind, TurnEventKind::Unknown { .. }));
        assert!(adapter.next_event().await.unwrap().is_none());
    }

    #[tokio::test]
    #[ignore = "requires an installed Claude CLI; uses an isolated profile with no login"]
    async fn installed_cli_handshake() {
        let profile = tempdir().unwrap();
        let executable = std::env::var_os("OCTOII_TEST_CLAUDE").unwrap_or_else(|| "claude".into());
        let version = probe(Path::new(&executable), profile.path()).await.unwrap();
        assert!(version.contains("(Claude Code)"));
        let adapter = ClaudeAdapter::new(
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
        assert!(matches!(
            adapter.open_session(request).await,
            Err(HarnessError::Unavailable(_))
        ));
    }
}
