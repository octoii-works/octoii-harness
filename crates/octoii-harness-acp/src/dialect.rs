use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

use agent_client_protocol::{schema::ProtocolVersion, v1::schema::InitializeResponse};
use octoii_harness_core::{
    AccountStatus, ContinuationOperation, EnvSanitizer, HarnessCapabilities, HarnessControl,
    HarnessError, NativeInteraction, ProfileBinding,
};
use semver::{Version, VersionReq};
use tokio::process::Command;

const CONTROLS: [HarnessControl; 2] = [HarnessControl::Interrupt, HarnessControl::Stop];
const INTERACTIONS: [NativeInteraction; 2] =
    [NativeInteraction::Approval, NativeInteraction::StepList];

/// ACP v1 launch and account policy for the supported coding agents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcpProvider {
    Antigravity,
    OpenCode,
    Copilot,
    Cursor,
    Gemini,
    Goose,
    Hermes,
    Kimi,
    Kiro,
}

impl AcpProvider {
    pub const ALL: [Self; 9] = [
        Self::Antigravity,
        Self::OpenCode,
        Self::Copilot,
        Self::Cursor,
        Self::Gemini,
        Self::Goose,
        Self::Hermes,
        Self::Kimi,
        Self::Kiro,
    ];

    pub fn dialect(self) -> AcpDialect {
        let (id, executable, args, profile, profile_keys, modes): (
            _,
            _,
            &[&str],
            _,
            &'static [&'static str],
            &[&str],
        ) = match self {
            Self::Antigravity => (
                "agy",
                "agy",
                &["acp", "--disable-telemetry"],
                ProfileBinding::Antigravity,
                &[],
                &["default", "accept-edits", "auto", "plan"],
            ),
            Self::OpenCode => (
                "opencode",
                "opencode",
                &["acp"],
                ProfileBinding::OpenCode,
                &[],
                &["build", "plan"],
            ),
            Self::Copilot => (
                "copilot",
                "copilot",
                &["--acp", "--stdio"],
                ProfileBinding::Home,
                &["COPILOT_HOME"],
                &[],
            ),
            Self::Cursor => (
                "cursor",
                "agent",
                &["acp"],
                ProfileBinding::Home,
                &["CURSOR_CONFIG_DIR"],
                &["agent", "plan", "ask"],
            ),
            Self::Gemini => (
                "gemini",
                "gemini",
                &["--acp"],
                ProfileBinding::Gemini,
                &["GEMINI_CLI_HOME"],
                &["default", "auto_edit", "plan"],
            ),
            Self::Goose => (
                "goose",
                "goose",
                &["acp"],
                ProfileBinding::Home,
                &["GOOSE_PATH_ROOT"],
                &["approve", "smart_approve", "chat"],
            ),
            Self::Hermes => (
                "hermes",
                "hermes",
                &["acp"],
                ProfileBinding::Home,
                &["HERMES_HOME"],
                &[],
            ),
            Self::Kimi => (
                "kimi",
                "kimi",
                &["acp"],
                ProfileBinding::Home,
                &["KIMI_HOME", "KIMI_CODE_HOME", "KIMI_SHARE_DIR"],
                &[],
            ),
            Self::Kiro => ("kiro", "kiro-cli", &["acp"], ProfileBinding::Home, &[], &[]),
        };
        let mut declared = HarnessCapabilities {
            controls: BTreeSet::from(CONTROLS),
            continuation: BTreeSet::from([
                ContinuationOperation::Resume,
                ContinuationOperation::SwitchModel,
            ]),
            interactions: BTreeSet::from(INTERACTIONS),
            ..HarnessCapabilities::default()
        };
        if !modes.is_empty() {
            declared
                .continuation
                .insert(ContinuationOperation::SwitchPermissionMode);
            declared
                .permission_modes
                .extend(modes.iter().map(ToString::to_string));
        }
        let (expected_agent_name, versions) = if self == Self::Antigravity {
            (
                Some("Antigravity ACP Server"),
                Some(VersionReq::parse(">=1.5.1").expect("valid AGY version requirement")),
            )
        } else {
            (None, None)
        };
        let credentials = match self {
            Self::Copilot => CredentialBinding::Environment(&[
                "COPILOT_GITHUB_TOKEN",
                "GH_TOKEN",
                "GITHUB_TOKEN",
            ]),
            Self::Cursor => {
                CredentialBinding::Environment(&["CURSOR_API_KEY", "CURSOR_AUTH_TOKEN"])
            }
            Self::Goose => CredentialBinding::DisableKeyring("GOOSE_DISABLE_KEYRING"),
            _ => CredentialBinding::Profile,
        };
        AcpDialect {
            id: id.to_owned(),
            executable: executable.into(),
            argv: args.iter().map(OsString::from).collect(),
            profile,
            profile_keys,
            credentials,
            expected_agent_name,
            versions,
            required_environment: BTreeSet::new(),
            declared,
        }
    }
}

/// Environment keys that select a Google account, authentication backend, or profile.
/// The inherited allowlist also excludes provider variables outside this audited set.
pub const GOOGLE_GEMINI_ENVIRONMENT: [&str; 19] = [
    "GEMINI_API_KEY",
    "GEMINI_CLI_HOME",
    "GEMINI_CLI_SYSTEM_DEFAULTS_PATH",
    "GEMINI_CLI_SYSTEM_SETTINGS_PATH",
    "GEMINI_HOME",
    "GEMINI_SANDBOX",
    "GOOGLE_API_KEY",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_CLOUD_LOCATION",
    "GOOGLE_CLOUD_PROJECT",
    "GOOGLE_CLOUD_QUOTA_PROJECT",
    "GOOGLE_CLOUD_PROJECT_ID",
    "GOOGLE_GENAI_API_VERSION",
    "GOOGLE_GENAI_USE_ENTERPRISE",
    "GOOGLE_GENAI_USE_GCA",
    "GOOGLE_GENAI_USE_VERTEXAI",
    "GOOGLE_GEMINI_BASE_URL",
    "GOOGLE_VERTEX_BASE_URL",
    "GOOGLE_OAUTH_ACCESS_TOKEN",
];

const GOOGLE_SDK_ENVIRONMENT: &[&str] = &[
    "AGY_ACP_CCPA_PROJECT",
    "AGY_ACP_ENABLE_OAUTH",
    "AGY_ACP_FORCE_FILE_STORAGE",
    "CLOUDSDK_CONFIG",
    "CLOUDSDK_CORE_PROJECT",
    "GCLOUD_PROJECT",
];

const XDG_PROFILE: &[&str] = &[
    "XDG_CACHE_HOME",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "GH_CONFIG_DIR",
    "CLOUDSDK_CONFIG",
];

#[derive(Clone, Copy)]
enum CredentialBinding {
    Profile,
    DisableKeyring(&'static str),
    Environment(&'static [&'static str]),
}

/// A declarative ACP executable, its profile binding, and its capability upper bound.
#[derive(Clone)]
pub struct AcpDialect {
    id: String,
    executable: PathBuf,
    argv: Vec<OsString>,
    profile: ProfileBinding,
    profile_keys: &'static [&'static str],
    credentials: CredentialBinding,
    expected_agent_name: Option<&'static str>,
    versions: Option<VersionReq>,
    required_environment: BTreeSet<String>,
    declared: HarnessCapabilities,
}

impl std::fmt::Debug for AcpDialect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AcpDialect")
            .field("id", &self.id)
            .field("executable", &self.executable)
            .field("argument_count", &self.argv.len())
            .finish_non_exhaustive()
    }
}

/// ACP stdio configuration for a local executable registered by the host.
pub struct CustomAcpDialect {
    pub id: String,
    pub executable: PathBuf,
    pub argv: Vec<OsString>,
    pub supported_versions: VersionReq,
    pub protocol_versions: Vec<u16>,
    pub required_environment: BTreeSet<String>,
    pub capabilities: HarnessCapabilities,
}

impl AcpDialect {
    pub fn custom(config: CustomAcpDialect) -> Result<Self, HarnessError> {
        if config.id.trim().is_empty() || config.executable.as_os_str().is_empty() {
            return Err(HarnessError::Unsupported(
                "ACP id and executable are required".into(),
            ));
        }
        if config.protocol_versions != [ProtocolVersion::V1.as_u16()] {
            return Err(HarnessError::Unsupported(
                "ACP plugins must declare protocol version 1".into(),
            ));
        }
        let mut implemented = config.capabilities;
        implemented
            .controls
            .retain(|control| CONTROLS.contains(control));
        implemented
            .interactions
            .retain(|interaction| INTERACTIONS.contains(interaction));
        Ok(Self {
            id: config.id,
            executable: config.executable,
            argv: config.argv,
            profile: ProfileBinding::Home,
            profile_keys: &[],
            credentials: CredentialBinding::Profile,
            expected_agent_name: None,
            versions: Some(config.supported_versions),
            required_environment: config.required_environment,
            declared: implemented,
        })
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn executable(&self) -> &Path {
        &self.executable
    }

    pub fn argv(&self) -> &[OsString] {
        &self.argv
    }

    pub fn declared_capabilities(&self) -> &HarnessCapabilities {
        &self.declared
    }

    /// Select the executable installed by the host while keeping the dialect's arguments and policy.
    pub fn with_executable(mut self, executable: impl Into<PathBuf>) -> Self {
        self.executable = executable.into();
        self
    }

    pub(crate) fn negotiate(
        &self,
        response: &InitializeResponse,
    ) -> Result<HarnessCapabilities, HarnessError> {
        if response.protocol_version != ProtocolVersion::V1 {
            return Err(HarnessError::Unsupported(format!(
                "{} returned unsupported ACP protocol version {}",
                self.id, response.protocol_version
            )));
        }
        let agent_info = response.agent_info.as_ref();
        if let Some(expected) = self.expected_agent_name
            && agent_info.is_none_or(|info| info.name != expected)
        {
            return Err(HarnessError::Unsupported(format!(
                "{} returned an unexpected ACP agent identity",
                self.id
            )));
        }
        if let Some(requirement) = &self.versions
            && agent_info
                .and_then(|info| Version::parse(&info.version).ok())
                .is_none_or(|version| !requirement.matches(&version))
        {
            return Err(HarnessError::Unsupported(format!(
                "{} requires an ACP agent version matching {requirement}",
                self.id
            )));
        }
        let mut capabilities = self.declared.clone();
        if !response.agent_capabilities.load_session {
            capabilities
                .continuation
                .remove(&ContinuationOperation::Resume);
        }
        Ok(capabilities)
    }

    pub(crate) fn command(
        &self,
        profile_dir: &Path,
        cwd: &Path,
        account: AccountStatus,
        allowed: BTreeMap<OsString, OsString>,
    ) -> Result<Command, HarnessError> {
        let environment = self.environment(profile_dir, account, std::env::vars_os(), allowed)?;
        let mut command = Command::new(&self.executable);
        command
            .args(&self.argv)
            .current_dir(cwd)
            .env_clear()
            .envs(&environment);
        if self.profile == ProfileBinding::Antigravity {
            // Current AGY releases use the flag for both credentials and ACP state.
            let home = environment.get(OsStr::new("GEMINI_HOME")).ok_or_else(|| {
                HarnessError::Unavailable("AGY profile binding is missing".into())
            })?;
            command.arg("--gemini-dir").arg(home);
        }
        Ok(command)
    }

    fn environment(
        &self,
        profile_dir: &Path,
        account: AccountStatus,
        inherited: impl IntoIterator<Item = (OsString, OsString)>,
        allowed: BTreeMap<OsString, OsString>,
    ) -> Result<BTreeMap<OsString, OsString>, HarnessError> {
        if let CredentialBinding::Environment(keys) = self.credentials
            && !keys.iter().any(|key| {
                allowed
                    .get(OsStr::new(key))
                    .is_some_and(|value| !value.is_empty())
            })
        {
            return Err(HarnessError::Unavailable(format!(
                "{} needs an explicit instance credential in {}",
                self.id,
                keys.join(", "),
            )));
        }
        for key in &self.required_environment {
            if allowed
                .get(OsStr::new(key))
                .is_none_or(|value| value.is_empty())
            {
                return Err(HarnessError::Unavailable(format!(
                    "ACP environment requires an explicit value for {key}"
                )));
            }
        }
        let mut environment = EnvSanitizer::new(self.profile)
            .with_removed_environment(&GOOGLE_GEMINI_ENVIRONMENT)
            .with_removed_environment(GOOGLE_SDK_ENVIRONMENT)
            .sanitize(profile_dir, account, inherited, allowed)?;
        let profile_dir = std::fs::canonicalize(profile_dir)
            .map_err(|_| HarnessError::Unavailable("ACP profile is inaccessible".into()))?;
        // Credential helpers and provider state also consult the platform home and XDG roots.
        let profile_keys = XDG_PROFILE
            .iter()
            .chain(self.profile_keys)
            .copied()
            .chain(["HOME", "USERPROFILE"]);
        for key in profile_keys {
            environment.retain(|name, _| !name.eq_ignore_ascii_case(key));
            environment.insert(OsString::from(key), profile_dir.as_os_str().to_owned());
        }
        if let CredentialBinding::DisableKeyring(key) = self.credentials {
            environment.insert(key.into(), "1".into());
        }
        Ok(environment)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::v1::schema::{AgentCapabilities, Implementation};

    #[test]
    fn built_in_dialects_require_v1_and_intersect_resume_with_load_session() {
        for provider in AcpProvider::ALL {
            let dialect = provider.dialect();
            let mut initialized = InitializeResponse::new(ProtocolVersion::V1);
            if provider == AcpProvider::Antigravity {
                initialized =
                    initialized.agent_info(Implementation::new("Antigravity ACP Server", "1.5.18"));
            }
            let capabilities = dialect.negotiate(&initialized).unwrap();
            assert!(
                !capabilities
                    .continuation
                    .contains(&ContinuationOperation::Resume)
            );
            assert_eq!(
                capabilities.interactions,
                BTreeSet::from([NativeInteraction::Approval, NativeInteraction::StepList])
            );

            let initialized =
                initialized.agent_capabilities(AgentCapabilities::new().load_session(true));
            let capabilities = dialect.negotiate(&initialized).unwrap();
            assert!(
                capabilities
                    .continuation
                    .contains(&ContinuationOperation::Resume)
            );

            for version in [0_u16, 2, 3] {
                let mut unsupported = initialized.clone();
                unsupported.protocol_version = ProtocolVersion::from(version);
                assert!(matches!(
                    dialect.negotiate(&unsupported),
                    Err(HarnessError::Unsupported(_))
                ));
            }
        }
    }

    #[test]
    fn antigravity_requires_its_reported_identity_and_minimum_version() {
        let dialect = AcpProvider::Antigravity.dialect();
        let initialized = InitializeResponse::new(ProtocolVersion::V1);
        assert!(matches!(
            dialect.negotiate(&initialized),
            Err(HarnessError::Unsupported(_))
        ));

        for (name, version) in [
            ("antigravity acp server", "1.5.18"),
            ("Antigravity ACP Server", "1.5.0"),
            ("Antigravity ACP Server", "dev"),
        ] {
            let initialized = initialized
                .clone()
                .agent_info(Implementation::new(name, version));
            assert!(matches!(
                dialect.negotiate(&initialized),
                Err(HarnessError::Unsupported(_))
            ));
        }

        let initialized =
            initialized.agent_info(Implementation::new("Antigravity ACP Server", "1.5.1"));
        assert!(dialect.negotiate(&initialized).is_ok());
    }

    #[test]
    fn global_system_keyrings_cannot_supply_an_ambient_account() {
        let directory = tempfile::tempdir().unwrap();
        for (provider, token) in [
            (AcpProvider::Copilot, "COPILOT_GITHUB_TOKEN"),
            (AcpProvider::Cursor, "CURSOR_AUTH_TOKEN"),
        ] {
            let dialect = provider.dialect();
            let inherited = [(token.into(), "host-key".into())];
            assert!(matches!(
                dialect.environment(
                    directory.path(),
                    AccountStatus::Ready,
                    inherited.clone(),
                    BTreeMap::new(),
                ),
                Err(HarnessError::Unavailable(_))
            ));
            let scoped = BTreeMap::from([(token.into(), "instance-key".into())]);
            let environment = dialect
                .environment(directory.path(), AccountStatus::Ready, inherited, scoped)
                .unwrap();
            assert_eq!(environment[OsStr::new(token)], "instance-key");
        }
        let environment = AcpProvider::Goose
            .dialect()
            .environment(directory.path(), AccountStatus::Ready, [], BTreeMap::new())
            .unwrap();
        assert_eq!(environment[OsStr::new("GOOSE_DISABLE_KEYRING")], "1");
    }

    #[test]
    fn google_environment_is_stripped_before_instance_values() {
        let directory = tempfile::tempdir().unwrap();
        let profile = directory.path().canonicalize().unwrap();
        let inherited = GOOGLE_GEMINI_ENVIRONMENT
            .iter()
            .map(|name| (OsString::from(name), OsString::from("host-private")));
        let allowed = BTreeMap::from([
            ("GEMINI_API_KEY".into(), "instance-key".into()),
            ("HOME".into(), "/wrong-profile".into()),
            ("CLOUDSDK_CONFIG".into(), "/wrong-cloud-sdk".into()),
        ]);
        let dialect = AcpProvider::Antigravity.dialect();
        let env = dialect
            .environment(&profile, AccountStatus::Ready, inherited, allowed)
            .unwrap();
        for key in GOOGLE_GEMINI_ENVIRONMENT {
            let actual = env.get(OsStr::new(key));
            match key {
                "GEMINI_API_KEY" => assert_eq!(actual.unwrap(), "instance-key"),
                "GEMINI_HOME" => assert_eq!(actual.unwrap(), profile.as_os_str()),
                _ => assert_eq!(actual, None, "{key}"),
            }
        }
        for key in ["HOME", "USERPROFILE", "CLOUDSDK_CONFIG", "XDG_DATA_HOME"] {
            assert_eq!(env.get(OsStr::new(key)).unwrap(), profile.as_os_str());
        }
        assert_eq!(env[OsStr::new("AGY_ACP_FORCE_FILE_STORAGE")], "1");
        assert_eq!(env[OsStr::new("NO_PROXY")], "127.0.0.1,localhost,::1");
    }
}
