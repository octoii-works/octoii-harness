//! Load a host-registered third-party ACP executable. The manifest declares
//! bounds on its protocol, process environment and capabilities.
use std::collections::BTreeSet;
use std::ffi::{OsStr, OsString};
use std::path::{Component, Path, PathBuf};

use octoii_harness_acp::{AcpAdapter, AcpDialect, AcpLaunch, AcpOperations, CustomAcpDialect};
use octoii_harness_core::{HarnessCapabilities, HarnessError};
use semver::VersionReq;
use serde::Deserialize;

#[derive(Debug, Clone)]
pub struct HarnessManifest {
    dialect: AcpDialect,
    environment: EnvironmentRequirements,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    protocol: Protocol,
    transport: Transport,
    executable: PathBuf,
    #[serde(default)]
    argv: Vec<String>,
    supported_versions: String,
    protocol_versions: BTreeSet<u16>,
    #[serde(default)]
    environment: EnvironmentRequirements,
    #[serde(default)]
    capabilities: Capabilities,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Protocol {
    Acp,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Transport {
    Stdio,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EnvironmentRequirements {
    pub required: BTreeSet<String>,
    pub optional: BTreeSet<String>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Capabilities {
    permission_modes: BTreeSet<String>,
    controls: BTreeSet<octoii_harness_core::HarnessControl>,
    continuation: BTreeSet<octoii_harness_core::ContinuationOperation>,
    interactions: BTreeSet<octoii_harness_core::NativeInteraction>,
    fork: bool,
    cancel_tool_call: bool,
    cancel_terminal: bool,
}

impl HarnessManifest {
    /// Read `<octoii_dir>/plugins/<id>/harness.toml` without starting a subprocess.
    pub fn load(octoii_dir: &Path, id: &str) -> Result<Self, HarnessError> {
        validate_id(id)?;
        let root = octoii_dir.join("plugins").canonicalize().map_err(|_| {
            HarnessError::Unavailable("ACP plugins directory is inaccessible".into())
        })?;
        let directory = root.join(id).canonicalize().map_err(|_| {
            HarnessError::Unavailable("ACP plugin directory is inaccessible".into())
        })?;
        let path = directory
            .join("harness.toml")
            .canonicalize()
            .map_err(|_| HarnessError::Unavailable("ACP plugin manifest is inaccessible".into()))?;
        if directory != root.join(id) || path != directory.join("harness.toml") {
            return Err(HarnessError::Protocol(
                "ACP plugin manifest leaves its registered directory".into(),
            ));
        }
        let source = std::fs::read_to_string(path)
            .map_err(|_| HarnessError::Unavailable("ACP plugin manifest is unreadable".into()))?;
        Self::parse(id, &directory, &source)
    }

    pub fn parse(id: &str, directory: &Path, source: &str) -> Result<Self, HarnessError> {
        validate_id(id)?;
        let Manifest {
            protocol: Protocol::Acp,
            transport: Transport::Stdio,
            executable,
            argv,
            supported_versions,
            protocol_versions,
            environment,
            capabilities,
        } = toml::from_str(source).map_err(|error| {
            let location = error
                .span()
                .map(|span| format!(" at byte {}", span.start))
                .unwrap_or_default();
            HarnessError::Protocol(format!("invalid ACP plugin manifest{location}"))
        })?;
        let supported_versions = VersionReq::parse(&supported_versions)
            .map_err(|_| HarnessError::Protocol("invalid ACP plugin agent version range".into()))?;
        if environment
            .required
            .iter()
            .chain(&environment.optional)
            .any(|key| !valid_environment_key(key))
            || !environment.required.is_disjoint(&environment.optional)
        {
            return Err(HarnessError::Protocol(
                "invalid ACP plugin environment requirements".into(),
            ));
        }
        let executable = resolve_executable(directory, executable)?;
        let operations = AcpOperations {
            fork: capabilities.fork,
            cancel_tool_call: capabilities.cancel_tool_call,
            cancel_terminal: capabilities.cancel_terminal,
        };
        let capabilities = HarnessCapabilities {
            permission_modes: capabilities.permission_modes,
            controls: capabilities.controls,
            continuation: capabilities.continuation,
            interactions: capabilities.interactions,
        };
        let dialect = AcpDialect::custom(CustomAcpDialect {
            id: id.into(),
            executable,
            argv: argv.into_iter().map(OsString::from).collect(),
            supported_versions,
            protocol_versions,
            required_environment: environment.required.clone(),
            capabilities,
            operations,
        })?;
        Ok(Self {
            dialect,
            environment,
        })
    }

    pub fn dialect(&self) -> &AcpDialect {
        &self.dialect
    }

    pub fn environment(&self) -> &EnvironmentRequirements {
        &self.environment
    }

    /// Launch with the host-authorized values listed by this manifest.
    pub async fn launch(&self, mut launch: AcpLaunch) -> Result<AcpAdapter, HarnessError> {
        launch.allowed_environment.retain(|key, _| {
            key.to_str().is_some_and(|key| {
                self.environment.required.contains(key) || self.environment.optional.contains(key)
            })
        });
        AcpAdapter::launch(self.dialect.clone(), launch).await
    }
}

fn validate_id(id: &str) -> Result<(), HarnessError> {
    let mut characters = id.bytes();
    if characters
        .next()
        .is_some_and(|first| first.is_ascii_alphanumeric())
        && characters
            .all(|character| character.is_ascii_alphanumeric() || b"._-".contains(&character))
    {
        Ok(())
    } else {
        Err(HarnessError::Protocol("invalid ACP plugin id".into()))
    }
}

fn valid_environment_key(key: &str) -> bool {
    let mut characters = key.bytes();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
        && characters.all(|character| character.is_ascii_alphanumeric() || character == b'_')
}

fn resolve_executable(directory: &Path, executable: PathBuf) -> Result<PathBuf, HarnessError> {
    if executable.as_os_str().is_empty() || executable.as_os_str() == OsStr::new(".") {
        return Err(HarnessError::Protocol(
            "ACP plugin executable is required".into(),
        ));
    }
    if executable.is_absolute() {
        return Ok(executable);
    }
    let mut components = executable.components();
    if matches!(components.next(), Some(Component::Normal(_))) && components.next().is_none() {
        return Ok(executable);
    }
    if !directory.is_absolute()
        || executable
            .components()
            .any(|component| !matches!(component, Component::CurDir | Component::Normal(_)))
    {
        return Err(HarnessError::Protocol(
            "invalid ACP plugin executable path".into(),
        ));
    }
    Ok(directory.join(executable))
}

#[cfg(test)]
mod tests {
    use super::*;
    use octoii_harness_core::{HarnessControl, NativeInteraction};

    const PLUGIN: &str = r#"
protocol = "acp"
transport = "stdio"
executable = "./bridge"
argv = ["--acp", "--stdio"]
supported_versions = ">=1.5.1"
protocol_versions = [2]

[environment]
required = ["PLUGIN_API_KEY"]
optional = ["PLUGIN_REGION"]

[capabilities]
permission_modes = ["plan"]
controls = ["interrupt", "steer"]
continuation = ["resume"]
interactions = ["approval", "question"]
fork = true
cancel_tool_call = true
"#;

    #[test]
    fn manifest_has_one_protocol_and_conservative_capability_bounds() {
        let directory = std::env::temp_dir().join("plugin");
        let manifest = HarnessManifest::parse("my-plugin", &directory, PLUGIN).unwrap();
        let dialect = manifest.dialect();
        assert_eq!(dialect.id(), "my-plugin");
        assert_eq!(dialect.executable(), directory.join("bridge"));
        assert_eq!(dialect.argv(), ["--acp", "--stdio"]);
        assert_eq!(
            manifest.environment().required,
            BTreeSet::from(["PLUGIN_API_KEY".to_owned()])
        );
        assert_eq!(
            dialect.declared_operations(),
            AcpOperations {
                fork: true,
                cancel_tool_call: true,
                cancel_terminal: false,
            }
        );
        let capabilities = dialect.declared_capabilities();
        assert_eq!(
            capabilities.controls,
            BTreeSet::from([HarnessControl::Interrupt])
        );
        assert_eq!(
            capabilities.interactions,
            BTreeSet::from([NativeInteraction::Approval, NativeInteraction::Question])
        );
    }

    #[test]
    fn rejects_other_protocols_and_invalid_manifests() {
        let directory = std::env::temp_dir();
        for (from, to) in [
            ("protocol = \"acp\"", "protocol = \"custom\""),
            ("transport = \"stdio\"", "transport = \"http\""),
            ("[2]", "[1]"),
            ("./bridge", "../elsewhere"),
            (">=1.5.1", "not a semver range"),
            ("PLUGIN_REGION", "PLUGIN_API_KEY"),
        ] {
            assert!(
                HarnessManifest::parse("provider", &directory, &PLUGIN.replace(from, to)).is_err(),
                "{from} -> {to}",
            );
        }
        assert!(HarnessManifest::parse("../provider", &directory, PLUGIN).is_err());
    }
}
