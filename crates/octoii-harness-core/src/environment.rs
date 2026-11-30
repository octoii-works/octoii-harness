use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::path::Path;

use crate::HarnessError;

/// The host verifies account credentials before preparing a launch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccountStatus {
    Ready,
    Locked,
    Unreadable,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProfileBinding {
    Codex,
    Claude,
    Gemini,
    Antigravity,
    OpenCode,
    Home,
}

const NESTED_SESSION_KEYS: &[&str] = &[
    "CLAUDECODE",
    "CLAUDE_CODE_SESSION_ID",
    "CODEX_THREAD_ID",
    "CODEX_INTERNAL_ORIGINATOR_OVERRIDE",
];

const PROFILE_KEYS: &[&str] = &[
    "CODEX_HOME",
    "CLAUDE_CONFIG_DIR",
    "GEMINI_HOME",
    "AGY_ACP_FORCE_FILE_STORAGE",
    "OPENCODE_CONFIG_DIR",
];

const INHERITED_KEYS: &[&str] = &[
    "ALL_PROXY",
    "COLORTERM",
    "COMSPEC",
    "CURL_CA_BUNDLE",
    "HOME",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "LANG",
    "LANGUAGE",
    "LOGNAME",
    "NODE_EXTRA_CA_CERTS",
    "PATH",
    "PATHEXT",
    "SHELL",
    "SSL_CERT_DIR",
    "SSL_CERT_FILE",
    "SYSTEMROOT",
    "TERM",
    "TEMP",
    "TMP",
    "TMPDIR",
    "TZ",
    "USER",
    "USERNAME",
    "USERPROFILE",
    "WINDIR",
];

/// Builds a replacement child environment from a small host baseline and scoped values.
pub struct EnvSanitizer {
    profile_binding: ProfileBinding,
    removed: Vec<&'static [&'static str]>,
}

impl EnvSanitizer {
    pub fn new(profile_binding: ProfileBinding) -> Self {
        Self {
            profile_binding,
            removed: Vec::new(),
        }
    }

    /// Additional inherited keys whose exact names are owned by a provider dialect.
    pub fn with_removed_environment(mut self, keys: &'static [&'static str]) -> Self {
        self.removed.push(keys);
        self
    }

    pub fn sanitize(
        &self,
        profile_dir: &Path,
        account: AccountStatus,
        inherited: impl IntoIterator<Item = (OsString, OsString)>,
        allowed: impl IntoIterator<Item = (OsString, OsString)>,
    ) -> Result<BTreeMap<OsString, OsString>, HarnessError> {
        let failure = match account {
            AccountStatus::Ready => None,
            AccountStatus::Locked => Some("account credentials are locked"),
            AccountStatus::Unreadable => Some("account credentials cannot be read"),
            AccountStatus::Missing => Some("account credentials are missing"),
        };
        if let Some(message) = failure {
            return Err(HarnessError::Unavailable(message.into()));
        }

        let profile_error =
            |error| HarnessError::Unavailable(format!("account profile cannot be read: {error}"));
        let metadata = profile_dir.symlink_metadata().map_err(profile_error)?;
        if !metadata.is_dir() {
            return Err(HarnessError::Unavailable(
                "account profile must be a directory with a direct binding".into(),
            ));
        }
        let profile_dir = profile_dir.canonicalize().map_err(profile_error)?;
        profile_dir.read_dir().map_err(profile_error)?;

        let mut environment = BTreeMap::new();
        let mut no_proxy = Vec::new();
        for (key, value) in inherited {
            let upper = key.to_string_lossy().to_ascii_uppercase();
            let name = upper.as_str();
            if NESTED_SESSION_KEYS.contains(&name)
                || self.removed.iter().any(|keys| keys.contains(&name))
            {
                continue;
            }

            if name == "NO_PROXY" {
                merge_no_proxy(&mut no_proxy, &value)?;
            } else if INHERITED_KEYS.contains(&name) || name.starts_with("LC_") {
                environment.insert(key, value);
            }
        }

        for (key, value) in allowed {
            if key.is_empty()
                || key
                    .as_encoded_bytes()
                    .iter()
                    .any(|byte| matches!(byte, 0 | b'='))
                || value.as_encoded_bytes().contains(&0)
            {
                return Err(HarnessError::Unavailable(
                    "configured launch environment has an invalid entry".into(),
                ));
            }
            let upper = key.to_string_lossy().to_ascii_uppercase();
            let name = upper.as_str();
            if PROFILE_KEYS.contains(&name)
                || NESTED_SESSION_KEYS.contains(&name)
                || name == "HOME"
                || cfg!(windows) && name == "USERPROFILE"
            {
                continue;
            }

            if name == "NO_PROXY" {
                merge_no_proxy(&mut no_proxy, &value)?;
            } else {
                environment.insert(key, value);
            }
        }

        let profile = profile_dir.into_os_string();
        let binding = match self.profile_binding {
            ProfileBinding::Codex => "CODEX_HOME",
            ProfileBinding::Claude => "CLAUDE_CONFIG_DIR",
            ProfileBinding::Gemini | ProfileBinding::Antigravity => "GEMINI_HOME",
            ProfileBinding::OpenCode => "OPENCODE_CONFIG_DIR",
            ProfileBinding::Home => "HOME",
        };
        if matches!(
            self.profile_binding,
            ProfileBinding::Gemini | ProfileBinding::Antigravity | ProfileBinding::Home
        ) {
            environment.retain(|key, _| {
                !key.eq_ignore_ascii_case("HOME")
                    && !(cfg!(windows) && key.eq_ignore_ascii_case("USERPROFILE"))
            });
            environment.insert("HOME".into(), profile.clone());
            if cfg!(windows) {
                environment.insert("USERPROFILE".into(), profile.clone());
            }
        }
        if self.profile_binding == ProfileBinding::Antigravity {
            environment.insert("AGY_ACP_FORCE_FILE_STORAGE".into(), "1".into());
        }
        environment.insert(binding.into(), profile);

        merge_no_proxy(&mut no_proxy, OsStr::new("127.0.0.1,localhost,::1"))?;
        environment.insert("NO_PROXY".into(), no_proxy.join(",").into());
        Ok(environment)
    }
}

fn merge_no_proxy(entries: &mut Vec<String>, value: &OsStr) -> Result<(), HarnessError> {
    let value = value
        .to_str()
        .ok_or_else(|| HarnessError::Unavailable("NO_PROXY requires UTF-8".into()))?;
    for host in value
        .split(',')
        .map(str::trim)
        .filter(|host| !host.is_empty())
    {
        if !entries.iter().any(|entry| entry.eq_ignore_ascii_case(host)) {
            entries.push(host.into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars<const N: usize>(pairs: [(&str, &str); N]) -> [(OsString, OsString); N] {
        pairs.map(|(key, value)| (key.into(), value.into()))
    }

    #[test]
    fn retains_host_baseline_and_merges_loopback_with_both_proxy_aliases() {
        let profile = Path::new(env!("CARGO_MANIFEST_DIR"));
        let sanitized = EnvSanitizer::new(ProfileBinding::Claude)
            .sanitize(
                profile,
                AccountStatus::Ready,
                vars([
                    ("HOME", "/host-home"),
                    ("PATH", "/host-bin"),
                    ("CLAUDECODE", "1"),
                    ("claude_code_session_id", "host-session"),
                    ("CLAUDE_CONFIG_DIR", "/host-config"),
                    ("ANTHROPIC_API_KEY", "ambient"),
                    ("OPENAI_API_KEY", "ambient"),
                    ("no_proxy", "localhost, internal.test"),
                    ("NO_PROXY", "127.0.0.1,internal.test"),
                ]),
                vars([
                    ("ANTHROPIC_API_KEY", "scoped"),
                    ("HOME", "/unrelated-directory"),
                    ("CLAUDE_CONFIG_DIR", "/unrelated-profile"),
                    ("NO_PROXY", "example.com"),
                ]),
            )
            .unwrap();
        assert_eq!(
            sanitized,
            BTreeMap::from([
                ("HOME".into(), "/host-home".into()),
                ("PATH".into(), "/host-bin".into()),
                ("ANTHROPIC_API_KEY".into(), "scoped".into()),
                (
                    "NO_PROXY".into(),
                    "localhost,internal.test,127.0.0.1,example.com,::1".into()
                ),
                (
                    "CLAUDE_CONFIG_DIR".into(),
                    profile.canonicalize().unwrap().into_os_string()
                ),
            ])
        );
    }

    #[test]
    fn uses_exclusive_profile_for_each_provider() {
        let profile = Path::new(env!("CARGO_MANIFEST_DIR"));
        let canonical = profile.canonicalize().unwrap();
        for (binding, variable, home) in [
            (
                ProfileBinding::Codex,
                "CODEX_HOME",
                Path::new("/ambient-home"),
            ),
            (ProfileBinding::Gemini, "GEMINI_HOME", canonical.as_path()),
            (
                ProfileBinding::Antigravity,
                "GEMINI_HOME",
                canonical.as_path(),
            ),
            (
                ProfileBinding::OpenCode,
                "OPENCODE_CONFIG_DIR",
                Path::new("/ambient-home"),
            ),
            (ProfileBinding::Home, "HOME", canonical.as_path()),
        ] {
            let env = EnvSanitizer::new(binding)
                .sanitize(
                    profile,
                    AccountStatus::Ready,
                    vars([("HOME", "/ambient-home"), ("GEMINI_API_KEY", "ambient")]),
                    vars([]),
                )
                .unwrap();
            assert_eq!(env[OsStr::new(variable)], canonical.as_os_str());
            assert_eq!(env[OsStr::new("HOME")], home.as_os_str());
            assert!(!env.contains_key(OsStr::new("GEMINI_API_KEY")));
            if binding == ProfileBinding::Antigravity {
                assert_eq!(env[OsStr::new("AGY_ACP_FORCE_FILE_STORAGE")], "1");
            }
        }
    }

    #[test]
    fn unavailable_account_cannot_use_ambient_or_explicit_environment() {
        let profile = Path::new(env!("CARGO_MANIFEST_DIR"));
        let sanitizer = EnvSanitizer::new(ProfileBinding::Gemini);
        for status in [
            AccountStatus::Locked,
            AccountStatus::Unreadable,
            AccountStatus::Missing,
        ] {
            assert!(matches!(
                sanitizer.sanitize(
                    profile,
                    status,
                    vars([("GEMINI_API_KEY", "ambient")]),
                    vars([("GEMINI_API_KEY", "scoped")])
                ),
                Err(HarnessError::Unavailable(_))
            ));
        }
        assert!(matches!(
            sanitizer.sanitize(Path::new(""), AccountStatus::Ready, [], []),
            Err(HarnessError::Unavailable(_))
        ));
    }

    #[test]
    fn dialect_can_scrub_inherited_keys_and_supply_scoped_replacements() {
        let env = EnvSanitizer::new(ProfileBinding::Gemini)
            .with_removed_environment(&["NODE_EXTRA_CA_CERTS", "GEMINI_API_KEY"])
            .sanitize(
                Path::new(env!("CARGO_MANIFEST_DIR")),
                AccountStatus::Ready,
                vars([
                    ("NODE_EXTRA_CA_CERTS", "ambient"),
                    ("gemini_api_key", "ambient"),
                ]),
                vars([("GEMINI_API_KEY", "scoped")]),
            )
            .unwrap();
        assert!(!env.contains_key(OsStr::new("NODE_EXTRA_CA_CERTS")));
        assert_eq!(env[OsStr::new("GEMINI_API_KEY")], "scoped");
    }

    #[cfg(unix)]
    #[test]
    fn rejects_a_symlink_profile() {
        let temp = tempfile::tempdir().unwrap();
        let other = temp.path().join("other-profile");
        std::fs::create_dir(&other).unwrap();
        let alias = temp.path().join("profile");
        std::os::unix::fs::symlink(other, &alias).unwrap();

        assert!(matches!(
            EnvSanitizer::new(ProfileBinding::Codex).sanitize(&alias, AccountStatus::Ready, [], []),
            Err(HarnessError::Unavailable(_))
        ));
    }
}
