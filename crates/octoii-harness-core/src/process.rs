//! Bounded JSON-line stdio for external provider processes.

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::io::{self, Write};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::time::timeout;

use crate::HarnessError;

pub type ChildEnvironment = BTreeMap<OsString, OsString>;

const FRAME_LIMIT: usize = 1024 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(15);

pub struct JsonStdio {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    partial: Vec<u8>,
}

impl JsonStdio {
    pub fn spawn(
        executable: &Path,
        args: &[&OsStr],
        cwd: Option<&Path>,
        environment: &ChildEnvironment,
    ) -> Result<Self, HarnessError> {
        let mut child = child_command(executable, args, cwd, environment)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|error| process_error("start provider", error))?;
        let input = child.stdin.take().expect("configured piped stdin");
        let output = child.stdout.take().expect("configured piped stdout");

        Ok(Self {
            child,
            input,
            output: BufReader::new(output),
            partial: Vec::new(),
        })
    }

    /// A read can be cancelled by the process supervisor to service a command.
    /// Partial frame bytes stay with the reader and are consumed on resumption.
    pub async fn read(&mut self) -> Result<Option<Value>, HarnessError> {
        let Some(frame) = read_line(&mut self.output, &mut self.partial, FRAME_LIMIT).await? else {
            return Ok(None);
        };
        let parsed = serde_json::from_slice(frame)
            .map_err(|_| HarnessError::Protocol("invalid provider JSON frame".into()));
        self.partial.clear();
        parsed.map(Some)
    }

    pub async fn write(&mut self, value: &Value) -> Result<(), HarnessError> {
        let mut frame = LimitedFrame(Vec::new());
        serde_json::to_writer(&mut frame, value).map_err(|_| {
            HarnessError::Protocol("provider request exceeds the frame limit".into())
        })?;
        frame.0.push(b'\n');
        timeout(IO_TIMEOUT, self.input.write_all(&frame.0))
            .await
            .map_err(|_| HarnessError::Process("provider write timed out".into()))?
            .map_err(|error| process_error("write provider request", error))
    }

    pub async fn stop(&mut self) -> Result<(), HarnessError> {
        if self
            .child
            .try_wait()
            .map_err(|error| process_error("poll provider", error))?
            .is_some()
        {
            return Ok(());
        }
        timeout(IO_TIMEOUT, self.child.kill())
            .await
            .map_err(|_| HarnessError::Process("provider stop timed out".into()))?
            .map_err(|error| process_error("stop provider", error))
    }
}

/// Capture a small amount of provider probe output and require a successful exit.
pub async fn probe_text(
    executable: &Path,
    args: &[&OsStr],
    environment: &ChildEnvironment,
) -> Result<String, HarnessError> {
    const LIMIT: u64 = 16 * 1024;

    timeout(IO_TIMEOUT, async {
        let mut child = child_command(executable, args, None, environment)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|error| process_error("start provider probe", error))?;
        let output = child.stdout.take().expect("configured piped stdout");
        let mut bytes = Vec::new();
        output
            .take(LIMIT + 1)
            .read_to_end(&mut bytes)
            .await
            .map_err(|error| process_error("read provider probe output", error))?;
        if bytes.len() as u64 > LIMIT {
            return Err(HarnessError::Protocol(
                "provider probe output exceeds limit".into(),
            ));
        }
        let status = child
            .wait()
            .await
            .map_err(|error| process_error("wait for provider probe", error))?;
        if !status.success() {
            return Err(HarnessError::Unavailable("provider probe failed".into()));
        }
        String::from_utf8(bytes)
            .map_err(|_| HarnessError::Protocol("provider probe returned invalid text".into()))
    })
    .await
    .map_err(|_| HarnessError::Process("provider probe timed out".into()))?
}

fn child_command(
    executable: &Path,
    args: &[&OsStr],
    cwd: Option<&Path>,
    environment: &ChildEnvironment,
) -> Command {
    let mut command = Command::new(executable);
    command
        .args(args)
        .env_clear()
        .envs(environment)
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if let Some(cwd) = cwd {
        command.current_dir(cwd);
    }
    command
}

async fn read_line<'a>(
    output: &mut BufReader<ChildStdout>,
    partial: &'a mut Vec<u8>,
    limit: usize,
) -> Result<Option<&'a [u8]>, HarnessError> {
    loop {
        let available = output
            .fill_buf()
            .await
            .map_err(|error| process_error("read provider output", error))?;
        if available.is_empty() {
            return if partial.is_empty() {
                Ok(None)
            } else {
                Err(HarnessError::Protocol("truncated provider frame".into()))
            };
        }

        let newline = available.iter().position(|byte| *byte == b'\n');
        let prefix = newline.unwrap_or(available.len());
        if partial.len() + prefix > limit {
            return Err(HarnessError::Protocol(
                "provider frame exceeds the frame limit".into(),
            ));
        }
        partial.extend_from_slice(&available[..prefix]);
        output.consume(prefix + usize::from(newline.is_some()));
        if newline.is_some() {
            return Ok(Some(partial));
        }
    }
}

fn process_error(operation: &str, error: io::Error) -> HarnessError {
    HarnessError::Process(format!("{operation}: {error}"))
}

struct LimitedFrame(Vec<u8>);

impl Write for LimitedFrame {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.0.len().saturating_add(bytes.len()) > FRAME_LIMIT {
            return Err(io::Error::other("provider frame exceeds the frame limit"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
