use std::collections::{HashMap, hash_map::Entry};
use std::ffi::OsStr;
use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use octoii_harness_core::HarnessError;
use octoii_harness_core::process::{ChildEnvironment, JsonStdio};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::timeout;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
const QUEUE_LIMIT: usize = 64;

type Reply = oneshot::Sender<Result<Value, HarnessError>>;
type Pool = Mutex<HashMap<PathBuf, Weak<Server>>>;

pub(super) struct Server {
    executable: PathBuf,
    environment: ChildEnvironment,
    commands: mpsc::Sender<Command>,
    readiness: watch::Receiver<Option<Result<(), HarnessError>>>,
    stop: watch::Sender<bool>,
}

enum Command {
    Call {
        method: &'static str,
        params: Value,
        reply: Reply,
    },
    Write {
        frame: Value,
        reply: Reply,
    },
    Bind {
        handle: String,
        sink: mpsc::Sender<Value>,
        reply: Reply,
    },
    Unbind {
        handle: String,
        reply: Reply,
    },
}

impl Server {
    pub(super) async fn connect(
        executable: &Path,
        profile: &Path,
        environment: &ChildEnvironment,
    ) -> Result<Arc<Self>, HarnessError> {
        let server = Self::get_or_spawn(executable, profile, environment)?;
        server
            .readiness
            .clone()
            .wait_for(Option::is_some)
            .await
            .map_err(|_| closed())?
            .as_ref()
            .expect("readiness predicate")
            .clone()?;
        Ok(server)
    }

    fn get_or_spawn(
        executable: &Path,
        profile: &Path,
        environment: &ChildEnvironment,
    ) -> Result<Arc<Self>, HarnessError> {
        static SERVERS: OnceLock<Pool> = OnceLock::new();
        let mut pool = SERVERS
            .get_or_init(Mutex::default)
            .lock()
            .map_err(|_| HarnessError::Process("Codex process pool lock is poisoned".into()))?;
        pool.retain(|_, server| server.strong_count() > 0);
        if let Some(server) = pool.get(profile).and_then(Weak::upgrade) {
            if server.executable != executable || &server.environment != environment {
                return Err(HarnessError::Unavailable(
                    "Codex profile already has a different launch configuration".into(),
                ));
            }
            if !server.commands.is_closed() {
                return Ok(server);
            }
        }

        let guard = profile_lock(profile)?;
        let api_key = injected_api_key(environment)?.map(str::to_owned);
        let process = spawn(executable, environment, api_key.is_some())?;
        let (commands, receiver) = mpsc::channel(QUEUE_LIMIT);
        let (startup, readiness) = watch::channel(None);
        let (stop, shutdown) = watch::channel(false);
        tokio::spawn(run(process, receiver, guard, api_key, startup, shutdown));
        let server = Arc::new(Self {
            executable: executable.into(),
            environment: environment.clone(),
            commands,
            readiness,
            stop,
        });
        pool.insert(profile.into(), Arc::downgrade(&server));
        Ok(server)
    }

    pub(super) async fn verify_account(&self) -> Result<(), HarnessError> {
        let result = self
            .call("account/read", json!({"refreshToken":false}))
            .await
            .map_err(|_| HarnessError::Unavailable("Codex account could not be verified".into()))?;
        if !matches!(
            result.pointer("/account/type").and_then(Value::as_str),
            Some("apiKey" | "chatgpt")
        ) {
            return Err(HarnessError::Unavailable(
                "Codex profile has no provider account".into(),
            ));
        }
        Ok(())
    }

    pub(super) async fn call(
        &self,
        method: &'static str,
        params: Value,
    ) -> Result<Value, HarnessError> {
        self.exchange(|reply| Command::Call {
            method,
            params,
            reply,
        })
        .await
    }

    pub(super) async fn write(&self, frame: Value) -> Result<(), HarnessError> {
        self.exchange(|reply| Command::Write { frame, reply })
            .await?;
        Ok(())
    }

    pub(super) async fn bind(&self, handle: String) -> Result<mpsc::Receiver<Value>, HarnessError> {
        let (sink, receiver) = mpsc::channel(QUEUE_LIMIT);
        self.exchange(|reply| Command::Bind {
            handle,
            sink,
            reply,
        })
        .await?;
        Ok(receiver)
    }

    pub(super) async fn unbind(&self, handle: String) -> Result<(), HarnessError> {
        self.exchange(|reply| Command::Unbind { handle, reply })
            .await?;
        Ok(())
    }

    async fn exchange(&self, make: impl FnOnce(Reply) -> Command) -> Result<Value, HarnessError> {
        let (reply, response) = oneshot::channel();
        let result = timeout(REQUEST_TIMEOUT, async {
            self.commands
                .send(make(reply))
                .await
                .map_err(|_| closed())?;
            response.await.map_err(|_| closed())?
        })
        .await;
        match result {
            Ok(result) => result,
            Err(_) => {
                self.stop.send_replace(true);
                Err(HarnessError::Process(
                    "Codex app-server request timed out".into(),
                ))
            }
        }
    }
}

fn profile_lock(profile: &Path) -> Result<File, HarnessError> {
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .read(true)
        .open(profile.join(".octoii-app-server.lock"))
        .map_err(|_| HarnessError::Unavailable("Codex profile lock is inaccessible".into()))?;
    lock.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => HarnessError::Unavailable("Codex profile is locked".into()),
        TryLockError::Error(_) => {
            HarnessError::Unavailable("Codex profile could not be locked".into())
        }
    })?;
    Ok(lock)
}

fn injected_api_key(environment: &ChildEnvironment) -> Result<Option<&str>, HarnessError> {
    let key = |name: &str| {
        environment
            .get(OsStr::new(name))
            .filter(|key| !key.is_empty())
    };
    let selected = match (key("CODEX_API_KEY"), key("OPENAI_API_KEY")) {
        (Some(codex), Some(openai)) if codex != openai => {
            return Err(HarnessError::Unavailable(
                "Codex profile specifies conflicting API keys".into(),
            ));
        }
        (Some(key), _) | (_, Some(key)) => Some(key),
        _ => None,
    };
    selected
        .map(|key| {
            key.to_str()
                .ok_or_else(|| HarnessError::Unavailable("Codex API key must be UTF-8".into()))
        })
        .transpose()
}

fn spawn(
    executable: &Path,
    environment: &ChildEnvironment,
    has_api_key: bool,
) -> Result<JsonStdio, HarnessError> {
    let mut environment = environment.clone();
    environment.remove(OsStr::new("CODEX_API_KEY"));
    environment.remove(OsStr::new("OPENAI_API_KEY"));
    let auth_mode = if has_api_key {
        "cli_auth_credentials_store=\"ephemeral\""
    } else {
        "cli_auth_credentials_store=\"file\""
    };
    JsonStdio::spawn(
        executable,
        &[
            OsStr::new("app-server"),
            OsStr::new("--stdio"),
            OsStr::new("-c"),
            OsStr::new(auth_mode),
        ],
        None,
        &environment,
    )
}

pub(super) async fn probe(
    executable: &Path,
    profile: &Path,
    environment: &ChildEnvironment,
) -> Result<(), HarnessError> {
    let _guard = profile_lock(profile)?;
    let mut process = spawn(executable, environment, false)?;
    initialize(&mut process, None).await?;
    process.stop().await
}

async fn initialize(process: &mut JsonStdio, api_key: Option<&str>) -> Result<(), HarnessError> {
    timeout(REQUEST_TIMEOUT, async {
        let result = startup_rpc(process, 1, "initialize", initialize_params()).await?;
        validate_initialize(&result)?;
        process.write(&json!({"method":"initialized"})).await?;
        if let Some(key) = api_key {
            let result = startup_rpc(
                process,
                2,
                "account/login/start",
                json!({"type":"apiKey","apiKey":key}),
            )
            .await
            .map_err(|_| {
                HarnessError::Unavailable("Codex could not load the supplied API key".into())
            })?;
            if result.get("type").and_then(Value::as_str) != Some("apiKey") {
                return Err(HarnessError::Unavailable(
                    "Codex rejected the supplied API key".into(),
                ));
            }
        }
        Ok(())
    })
    .await
    .map_err(|_| HarnessError::Process("Codex app-server handshake timed out".into()))?
}

async fn startup_rpc(
    process: &mut JsonStdio,
    id: u64,
    method: &'static str,
    params: Value,
) -> Result<Value, HarnessError> {
    process
        .write(&json!({"id":id,"method":method,"params":params}))
        .await?;
    while let Some(frame) = process.read().await? {
        if frame.get("method").is_some() {
            if let Some(id) = frame.get("id") {
                process.write(&request_error(id.clone())).await?;
            }
        } else if frame.get("id").and_then(Value::as_u64) == Some(id) {
            return frame.get("result").cloned().ok_or_else(|| {
                HarnessError::Unsupported("Codex rejected the app-server startup request".into())
            });
        }
    }
    Err(closed())
}

fn initialize_params() -> Value {
    json!({
        "clientInfo":{"name":"octoii_harness","title":"Octoii Harness","version":env!("CARGO_PKG_VERSION")},
        "capabilities":{"experimentalApi":true}
    })
}

fn validate_initialize(result: &Value) -> Result<(), HarnessError> {
    let user_agent = result
        .get("userAgent")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            HarnessError::Unsupported("Codex app-server v2 handshake was rejected".into())
        })?;
    let version = user_agent
        .split_whitespace()
        .next()
        .and_then(|product| product.split_once('/'))
        .map(|(_, version)| version);
    if !version.is_some_and(supported_version) {
        return Err(HarnessError::Unsupported(
            "Codex app-server requires Codex CLI 0.172.0 or a later 0.x release".into(),
        ));
    }
    Ok(())
}

fn supported_version(version: &str) -> bool {
    let version: Vec<_> = version.split('.').map(str::parse::<u32>).collect();
    matches!(version.as_slice(), [Ok(0), Ok(172..), Ok(_)])
}

struct Router {
    next_id: u64,
    pending: HashMap<u64, Reply>,
    sinks: HashMap<String, mpsc::Sender<Value>>,
}

async fn run(
    mut process: JsonStdio,
    mut commands: mpsc::Receiver<Command>,
    _guard: File,
    api_key: Option<String>,
    startup: watch::Sender<Option<Result<(), HarnessError>>>,
    mut shutdown: watch::Receiver<bool>,
) {
    let initialized = tokio::select! {
        result = initialize(&mut process, api_key.as_deref()) => result,
        _ = shutdown.changed() => Err(closed()),
    };
    drop(api_key);
    let ready = initialized.is_ok();
    startup.send_replace(Some(initialized));
    if ready {
        let mut router = Router {
            next_id: 2,
            pending: HashMap::new(),
            sinks: HashMap::new(),
        };
        loop {
            let result = tokio::select! {
                _ = shutdown.changed() => break,
                command = commands.recv() => match command {
                    Some(command) => router.command(&mut process, command).await,
                    None => break,
                },
                frame = process.read() => match frame {
                    Ok(Some(frame)) => router.route(&mut process, frame).await,
                    Ok(None) | Err(_) => break,
                },
            };
            if result.is_err() {
                break;
            }
        }
    }
    let _ = process.stop().await;
}

impl Router {
    async fn command(
        &mut self,
        process: &mut JsonStdio,
        command: Command,
    ) -> Result<(), HarnessError> {
        match command {
            Command::Call {
                method,
                params,
                reply,
            } => {
                if self.pending.len() >= QUEUE_LIMIT {
                    let _ = reply.send(Err(HarnessError::Process(
                        "Codex request capacity reached".into(),
                    )));
                    return Ok(());
                }
                self.next_id += 1;
                let id = self.next_id;
                process
                    .write(&json!({"id":id,"method":method,"params":params}))
                    .await?;
                self.pending.insert(id, reply);
            }
            Command::Write { frame, reply } => {
                process.write(&frame).await?;
                let _ = reply.send(Ok(Value::Null));
            }
            Command::Bind {
                handle,
                sink,
                reply,
            } => {
                self.sinks.retain(|_, sink| !sink.is_closed());
                let result = if let Entry::Vacant(entry) = self.sinks.entry(handle) {
                    entry.insert(sink);
                    Ok(Value::Null)
                } else {
                    Err(HarnessError::Unavailable(
                        "Codex provider thread already has an active adapter".into(),
                    ))
                };
                let _ = reply.send(result);
            }
            Command::Unbind { handle, reply } => {
                self.sinks.remove(&handle);
                let _ = reply.send(Ok(Value::Null));
            }
        }
        Ok(())
    }

    async fn route(&mut self, process: &mut JsonStdio, frame: Value) -> Result<(), HarnessError> {
        if frame.get("method").is_none() {
            if let Some(reply) = frame
                .get("id")
                .and_then(Value::as_u64)
                .and_then(|id| self.pending.remove(&id))
            {
                let result = frame.get("result").cloned().ok_or_else(|| {
                    HarnessError::Protocol("Codex rejected the app-server request".into())
                });
                let _ = reply.send(result);
            }
            return Ok(());
        }

        let id = frame.get("id").cloned();
        let handle = frame
            .pointer("/params/threadId")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if let Some(handle) = handle
            && let Some(sink) = self.sinks.get(&handle)
        {
            if sink.try_send(frame).is_ok() {
                return Ok(());
            }
            self.sinks.remove(&handle);
        }
        if let Some(id) = id {
            process.write(&request_error(id)).await?;
        }
        Ok(())
    }
}

pub(super) fn request_error(id: Value) -> Value {
    json!({"id":id,"error":{"code":-32601,"message":"No authorized Octoii handler for provider request"}})
}

pub(super) fn closed() -> HarnessError {
    HarnessError::Process("Codex app-server connection ended".into())
}
