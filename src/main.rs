use axum::{
    body::Body,
    extract::{Path, State},
    http::{Request, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    env, fs as std_fs,
    net::{IpAddr, SocketAddr},
    path::{Path as FsPath, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    fs,
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    sync::{Mutex, Notify},
    time::timeout,
};
use url::Url;
use uuid::Uuid;

const UI: &str = include_str!("../web/index.html");
const MAX_FILE_BYTES: usize = 64 * 1024;
const MAX_FILE_WRITE_BYTES: usize = 256 * 1024;
const MAX_TOOL_OUTPUT: usize = 32 * 1024;
const MAX_WEB_BYTES: usize = 256 * 1024;
const MAX_AGENT_TURNS: usize = 12;

#[derive(Clone)]
struct Config {
    workspace: PathBuf,
    base_url: String,
    model: String,
    api_key: String,
    proot_bin: String,
    proot_rootfs: Option<PathBuf>,
}

#[derive(Clone)]
struct AppState {
    config: Config,
    client: reqwest::Client,
    runs: Arc<Mutex<HashMap<Uuid, Arc<RunRecord>>>>,
}

struct RunRecord {
    state: Mutex<RunState>,
    approval_changed: Notify,
}

struct RunState {
    status: String,
    messages: Vec<Value>,
    events: Vec<Value>,
    pending: Option<PendingAction>,
    error: Option<String>,
}

struct PendingAction {
    action_id: String,
    tool_call_id: String,
    name: String,
    arguments: Value,
    approved: Option<bool>,
}

#[derive(Deserialize)]
struct NewRun {
    prompt: String,
}

#[derive(Deserialize)]
struct ApprovalRequest {
    action_id: String,
    approved: bool,
}

#[derive(Serialize)]
struct RunSnapshot {
    id: String,
    status: String,
    events: Vec<Value>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct CompletionResponse {
    choices: Vec<Choice>,
}

#[derive(Deserialize)]
struct Choice {
    message: AssistantMessage,
}

#[derive(Deserialize, Serialize)]
struct AssistantMessage {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    tool_calls: Vec<ToolCall>,
}

#[derive(Deserialize, Serialize)]
struct ToolCall {
    id: String,
    function: ToolFunction,
}

#[derive(Deserialize, Serialize)]
struct ToolFunction {
    name: String,
    arguments: String,
}

#[tokio::main]
async fn main() {
    if let Err(error) = run_server().await {
        eprintln!("agentmobile: {error}");
        std::process::exit(1);
    }
}

async fn run_server() -> Result<(), String> {
    let config = load_config()?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|error| format!("could not initialize HTTP client: {error}"))?;

    let state = AppState {
        config,
        client,
        runs: Arc::new(Mutex::new(HashMap::new())),
    };
    let app = Router::new()
        .route("/", get(index))
        .route("/api/health", get(health))
        .route("/api/runs", post(create_run))
        .route("/api/runs/{id}", get(get_run))
        .route("/api/runs/{id}/approval", post(approve_action))
        .layer(middleware::from_fn(localhost_guard))
        .with_state(state);

    let address = SocketAddr::from(([127, 0, 0, 1], 8787));
    let listener = tokio::net::TcpListener::bind(address)
        .await
        .map_err(|error| format!("could not listen on {address}: {error}"))?;
    println!("AgentMobile listening at http://{address}");
    axum::serve(listener, app)
        .await
        .map_err(|error| format!("HTTP server failed: {error}"))
}

fn load_config() -> Result<Config, String> {
    let workspace = match env::var_os("AGENTMOBILE_WORKSPACE") {
        Some(path) => PathBuf::from(path),
        None => env::current_dir()
            .map_err(|error| format!("cannot resolve current directory: {error}"))?,
    };
    std_fs::create_dir_all(&workspace)
        .map_err(|error| format!("cannot create workspace {}: {error}", workspace.display()))?;
    let workspace = workspace
        .canonicalize()
        .map_err(|error| format!("cannot resolve workspace: {error}"))?;
    let api_key = env::var("OPENAI_API_KEY").unwrap_or_default();

    Ok(Config {
        workspace,
        base_url: env::var("OPENAI_BASE_URL")
            .unwrap_or_else(|_| "https://api.openai.com/v1".to_owned())
            .trim_end_matches('/')
            .to_owned(),
        model: env::var("OPENAI_MODEL").unwrap_or_default(),
        api_key,
        proot_bin: env::var("AGENTMOBILE_PROOT_BIN").unwrap_or_else(|_| "proot".to_owned()),
        proot_rootfs: env::var_os("AGENTMOBILE_PROOT_ROOTFS")
            .map(PathBuf::from)
            .map(|path| path.canonicalize())
            .transpose()
            .map_err(|error| format!("cannot resolve AGENTMOBILE_PROOT_ROOTFS: {error}"))?,
    })
}

async fn localhost_guard(request: Request<Body>, next: Next) -> Response {
    let host_ok = request
        .headers()
        .get("host")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|host| host == "localhost:8787" || host == "127.0.0.1:8787");
    let origin_ok = request
        .headers()
        .get("origin")
        .and_then(|value| value.to_str().ok())
        .is_none_or(|origin| {
            origin == "http://localhost:8787" || origin == "http://127.0.0.1:8787"
        });

    if host_ok && origin_ok {
        next.run(request).await
    } else {
        StatusCode::FORBIDDEN.into_response()
    }
}

async fn index() -> Html<&'static str> {
    Html(UI)
}

async fn health(State(state): State<AppState>) -> Json<Value> {
    Json(json!({
        "ok": true,
        "model_configured": !state.config.api_key.is_empty() && !state.config.model.is_empty(),
        "workspace": state.config.workspace,
        "proot_configured": state.config.proot_rootfs.is_some(),
    }))
}

async fn create_run(
    State(state): State<AppState>,
    Json(input): Json<NewRun>,
) -> Result<Json<RunSnapshot>, (StatusCode, String)> {
    let prompt = input.prompt.trim();
    if prompt.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "Prompt cannot be empty".to_owned()));
    }
    if state.config.api_key.is_empty() || state.config.model.is_empty() {
        return Err((
            StatusCode::PRECONDITION_FAILED,
            "Set OPENAI_API_KEY and OPENAI_MODEL before starting AgentMobile.".to_owned(),
        ));
    }

    let id = Uuid::new_v4();
    let record = Arc::new(RunRecord {
        state: Mutex::new(RunState {
            status: "running".to_owned(),
            messages: vec![
                json!({
                    "role": "system",
                    "content": system_prompt(&state.config),
                }),
                json!({"role": "user", "content": prompt}),
            ],
            events: vec![json!({"type": "user", "content": prompt})],
            pending: None,
            error: None,
        }),
        approval_changed: Notify::new(),
    });
    state.runs.lock().await.insert(id, record.clone());

    let task_state = state.clone();
    let worker_record = record.clone();
    tokio::spawn(async move {
        if let Err(error) = drive_agent(task_state, worker_record.clone()).await {
            let mut run = worker_record.state.lock().await;
            run.status = "failed".to_owned();
            run.error = Some(error.clone());
            run.events.push(json!({"type": "error", "content": error}));
        }
    });
    Ok(Json(snapshot(id, &record).await))
}

async fn get_run(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Json<RunSnapshot>, StatusCode> {
    let record = state
        .runs
        .lock()
        .await
        .get(&id)
        .cloned()
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(snapshot(id, &record).await))
}

async fn approve_action(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Json(input): Json<ApprovalRequest>,
) -> Result<Json<RunSnapshot>, (StatusCode, String)> {
    let record = state
        .runs
        .lock()
        .await
        .get(&id)
        .cloned()
        .ok_or((StatusCode::NOT_FOUND, "Run not found".to_owned()))?;

    {
        let mut run = record.state.lock().await;
        let pending = run
            .pending
            .as_mut()
            .filter(|action| action.action_id == input.action_id)
            .ok_or((
                StatusCode::CONFLICT,
                "No matching pending action".to_owned(),
            ))?;
        if pending.approved.is_some() {
            return Err((StatusCode::CONFLICT, "Action already decided".to_owned()));
        }
        pending.approved = Some(input.approved);
        for event in &mut run.events {
            if event["type"] == "tool_pending" && event["action_id"] == input.action_id {
                event["type"] = json!("tool_decided");
                event["approved"] = json!(input.approved);
            }
        }
    }
    record.approval_changed.notify_one();
    Ok(Json(snapshot(id, &record).await))
}

async fn snapshot(id: Uuid, record: &RunRecord) -> RunSnapshot {
    let run = record.state.lock().await;
    RunSnapshot {
        id: id.to_string(),
        status: run.status.clone(),
        events: run.events.clone(),
        error: run.error.clone(),
    }
}

fn system_prompt(config: &Config) -> String {
    format!(
        "You are AgentMobile, an assistant operating on the user's Termux device. \
         The workspace is {} and is mounted as /workspace inside the configured proot rootfs. \
         Commands run via proot but proot is not a strong security boundary. \
         Every tool call requires user approval. The read_file and write_file tools are restricted \
         to the workspace. Shell commands are not restricted to the workspace by a strong security \
         boundary. Explain risky actions and never claim a tool succeeded unless its output \
         confirms success.",
        config.workspace.display()
    )
}

async fn drive_agent(state: AppState, record: Arc<RunRecord>) -> Result<(), String> {
    for _ in 0..MAX_AGENT_TURNS {
        let messages = record.state.lock().await.messages.clone();
        let response = request_completion(&state, &messages).await?;
        let assistant_json = json!({
            "role": "assistant",
            "content": response.message.content,
            "tool_calls": response.message.tool_calls,
        });
        {
            let mut run = record.state.lock().await;
            if let Some(content) = &response.message.content {
                if !content.is_empty() {
                    run.events
                        .push(json!({"type": "assistant", "content": content}));
                }
            }
            run.messages.push(assistant_json);
        }

        if response.message.tool_calls.is_empty() {
            record.state.lock().await.status = "completed".to_owned();
            return Ok(());
        }

        for tool_call in response.message.tool_calls {
            let arguments: Value = serde_json::from_str(&tool_call.function.arguments)
                .map_err(|error| format!("model returned invalid tool arguments: {error}"))?;
            let action_id = Uuid::new_v4().to_string();
            {
                let mut run = record.state.lock().await;
                run.status = "awaiting_approval".to_owned();
                run.events.push(json!({
                    "type": "tool_pending",
                    "action_id": action_id.clone(),
                    "name": tool_call.function.name.clone(),
                    "arguments": arguments.clone(),
                }));
                run.pending = Some(PendingAction {
                    action_id: action_id.clone(),
                    tool_call_id: tool_call.id.clone(),
                    name: tool_call.function.name.clone(),
                    arguments,
                    approved: None,
                });
            }

            let decision = wait_for_approval(&record, &action_id).await?;
            let (tool_name, tool_args, call_id) = {
                let mut run = record.state.lock().await;
                let action = run
                    .pending
                    .take()
                    .ok_or_else(|| "pending action disappeared".to_owned())?;
                run.status = "running".to_owned();
                (action.name, action.arguments, action.tool_call_id)
            };
            let result = if decision {
                execute_tool(&state.config, &tool_name, &tool_args).await
            } else {
                Err("User denied this tool call.".to_owned())
            };
            let content = match result {
                Ok(output) => output,
                Err(error) => format!("Tool error: {error}"),
            };
            let mut run = record.state.lock().await;
            run.events.push(json!({
                "type": "tool_result",
                "action_id": action_id,
                "approved": decision,
                "content": content,
            }));
            run.messages.push(json!({
                "role": "tool",
                "tool_call_id": call_id,
                "content": content,
            }));
        }
    }
    Err(format!(
        "Agent stopped after reaching the {MAX_AGENT_TURNS}-turn limit."
    ))
}

async fn wait_for_approval(record: &RunRecord, action_id: &str) -> Result<bool, String> {
    loop {
        let notified = record.approval_changed.notified();
        {
            let run = record.state.lock().await;
            let action = run
                .pending
                .as_ref()
                .filter(|action| action.action_id == action_id)
                .ok_or_else(|| "pending action disappeared".to_owned())?;
            if let Some(approved) = action.approved {
                return Ok(approved);
            }
        }
        notified.await;
    }
}

async fn request_completion(state: &AppState, messages: &[Value]) -> Result<ModelResponse, String> {
    let url = format!("{}/chat/completions", state.config.base_url);
    let response = state
        .client
        .post(url)
        .bearer_auth(&state.config.api_key)
        .json(&json!({
            "model": state.config.model,
            "messages": messages,
            "tools": tool_definitions(),
            "tool_choice": "auto",
        }))
        .send()
        .await
        .map_err(|error| format!("model API request failed: {error}"))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|error| format!("could not read model API response: {error}"))?;
    if !status.is_success() {
        return Err(format!(
            "model API returned {status}: {}",
            truncate(&body, 2000)
        ));
    }
    let decoded: CompletionResponse = serde_json::from_str(&body)
        .map_err(|error| format!("invalid model API response: {error}"))?;
    let message = decoded
        .choices
        .into_iter()
        .next()
        .ok_or_else(|| "model API returned no choices".to_owned())?
        .message;
    Ok(ModelResponse { message })
}

struct ModelResponse {
    message: AssistantMessage,
}

fn tool_definitions() -> Value {
    json!([
        {
            "type": "function",
            "function": {
                "name": "run_command",
                "description": "Run a shell command inside the configured proot rootfs, with the workspace mounted at /workspace. Requires explicit approval.",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                    "required": ["command"],
                    "additionalProperties": false
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "read_file",
                "description": "Read a UTF-8 file in the workspace only. Files outside it, including Termux HOME, are denied.",
                "parameters": {
                    "type": "object",
                    "properties": {"path": {"type": "string"}},
                    "required": ["path"],
                    "additionalProperties": false
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "write_file",
                "description": "Write UTF-8 content to a file under the workspace only. Requires explicit approval.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {"type": "string"},
                        "content": {"type": "string"}
                    },
                    "required": ["path", "content"],
                    "additionalProperties": false
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "git_status",
                "description": "Get Git status for the workspace. Requires explicit approval.",
                "parameters": {"type": "object", "properties": {}, "additionalProperties": false}
            }
        },
        {
            "type": "function",
            "function": {
                "name": "git_diff",
                "description": "Get the unstaged Git diff for the workspace. Requires explicit approval.",
                "parameters": {"type": "object", "properties": {}, "additionalProperties": false}
            }
        },
        {
            "type": "function",
            "function": {
                "name": "fetch_url",
                "description": "Fetch a public HTTP(S) page without following redirects. Private and local IP destinations are blocked. Requires explicit approval.",
                "parameters": {
                    "type": "object",
                    "properties": {"url": {"type": "string"}},
                    "required": ["url"],
                    "additionalProperties": false
                }
            }
        }
    ])
}

async fn execute_tool(config: &Config, name: &str, arguments: &Value) -> Result<String, String> {
    match name {
        "run_command" => {
            let command = required_string(arguments, "command")?;
            run_proot(config, command).await
        }
        "read_file" => {
            let path = required_string(arguments, "path")?;
            read_file(config, path).await
        }
        "write_file" => {
            let path = required_string(arguments, "path")?;
            let content = required_string(arguments, "content")?;
            write_file(config, path, content).await
        }
        "git_status" => run_git(config, &["status", "--short"]).await,
        "git_diff" => run_git(config, &["diff", "--"]).await,
        "fetch_url" => {
            let url = required_string(arguments, "url")?;
            fetch_url(url).await
        }
        other => Err(format!("Unknown tool: {other}")),
    }
}

fn required_string<'a>(value: &'a Value, key: &str) -> Result<&'a str, String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("Missing string argument: {key}"))
}

async fn run_proot(config: &Config, command: &str) -> Result<String, String> {
    let rootfs = config.proot_rootfs.as_ref().ok_or_else(|| {
        "proot rootfs is not configured; set AGENTMOBILE_PROOT_ROOTFS.".to_owned()
    })?;
    let mut child = Command::new(&config.proot_bin)
        .arg("-r")
        .arg(rootfs)
        .arg("-b")
        .arg(format!("{}:/workspace", config.workspace.display()))
        .arg("-w")
        .arg("/workspace")
        .arg("/bin/sh")
        .arg("-lc")
        .arg(command)
        .current_dir(&config.workspace)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| format!("could not start proot: {error}"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or("could not capture command stdout")?;
    let stderr = child
        .stderr
        .take()
        .ok_or("could not capture command stderr")?;
    let stdout_task = tokio::spawn(read_limited(stdout, MAX_TOOL_OUTPUT));
    let stderr_task = tokio::spawn(read_limited(stderr, MAX_TOOL_OUTPUT));

    let status = match timeout(Duration::from_secs(90), child.wait()).await {
        Ok(result) => result.map_err(|error| format!("could not wait for command: {error}"))?,
        Err(_) => {
            let _ = child.kill().await;
            return Err("Command timed out after 90 seconds.".to_owned());
        }
    };
    let stdout = stdout_task
        .await
        .map_err(|error| format!("stdout reader failed: {error}"))?
        .map_err(|error| format!("could not read stdout: {error}"))?;
    let stderr = stderr_task
        .await
        .map_err(|error| format!("stderr reader failed: {error}"))?
        .map_err(|error| format!("could not read stderr: {error}"))?;
    Ok(format!(
        "exit status: {}\nstdout:\n{}\nstderr:\n{}",
        status
            .code()
            .map_or_else(|| "terminated".to_owned(), |code| code.to_string()),
        String::from_utf8_lossy(&stdout),
        String::from_utf8_lossy(&stderr)
    ))
}

async fn read_limited<R>(mut reader: R, max_bytes: usize) -> std::io::Result<Vec<u8>>
where
    R: AsyncRead + Unpin,
{
    let mut captured = Vec::new();
    let mut chunk = [0_u8; 4096];
    loop {
        let count = reader.read(&mut chunk).await?;
        if count == 0 {
            break;
        }
        let remaining = max_bytes.saturating_sub(captured.len());
        captured.extend_from_slice(&chunk[..count.min(remaining)]);
    }
    if captured.len() == max_bytes {
        captured.extend_from_slice(b"\n[output truncated]");
    }
    Ok(captured)
}

async fn run_git(config: &Config, args: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .args(args)
        .current_dir(&config.workspace)
        .output()
        .await
        .map_err(|error| format!("could not start git: {error}"))?;
    let result = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    if output.status.success() {
        Ok(result)
    } else {
        Err(format!("git exited with {}: {result}", output.status))
    }
}

async fn read_file(config: &Config, requested: &str) -> Result<String, String> {
    let path = resolve_path(&config.workspace, requested);
    let canonical = path
        .canonicalize()
        .map_err(|error| format!("cannot resolve file {}: {error}", path.display()))?;
    if !canonical.starts_with(&config.workspace) {
        return Err("Read denied: path is outside the configured workspace.".to_owned());
    }
    let file = fs::File::open(&canonical)
        .await
        .map_err(|error| format!("cannot open file: {error}"))?;
    let mut bytes = Vec::new();
    file.take((MAX_FILE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .await
        .map_err(|error| format!("cannot read file: {error}"))?;
    if bytes.len() > MAX_FILE_BYTES {
        bytes.truncate(MAX_FILE_BYTES);
        bytes.extend_from_slice(b"\n[content truncated at 64 KiB]");
    }
    String::from_utf8(bytes).map_err(|error| format!("file is not UTF-8: {error}"))
}

async fn write_file(config: &Config, requested: &str, content: &str) -> Result<String, String> {
    if content.len() > MAX_FILE_WRITE_BYTES {
        return Err("Write denied: file content exceeds the 256 KiB limit.".to_owned());
    }
    let path = resolve_path(&config.workspace, requested);
    let parent = path
        .parent()
        .ok_or_else(|| "file path has no parent directory".to_owned())?
        .canonicalize()
        .map_err(|error| format!("cannot resolve parent directory: {error}"))?;
    if !parent.starts_with(&config.workspace) {
        return Err("Write denied: path is outside the configured workspace.".to_owned());
    }
    let file_name = path
        .file_name()
        .ok_or_else(|| "file path has no file name".to_owned())?;
    let destination = parent.join(file_name);
    let destination = match fs::symlink_metadata(&destination).await {
        Ok(_) => {
            let resolved = destination
                .canonicalize()
                .map_err(|error| format!("cannot resolve destination: {error}"))?;
            if !resolved.starts_with(&config.workspace) {
                return Err("Write denied: destination resolves outside workspace.".to_owned());
            }
            resolved
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => destination,
        Err(error) => return Err(format!("cannot inspect destination: {error}")),
    };
    fs::write(&destination, content)
        .await
        .map_err(|error| format!("cannot write file: {error}"))?;
    Ok(format!(
        "Wrote {} bytes to {}",
        content.len(),
        destination.display()
    ))
}

fn resolve_path(workspace: &FsPath, requested: &str) -> PathBuf {
    let path = PathBuf::from(requested);
    if path.is_absolute() {
        path
    } else {
        workspace.join(path)
    }
}

async fn fetch_url(raw_url: &str) -> Result<String, String> {
    let url = Url::parse(raw_url).map_err(|error| format!("invalid URL: {error}"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("Only HTTP and HTTPS URLs are allowed.".to_owned());
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("URLs containing credentials are not allowed.".to_owned());
    }
    let host = url
        .host_str()
        .ok_or_else(|| "URL has no host".to_owned())?
        .to_owned();
    let port = url
        .port_or_known_default()
        .ok_or_else(|| "URL has no valid port".to_owned())?;
    let addresses: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), port))
        .await
        .map_err(|error| format!("DNS lookup failed: {error}"))?
        .collect();
    if addresses.is_empty() || addresses.iter().any(|address| !is_public_ip(address.ip())) {
        return Err("URL resolves to a local or non-public IP address.".to_owned());
    }
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none());
    if host.parse::<IpAddr>().is_err() {
        builder = builder.resolve_to_addrs(&host, &addresses);
    }
    let pinned_client = builder
        .build()
        .map_err(|error| format!("could not configure safe web client: {error}"))?;
    let response = pinned_client
        .get(url)
        .send()
        .await
        .map_err(|error| format!("web request failed: {error}"))?;
    if response.status().is_redirection() {
        return Err("Redirects are disabled for web fetch.".to_owned());
    }
    if !response.status().is_success() {
        return Err(format!("web server returned {}", response.status()));
    }
    if response
        .content_length()
        .is_some_and(|length| length > MAX_WEB_BYTES as u64)
    {
        return Err("Web response exceeds the 256 KiB limit.".to_owned());
    }
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| format!("failed reading web response: {error}"))?;
        if body.len() + chunk.len() > MAX_WEB_BYTES {
            return Err("Web response exceeds the 256 KiB limit.".to_owned());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&body).into_owned())
}

fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let octets = ip.octets();
            !(ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_broadcast()
                || ip.is_unspecified()
                || ip.is_multicast()
                || octets[0] == 0
                || (octets[0] == 100 && (64..=127).contains(&octets[1]))
                || (octets[0] == 192 && octets[1] == 0)
                || (octets[0] == 192 && octets[1] == 2)
                || (octets[0] == 198 && (octets[1] == 18 || octets[1] == 19))
                || (octets[0] == 198 && octets[1] == 51 && octets[2] == 100)
                || (octets[0] == 203 && octets[1] == 0 && octets[2] == 113)
                || octets[0] >= 240)
        }
        IpAddr::V6(ip) => {
            if let Some(mapped) = ip.to_ipv4_mapped() {
                return is_public_ip(IpAddr::V4(mapped));
            }
            !(ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_unique_local()
                || ip.is_unicast_link_local()
                || ip.is_multicast())
        }
    }
}

fn truncate(value: &str, max_chars: usize) -> String {
    let mut chars = value.chars();
    let prefix: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{prefix}…")
    } else {
        prefix
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_non_public_web_destinations() {
        for ip in [
            "127.0.0.1",
            "10.0.0.1",
            "169.254.1.1",
            "192.0.2.1",
            "100.64.0.1",
            "::1",
            "fc00::1",
            "fe80::1",
        ] {
            assert!(!is_public_ip(ip.parse().unwrap()), "{ip}");
        }
        assert!(is_public_ip("8.8.8.8".parse().unwrap()));
        assert!(is_public_ip("2001:4860:4860::8888".parse().unwrap()));
    }

    #[test]
    fn resolves_relative_paths_under_workspace() {
        let path = resolve_path(FsPath::new("/tmp/workspace"), "src/main.rs");
        assert_eq!(path, PathBuf::from("/tmp/workspace/src/main.rs"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rejects_writes_through_dangling_symlinks() {
        use std::os::unix::fs::symlink;

        let base = env::temp_dir().join(format!("agentmobile-test-{}", Uuid::new_v4()));
        let workspace = base.join("workspace");
        let outside = base.join("outside.txt");
        std_fs::create_dir_all(&workspace).unwrap();
        symlink(&outside, workspace.join("escape")).unwrap();
        let config = Config {
            workspace: workspace.canonicalize().unwrap(),
            base_url: String::new(),
            model: String::new(),
            api_key: String::new(),
            proot_bin: String::new(),
            proot_rootfs: None,
        };

        let result = write_file(&config, "escape", "must not be written").await;
        assert!(result.is_err());
        assert!(!outside.exists());
        std_fs::remove_dir_all(base).unwrap();
    }

    #[tokio::test]
    async fn read_file_only_allows_workspace_files() {
        let base = env::temp_dir().join(format!("agentmobile-read-test-{}", Uuid::new_v4()));
        let workspace = base.join("workspace");
        let home = base.join("home");
        std_fs::create_dir_all(&workspace).unwrap();
        std_fs::create_dir_all(&home).unwrap();
        fs::write(workspace.join("note.txt"), "workspace content")
            .await
            .unwrap();
        fs::write(home.join("credentials.txt"), "private content")
            .await
            .unwrap();
        let config = Config {
            workspace: workspace.canonicalize().unwrap(),
            base_url: String::new(),
            model: String::new(),
            api_key: String::new(),
            proot_bin: String::new(),
            proot_rootfs: None,
        };

        assert_eq!(
            read_file(&config, "note.txt").await.unwrap(),
            "workspace content"
        );
        assert!(read_file(&config, home.join("credentials.txt").to_str().unwrap())
            .await
            .is_err());
        std_fs::remove_dir_all(base).unwrap();
    }

    #[tokio::test]
    async fn approval_records_the_decision_and_rejects_repeats() {
        let id = Uuid::new_v4();
        let action_id = "action-1".to_owned();
        let record = Arc::new(RunRecord {
            state: Mutex::new(RunState {
                status: "awaiting_approval".to_owned(),
                messages: Vec::new(),
                events: vec![json!({
                    "type": "tool_pending",
                    "action_id": action_id,
                    "arguments": {},
                })],
                pending: Some(PendingAction {
                    action_id: action_id.clone(),
                    tool_call_id: "call-1".to_owned(),
                    name: "git_status".to_owned(),
                    arguments: json!({}),
                    approved: None,
                }),
                error: None,
            }),
            approval_changed: Notify::new(),
        });
        let state = AppState {
            config: Config {
                workspace: PathBuf::from("/tmp/workspace"),
                base_url: String::new(),
                model: String::new(),
                api_key: String::new(),
                proot_bin: String::new(),
                proot_rootfs: None,
            },
            client: reqwest::Client::new(),
            runs: Arc::new(Mutex::new(HashMap::from([(id, record.clone())]))),
        };
        let approval = Json(ApprovalRequest {
            action_id: action_id.clone(),
            approved: true,
        });

        let response = approve_action(State(state.clone()), Path(id), approval)
            .await
            .unwrap();
        assert_eq!(response.0.events[0]["type"], "tool_decided");
        assert_eq!(response.0.events[0]["approved"], true);
        assert_eq!(
            record.state.lock().await.pending.as_ref().unwrap().approved,
            Some(true)
        );

        let duplicate = approve_action(
            State(state),
            Path(id),
            Json(ApprovalRequest {
                action_id,
                approved: false,
            }),
        )
        .await;
        assert!(duplicate.is_err());
    }
}
