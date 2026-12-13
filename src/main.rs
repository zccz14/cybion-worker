use std::{
    fs::{self, OpenOptions},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::StreamExt;
use reqwest::{Client, header};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sysinfo::System;
use tokio::process::Command;
use tokio::sync::watch;

mod candidates;
mod delivery;
mod process;
mod self_update;
mod setup;

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
// Liveness bounds for the Controller event stream; the body itself stays unbounded.
const EVENT_HEADERS_TIMEOUT: Duration = Duration::from_secs(60);
const EVENT_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(60);
const TOOL_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const MAX_TOOL_OUTPUT_BYTES: usize = 2 * 1024 * 1024;
const MAX_VIEW_IMAGE_BYTES: usize = 4 * 1024 * 1024;
// Switch entries after this many consecutive failed reconnects, and re-check
// which entry is best this often while the task channel is healthy.
const FAILURES_BEFORE_SWITCH: u32 = 3;
const REPROBE_INTERVAL: Duration = Duration::from_secs(30 * 60);

#[derive(Clone, Serialize, Deserialize)]
struct WorkerConfig {
    controller_url: String,
    /// Ordered entries this Worker may connect through. Absent from files
    /// written by versions that only knew a single `controller_url`.
    #[serde(default)]
    controller_urls: Vec<String>,
    user_id: String,
    machine_id: String,
    access_token: String,
}

#[derive(Deserialize)]
struct ToolCall {
    id: String,
    thread_id: String,
    name: String,
    arguments: Value,
}

#[derive(Serialize)]
struct Heartbeat {
    hostname: String,
    version: &'static str,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "cybion_worker=info".to_owned()),
        )
        .compact()
        .init();
    let command = parse_command()?;
    match command {
        WorkerCommand::Run { config, background } => {
            let lock = setup::lock(&config)?;
            let loaded = setup::load_or_pair(&config).await?;
            if background {
                drop(lock);
                launch_background(config).await
            } else {
                let installed = run(loaded, &config).await?;
                drop(lock);
                if let Err(error) = launch_background_at(installed.clone(), config.clone()).await {
                    self_update::rollback(&installed)?;
                    launch_background_at(installed, config).await?;
                    return Err(
                        error.context("Upgrade startup failed; previous executable restored")
                    );
                }
                Ok(())
            }
        }
        WorkerCommand::Status(config) => setup::status(&config).await,
        WorkerCommand::Doctor(config) => setup::doctor(&config).await,
        WorkerCommand::Help => {
            println!(
                "Cybion Worker {}\n\ncybion-worker [run] [--background] [--config PATH]\n  First run opens browser authorization; existing configuration is preserved.\ncybion-worker status [--config PATH]\ncybion-worker doctor [--config PATH]\ncybion-worker config-path\n\nBackground mode does not install login/startup persistence.\nTo disconnect, remove this device in Cybion. To re-pair, stop the process and move the config aside first.",
                env!("CARGO_PKG_VERSION")
            );
            Ok(())
        }
        WorkerCommand::ConfigPath => {
            println!("{}", default_config_path()?.display());
            Ok(())
        }
    }
}

enum WorkerCommand {
    Run { config: PathBuf, background: bool },
    ConfigPath,
    Status(PathBuf),
    Doctor(PathBuf),
    Help,
}

fn parse_command() -> Result<WorkerCommand> {
    let mut arguments = std::env::args_os().skip(1);
    match arguments.next() {
        None => parse_run_arguments(arguments),
        Some(argument) if argument == "run" => parse_run_arguments(arguments),
        Some(argument) if argument == "--help" || argument == "help" || argument == "--version" => {
            Ok(WorkerCommand::Help)
        }
        Some(argument) if argument == "status" || argument == "doctor" => {
            let WorkerCommand::Run { config, background } = parse_run_arguments(arguments)? else {
                unreachable!()
            };
            ensure!(!background, "status/doctor do not accept --background");
            Ok(if argument == "status" {
                WorkerCommand::Status(config)
            } else {
                WorkerCommand::Doctor(config)
            })
        }
        Some(argument) if argument == "config-path" => {
            ensure!(
                arguments.next().is_none(),
                "config-path accepts no arguments"
            );
            Ok(WorkerCommand::ConfigPath)
        }
        Some(argument) => bail!("unknown command: {}", argument.to_string_lossy()),
    }
}

fn parse_run_arguments(
    mut arguments: impl Iterator<Item = std::ffi::OsString>,
) -> Result<WorkerCommand> {
    let mut config = default_config_path()?;
    let mut background = false;
    while let Some(argument) = arguments.next() {
        if argument == "--background" {
            background = true;
        } else if argument == "--config" {
            config = arguments
                .next()
                .map(PathBuf::from)
                .context("--config requires a path")?;
        } else {
            bail!("unknown argument: {}", argument.to_string_lossy());
        }
    }
    Ok(WorkerCommand::Run { config, background })
}

fn default_config_path() -> Result<PathBuf> {
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .context("cannot determine the current user's home directory")?;
    Ok(PathBuf::from(home).join(".cybion").join("worker.toml"))
}

fn load_config(path: &Path) -> Result<WorkerConfig> {
    let content =
        fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))?;
    let config: WorkerConfig = toml::from_str(&content)
        .with_context(|| format!("{} is not valid TOML", path.display()))?;
    let controller_url = config.controller_url.trim_end_matches('/');
    let parsed = url::Url::parse(controller_url).context("controller_url must be an HTTPS URL")?;
    ensure!(
        parsed.scheme() == "https" || parsed.host_str() == Some("localhost"),
        "controller_url must use HTTPS"
    );
    ensure!(!config.user_id.trim().is_empty(), "user_id is required");
    ensure!(
        config.user_id.len() <= 128
            && config
                .user_id
                .bytes()
                .all(|value| value.is_ascii_alphanumeric() || matches!(value, b'-' | b'.')),
        "user_id contains unsupported characters"
    );
    ensure!(
        !config.machine_id.trim().is_empty(),
        "machine_id is required"
    );
    ensure!(
        !config.access_token.trim().is_empty(),
        "access_token is required"
    );
    // Every entry the Worker may use has to be valid, not just the primary.
    candidates::resolve_candidates(controller_url, &config.controller_urls)?;
    Ok(WorkerConfig {
        controller_url: controller_url.to_owned(),
        ..config
    })
}

async fn launch_background(config: PathBuf) -> Result<()> {
    let executable = std::env::current_exe().context("cannot determine the Worker executable")?;
    launch_background_at(executable, config).await
}

async fn launch_background_at(executable: PathBuf, config: PathBuf) -> Result<()> {
    let log_path = config
        .parent()
        .context("config path has no parent")?
        .join("worker.log");
    if let Some(parent) = log_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)?;
    let error_log = log.try_clone()?;
    let mut command = std::process::Command::new(executable);
    command
        .arg("run")
        .arg("--config")
        .arg(&config)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(error_log));
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(process::DETACHED_PROCESS | process::CREATE_NO_WINDOW);
    }
    let mut child = command
        .spawn()
        .context("could not start the background Worker")?;
    for _ in 0..150 {
        if let Some(status) = child.try_wait()? {
            bail!("Worker exited ({status}); inspect {}", log_path.display());
        }
        if let Ok(content) = fs::read(setup::ready_path(&config))
            && let Ok(status) = serde_json::from_slice::<Value>(&content)
            && status["pid"].as_u64() == Some(u64::from(child.id()))
        {
            println!(
                "Worker connected in the background (PID {}). Logs: {}\nNot configured for automatic startup; use your OS service manager if needed.",
                child.id(),
                log_path.display()
            );
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!(
        "Worker started in the background (PID {}), still connecting. Logs: {}",
        child.id(),
        log_path.display()
    );
    Ok(())
}

async fn run(config: WorkerConfig, config_path: &Path) -> Result<PathBuf> {
    let client = Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(600))
        .user_agent(format!("cybion-worker/{}", env!("CARGO_PKG_VERSION")))
        .build()?;
    // The event stream outlives the 600s total timeout; its per-chunk idle timeout owns liveness.
    let stream_client = Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .user_agent(format!("cybion-worker/{}", env!("CARGO_PKG_VERSION")))
        .build()?;
    let delivery = Arc::new(delivery::DeliveryState::new());
    let selector = candidates::Selector::new(candidates::resolve_candidates(
        &config.controller_url,
        &config.controller_urls,
    )?)?;
    // Connect through whichever entry actually answers, so a blocked or slower
    // entry never becomes the one this device is stuck with.
    candidates::choose(&client, &selector).await;
    let reporting_client = client.clone();
    let reporting_config = config.clone();
    let reporting_selector = selector.clone();
    let reporting_boot = delivery.boot_id.clone();
    let reporting = tokio::spawn(async move {
        loop {
            if let Err(error) = report_liveness_for_boot(
                &reporting_client,
                &reporting_config,
                &reporting_selector,
                &reporting_boot,
            )
            .await
            {
                tracing::warn!(%error, "Worker liveness report failed");
            }
            tokio::time::sleep(HEARTBEAT_INTERVAL).await;
        }
    });
    // Networks change under a long-lived process, so re-measure periodically
    // instead of trusting the entry that won at startup.
    let reprobe_client = client.clone();
    let reprobe_selector = selector.clone();
    let reprobe = tokio::spawn(async move {
        loop {
            tokio::time::sleep(REPROBE_INTERVAL).await;
            candidates::rebalance(&reprobe_client, &reprobe_selector).await;
        }
    });
    let mut failures = 0;
    let outcome = loop {
        match event_session_ready(
            &stream_client,
            &config,
            &selector,
            Some(config_path),
            delivery.clone(),
            EVENT_HEADERS_TIMEOUT,
            EVENT_HEARTBEAT_TIMEOUT,
        )
        .await
        {
            Ok(Some(upgrade)) => {
                delivery.wait_idle().await;
                let result = async {
                    self_update::report(
                        &client,
                        &config,
                        &selector,
                        &delivery.boot_id,
                        &upgrade,
                        "installing",
                        None,
                    )
                    .await?;
                    let installed =
                        self_update::install(&client, selector.current().base(), &upgrade.version)
                            .await?;
                    Ok::<_, anyhow::Error>(installed)
                }
                .await;
                match result {
                    Ok(installed) => break Ok(installed),
                    Err(error) => {
                        tracing::warn!(%error, "Worker upgrade failed; current executable retained");
                        if let Err(report_error) = self_update::report(
                            &client,
                            &config,
                            &selector,
                            &delivery.boot_id,
                            &upgrade,
                            "failed",
                            Some(error.to_string()),
                        )
                        .await
                        {
                            break Err(report_error);
                        }
                    }
                }
                failures = 0;
            }
            Ok(None) => failures = 0,
            Err(error) => {
                if !delivery::retryable(&error) {
                    break Err(error.context(
                        "Worker connection rejected; inspect configuration or re-pair this device",
                    ));
                }
                tracing::warn!(%error, "Worker event stream ended; reconnecting");
                failures += 1;
                if failures % FAILURES_BEFORE_SWITCH == 0 && selector.len() > 1 {
                    let next = selector.advance();
                    tracing::warn!(
                        entry = next.base(),
                        "Worker could not reconnect; failing over to the next controller entry"
                    );
                }
            }
        }
        tokio::time::sleep(delivery::retry_delay(failures)).await;
    };
    reporting.abort();
    reprobe.abort();
    outcome
}

async fn report_liveness(
    client: &Client,
    config: &WorkerConfig,
    selector: &Arc<candidates::Selector>,
) -> Result<()> {
    report_liveness_for_boot(client, config, selector, "").await
}

async fn report_liveness_for_boot(
    client: &Client,
    config: &WorkerConfig,
    selector: &Arc<candidates::Selector>,
    boot_id: &str,
) -> Result<()> {
    let base = worker_url(selector.current().base(), config);
    let hostname = System::host_name().unwrap_or_else(|| "cybion-worker".to_owned());
    request(
        client,
        config,
        client
            .post(format!("{base}/heartbeat"))
            .header(delivery::BOOT_HEADER, boot_id)
            .timeout(Duration::from_secs(15))
            .json(&Heartbeat {
                hostname,
                version: env!("CARGO_PKG_VERSION"),
            }),
    )
    .await?;
    request(
        client,
        config,
        client
            .post(format!("{base}/resources"))
            .header(delivery::BOOT_HEADER, boot_id)
            .timeout(Duration::from_secs(15))
            .json(&resources()),
    )
    .await?;
    Ok(())
}

fn resources() -> Value {
    let mut system = System::new_all();
    system.refresh_cpu_usage();
    system.refresh_memory();
    json!({
        "logical_cpus": system.cpus().len(),
        "cpu_usage_percent": system.global_cpu_usage(),
        "memory_used_bytes": system.used_memory(),
        "memory_total_bytes": system.total_memory(),
    })
}

/// A selector over the configured entries, for tests that drive one session.
#[cfg(test)]
fn test_selector(config: &WorkerConfig) -> Arc<candidates::Selector> {
    candidates::Selector::new(
        candidates::resolve_candidates(&config.controller_url, &config.controller_urls)
            .expect("test entries"),
    )
    .expect("test selector")
}

#[cfg(test)]
async fn event_session(client: &Client, config: &WorkerConfig) -> Result<()> {
    event_session_ready(
        client,
        config,
        &test_selector(config),
        None,
        Arc::new(delivery::DeliveryState::new()),
        EVENT_HEADERS_TIMEOUT,
        EVENT_HEARTBEAT_TIMEOUT,
    )
    .await
    .map(|_| ())
}

async fn event_session_ready(
    client: &Client,
    config: &WorkerConfig,
    selector: &Arc<candidates::Selector>,
    ready: Option<&Path>,
    delivery: Arc<delivery::DeliveryState>,
    headers_timeout: Duration,
    heartbeat_timeout: Duration,
) -> Result<Option<self_update::Upgrade>> {
    // A session keeps the entry it was opened through; a switch closes it and
    // the caller reconnects through the new entry.
    let base = worker_url(selector.current().base(), config);
    let mut switch = selector.subscribe();
    let response = tokio::time::timeout(
        headers_timeout,
        client
            .get(format!("{base}/events"))
            .header(delivery::BOOT_HEADER, &delivery.boot_id)
            .header("x-cybion-worker-version", env!("CARGO_PKG_VERSION"))
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", config.access_token),
            )
            .send(),
    )
    .await
    .context("Worker event stream headers timeout")??
    .error_for_status()?;
    let mut stream = response.bytes_stream();
    let mut buffer = Vec::new();
    let mut ready = ready;
    let mut last_event = Instant::now();
    loop {
        let chunk = tokio::select! {
            // A switch must take effect without waiting for the next chunk.
            switched = switch.changed() => {
                if switched.is_err() {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                tracing::info!(
                    entry = selector.current().base(),
                    "Controller entry switched; reopening the task channel"
                );
                return Ok(None);
            }
            chunk = tokio::time::timeout(Duration::from_secs(45), stream.next()) => {
                chunk.context("Worker event stream idle timeout")?
            }
        };
        let Some(chunk) = chunk else { return Ok(None) };
        buffer.extend_from_slice(&chunk?);
        while let Some((separator, width)) = delivery::frame_end(&buffer) {
            if let Some(path) = ready.take() {
                setup::mark_ready(path)?;
            }
            let event =
                String::from_utf8(buffer[..separator].to_vec()).context("invalid event UTF-8")?;
            buffer.drain(..separator + width);
            // Application events carry an `event:` line; keep-alive comments must not
            // refresh this clock, or a stalled generator could drip forever behind them.
            if event.lines().any(|line| line.starts_with("event:")) {
                last_event = Instant::now();
            }
            if let Some(upgrade) = self_update::parse_event(&event)? {
                ensure!(
                    upgrade.boot_id == delivery.boot_id,
                    "upgrade addressed to another Worker process"
                );
                return Ok(Some(upgrade));
            }
            if let Some(call) = parse_sse_call(&event)? {
                spawn_receipt(client, config, selector, &delivery, &call);
                if !delivery.admit(&call)? {
                    continue;
                }
                let cancel = delivery.watch_cancel(&call.id);
                let client = client.clone();
                let config = config.clone();
                let selector = selector.clone();
                let delivery = delivery.clone();
                tokio::spawn(async move {
                    let call_id = call.id.clone();
                    if let Err(error) = execute_and_submit(
                        &client,
                        &config,
                        &selector,
                        call,
                        cancel,
                        &delivery.boot_id,
                    )
                    .await
                    {
                        tracing::warn!(%call_id, %error, "Worker result submission permanently rejected");
                    }
                    delivery.release(&call_id);
                    delivery.finished();
                });
            } else if let Some(cancelled) = parse_sse_cancel(&event)? {
                delivery.cancel(&cancelled);
            }
        }
        ensure!(
            last_event.elapsed() < heartbeat_timeout,
            "Worker event stream heartbeat timeout"
        );
    }
}

fn call_category(name: &str) -> &'static str {
    if name == "diagnostics" {
        "checks"
    } else {
        "calls"
    }
}

/// Confirms delivery to the Controller for every received call, duplicates
/// included, and retries the receipt like a result upload. `begin`/`finished`
/// keep the post inside the upgrade drain window.
fn spawn_receipt(
    client: &Client,
    config: &WorkerConfig,
    selector: &Arc<candidates::Selector>,
    delivery: &Arc<delivery::DeliveryState>,
    call: &ToolCall,
) {
    let path = format!("/{}/{}/received", call_category(&call.name), call.id);
    let call_id = call.id.clone();
    let client = client.clone();
    let config = config.clone();
    let selector = selector.clone();
    let delivery = delivery.clone();
    delivery.begin();
    tokio::spawn(async move {
        match delivery::post_until_confirmed(
            &client,
            &config,
            &selector,
            &path,
            &delivery.boot_id,
            &json!({}),
        )
        .await
        {
            Ok(()) => tracing::info!(call_id = %call_id, "Worker receipt submitted"),
            Err(error) => {
                tracing::warn!(call_id = %call_id, %error, "Worker receipt submission permanently rejected");
            }
        }
        delivery.finished();
    });
}

fn sse_event(event: &str) -> (&str, String) {
    let mut event_name = "message";
    let mut data = String::new();
    for line in event.lines() {
        if let Some(value) = line.strip_prefix("event:") {
            event_name = value.trim();
        } else if let Some(value) = line.strip_prefix("data:") {
            data.push_str(value.trim_start());
        }
    }
    (event_name, data)
}

fn parse_sse_call(event: &str) -> Result<Option<ToolCall>> {
    let (event_name, data) = sse_event(event);
    if event_name != "tool_call" {
        return Ok(None);
    }
    Ok(Some(
        serde_json::from_str(&data).context("Worker received malformed tool_call")?,
    ))
}

fn parse_sse_cancel(event: &str) -> Result<Option<String>> {
    let (event_name, data) = sse_event(event);
    if event_name != "cancel" {
        return Ok(None);
    }
    let payload: Value = serde_json::from_str(&data).context("Worker received malformed cancel")?;
    Ok(Some(
        payload["id"]
            .as_str()
            .context("cancel event without a call id")?
            .to_owned(),
    ))
}

async fn execute_and_submit(
    client: &Client,
    config: &WorkerConfig,
    selector: &Arc<candidates::Selector>,
    call: ToolCall,
    mut cancel: watch::Receiver<bool>,
    boot_id: &str,
) -> Result<()> {
    tracing::info!(call_id = %call.id, thread_id = %call.thread_id, tool = %call.name, "Worker executing tool call");
    let result = if *cancel.borrow() {
        Err(anyhow::anyhow!("Call cancelled by the Controller"))
    } else {
        execute_call(&call, &mut cancel).await
    };
    let (failed, result) = match result {
        Ok(result) => (false, result),
        Err(error) => (true, json!({"error":error.to_string()})),
    };
    tracing::info!(call_id = %call.id, thread_id = %call.thread_id, tool = %call.name, failed, "Worker tool call finished");
    let path = format!("/{}/{}/result", call_category(&call.name), call.id);
    delivery::post_until_confirmed(
        client,
        config,
        selector,
        &path,
        boot_id,
        &json!({"result":result,"failed":failed}),
    )
    .await?;
    tracing::info!(call_id = %call.id, "Worker result submitted");
    Ok(())
}

async fn request(
    _client: &Client,
    config: &WorkerConfig,
    request: reqwest::RequestBuilder,
) -> Result<()> {
    request
        .header(
            header::AUTHORIZATION,
            format!("Bearer {}", config.access_token),
        )
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

fn worker_url(base: &str, config: &WorkerConfig) -> String {
    format!(
        "{base}/worker/v1/users/{}/workers/{}",
        config.user_id, config.machine_id
    )
}

async fn execute_call(call: &ToolCall, cancel: &mut watch::Receiver<bool>) -> Result<Value> {
    match call.name.as_str() {
        "diagnostics" => Ok(setup::diagnostics().await),
        "bash" => bash(&call.arguments, cancel).await,
        "view_image" => view_image(&call.arguments).await,
        unknown => bail!("unsupported Worker tool: {unknown}"),
    }
}

async fn bash(arguments: &Value, cancel: &mut watch::Receiver<bool>) -> Result<Value> {
    let command = required_string(arguments, "command")?;
    let timeout = bash_timeout(arguments)?;
    let envs = bash_env(arguments)?;
    let mut process = if cfg!(windows) {
        let mut process = Command::new("cmd");
        process.args(["/C", command]);
        process
    } else {
        let mut process = Command::new("/bin/sh");
        process.args(["-lc", command]);
        process
    };
    process.envs(envs);
    let output = process::output(process, timeout, "Bash command", cancel).await?;
    Ok(command_output(
        output.status.code(),
        &output.stdout,
        &output.stderr,
    ))
}

fn bash_env(arguments: &Value) -> Result<Vec<(&str, &str)>> {
    let Some(value) = arguments.get("env") else {
        return Ok(Vec::new());
    };
    let map = value
        .as_object()
        .context("env must be a JSON object mapping string keys to string values")?;
    let mut envs = Vec::with_capacity(map.len());
    for (key, raw) in map {
        ensure!(
            !key.is_empty() && !key.contains('=') && !key.contains('\0'),
            "env key must be non-empty and cannot contain '=' or NUL"
        );
        let val = raw
            .as_str()
            .with_context(|| format!("env value for '{key}' must be a string"))?;
        ensure!(
            !val.contains('\0'),
            "env value for '{key}' cannot contain NUL"
        );
        envs.push((key.as_str(), val));
    }
    Ok(envs)
}

// The command timeout runs from execution start; the controller dispatches the
// call only after any delay_seconds wait, so that wait never counts.
fn bash_timeout(arguments: &Value) -> Result<Duration> {
    let Some(value) = arguments.get("timeout_seconds") else {
        return Ok(TOOL_TIMEOUT);
    };
    let seconds = value
        .as_u64()
        .filter(|seconds| *seconds >= 1)
        .context("timeout_seconds must be a positive number of seconds")?;
    Ok(Duration::from_secs(seconds))
}

/// Reads one image file into the conversation. The Controller stores the bytes
/// as an object and replays them as an `input_image`; the result carries an
/// explicit `media_type`, so neither side classifies images by content shape.
async fn view_image(arguments: &Value) -> Result<Value> {
    let path = required_string(arguments, "path")?;
    let bytes = tokio::fs::read(path)
        .await
        .with_context(|| format!("view_image cannot read {path}"))?;
    ensure!(
        bytes.len() <= MAX_VIEW_IMAGE_BYTES,
        "view_image supports images up to 4 MiB, but {path} is {} bytes; resize it first",
        bytes.len()
    );
    let media_type = image_media_type(&bytes)
        .with_context(|| format!("{path} is not a PNG, JPEG, WebP, or GIF image"))?;
    Ok(json!({"data": STANDARD.encode(&bytes), "media_type": media_type}))
}

/// The whitelisted image formats, recognized by magic number only: PNG, JPEG,
/// GIF, WebP.
fn image_media_type(bytes: &[u8]) -> Option<&'static str> {
    const PNG: &[u8] = b"\x89PNG\r\n\x1a\n";
    if bytes.starts_with(PNG) {
        return Some("image/png");
    }
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some("image/jpeg");
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some("image/gif");
    }
    if bytes.starts_with(b"RIFF") && bytes.len() >= 12 && &bytes[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    None
}

fn required_string<'a>(arguments: &'a Value, key: &str) -> Result<&'a str> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .with_context(|| format!("{key} is required"))
}

fn command_output(code: Option<i32>, stdout: &[u8], stderr: &[u8]) -> Value {
    json!({
        "exit_code": code,
        "stdout": limited_output(stdout),
        "stderr": limited_output(stderr),
    })
}

fn limited_output(value: &[u8]) -> String {
    let value = &value[..value.len().min(MAX_TOOL_OUTPUT_BYTES)];
    String::from_utf8_lossy(value).to_string()
}

#[cfg(test)]
mod dispatch_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_api_config_without_any_local_database() {
        let config: WorkerConfig = toml::from_str(
            r#"controller_url = "https://cybion.ntnl.io"
user_id = "auth-user"
machine_id = "machine"
access_token = "secret""#,
        )
        .unwrap();
        assert_eq!(config.controller_url, "https://cybion.ntnl.io");
        assert!(!std::any::type_name::<WorkerConfig>().contains("sqlite"));
    }

    #[test]
    fn parses_tool_call_and_cancel_sse_events() {
        assert!(
            parse_sse_call("event: heartbeat\ndata: {}\n")
                .unwrap()
                .is_none()
        );
        let call = parse_sse_call("event: tool_call\ndata: {\"id\":\"call\",\"thread_id\":\"thread\",\"name\":\"bash\",\"arguments\":{\"command\":\"pwd\"}}\n").unwrap().unwrap();
        assert_eq!(call.name, "bash");
        assert_eq!(
            parse_sse_cancel("event: cancel\ndata: {\"id\":\"call-1\"}\n").unwrap(),
            Some("call-1".to_owned())
        );
        assert!(
            parse_sse_cancel("event: tool_call\ndata: {}\n")
                .unwrap()
                .is_none()
        );
        assert!(
            self_update::parse_event("event: cancel\ndata: {\"id\":\"call-1\"}\n")
                .unwrap()
                .is_none()
        );
        assert!(parse_sse_cancel("event: cancel\ndata: {}\n").is_err());
    }

    #[test]
    fn supports_the_cloud_worker_protocol_paths() {
        let config = WorkerConfig {
            controller_url: "https://cybion.ntnl.io".to_owned(),
            controller_urls: Vec::new(),
            user_id: "auth-user".to_owned(),
            machine_id: "worker".to_owned(),
            access_token: "token".to_owned(),
        };
        assert_eq!(
            worker_url(&config.controller_url, &config),
            "https://cybion.ntnl.io/worker/v1/users/auth-user/workers/worker"
        );
    }

    #[test]
    fn bash_timeout_seconds_default_and_validation() {
        assert_eq!(bash_timeout(&json!({})).unwrap(), TOOL_TIMEOUT);
        assert_eq!(
            bash_timeout(&json!({"timeout_seconds": 3600})).unwrap(),
            Duration::from_secs(3600)
        );
        for invalid in [json!(0), json!(-1), json!(1.5), json!("600")] {
            assert!(bash_timeout(&json!({"timeout_seconds": invalid})).is_err());
        }
    }

    fn long_running_command() -> &'static str {
        if cfg!(windows) {
            "ping -n 30 127.0.0.1"
        } else {
            "sleep 30"
        }
    }

    #[tokio::test]
    async fn bash_timeout_kills_a_command_that_exceeds_it() {
        let (_cancel, mut receiver) = watch::channel(false);
        let started = std::time::Instant::now();
        let error = bash(
            &json!({"command": long_running_command(), "timeout_seconds": 1}),
            &mut receiver,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("timed out"), "{error}");
        assert!(
            started.elapsed() < Duration::from_secs(8),
            "the timeout must kill the command before it finishes"
        );
    }

    #[tokio::test]
    async fn bash_stops_when_the_controller_cancels_it() {
        let (sender, mut receiver) = watch::channel(false);
        let started = std::time::Instant::now();
        let running = tokio::spawn(async move {
            bash(
                &json!({"command": long_running_command(), "timeout_seconds": 600}),
                &mut receiver,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        sender.send(true).unwrap();
        let error = running.await.unwrap().unwrap_err();
        assert_eq!(
            error.to_string(),
            "Bash command cancelled by the Controller"
        );
        assert!(
            started.elapsed() < Duration::from_secs(8),
            "the cancel must kill the command before it finishes"
        );
    }

    #[tokio::test]
    async fn bash_accepts_timeout_seconds_without_a_ceiling() {
        let (_cancel, mut receiver) = watch::channel(false);
        let result = bash(
            &json!({"command": "echo done", "timeout_seconds": u64::MAX}),
            &mut receiver,
        )
        .await
        .unwrap();
        assert!(result["stdout"].as_str().unwrap().contains("done"));
    }

    #[test]
    fn bash_env_default_and_validation() {
        assert!(bash_env(&json!({})).unwrap().is_empty());
        assert!(bash_env(&json!({"env": {}})).unwrap().is_empty());
        let args = json!({
            "env": {"CYBION_TEST_A": "alpha", "CYBION_TEST_EMPTY": ""}
        });
        let parsed = bash_env(&args).unwrap();
        assert_eq!(parsed.len(), 2);
        assert!(parsed.contains(&("CYBION_TEST_A", "alpha")));
        assert!(parsed.contains(&("CYBION_TEST_EMPTY", "")));

        for invalid in [
            json!(null),
            json!([]),
            json!("A=1"),
            json!(42),
            json!({"A": 1}),
            json!({"A": true}),
            json!({"A": null}),
            json!({"": "empty-key"}),
            json!({"BAD=KEY": "val"}),
            json!({"BAD\0KEY": "val"}),
            json!({"OK": "bad\0val"}),
        ] {
            assert!(
                bash_env(&json!({"env": invalid})).is_err(),
                "expected error for {invalid}"
            );
        }
    }

    #[tokio::test]
    async fn bash_injects_optional_env_variables() {
        let (_cancel, mut receiver) = watch::channel(false);
        let command = if cfg!(windows) {
            "echo %CYBION_TEST_A%:%CYBION_TEST_B%"
        } else {
            r#"printf '%s:%s:%s' "$CYBION_TEST_A" "$CYBION_TEST_B" "${CYBION_TEST_EMPTY+set}""#
        };
        let result = bash(
            &json!({
                "command": command,
                "env": {
                    "CYBION_TEST_A": "alpha",
                    "CYBION_TEST_B": "beta-123",
                    "CYBION_TEST_EMPTY": ""
                }
            }),
            &mut receiver,
        )
        .await
        .unwrap();
        assert_eq!(result["exit_code"], 0);
        let expected = if cfg!(windows) {
            "alpha:beta-123"
        } else {
            "alpha:beta-123:set"
        };
        assert_eq!(result["stdout"].as_str().unwrap().trim(), expected);

        let error = bash(
            &json!({"command": "echo hi", "env": {"BAD": 123}}),
            &mut receiver,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("must be a string"), "{error}");
    }

    #[test]
    fn view_image_sniffs_only_whitelisted_formats() {
        assert_eq!(
            image_media_type(b"\x89PNG\r\n\x1a\nrest"),
            Some("image/png")
        );
        assert_eq!(
            image_media_type(&[0xFF, 0xD8, 0xFF, 0xE0]),
            Some("image/jpeg")
        );
        assert_eq!(image_media_type(b"GIF87a1234"), Some("image/gif"));
        assert_eq!(image_media_type(b"GIF89a1234"), Some("image/gif"));
        assert_eq!(
            image_media_type(b"RIFF\x00\x00\x00\x00WEBPVP8 "),
            Some("image/webp")
        );
        assert_eq!(image_media_type(b"RIFF\x00\x00\x00\x00WAVEfmt "), None);
        assert_eq!(image_media_type(b"plain text"), None);
        assert_eq!(image_media_type(b""), None);
    }

    #[tokio::test]
    async fn view_image_reads_files_and_rejects_other_input() {
        let dir = tempfile::tempdir().unwrap();
        let png = dir.path().join("capture.png");
        tokio::fs::write(&png, b"\x89PNG\r\n\x1a\npayload")
            .await
            .unwrap();
        let result = view_image(&json!({"path": png})).await.unwrap();
        assert_eq!(result["media_type"], "image/png");
        assert_eq!(result["data"], STANDARD.encode(b"\x89PNG\r\n\x1a\npayload"));

        let text = dir.path().join("notes.txt");
        tokio::fs::write(&text, b"not an image").await.unwrap();
        let error = view_image(&json!({"path": text})).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("is not a PNG, JPEG, WebP, or GIF image"),
            "{error}"
        );

        let missing = dir.path().join("missing.png");
        let error = view_image(&json!({"path": missing})).await.unwrap_err();
        assert!(
            error.to_string().contains("view_image cannot read"),
            "{error}"
        );

        let large = dir.path().join("large.png");
        let mut bytes = b"\x89PNG\r\n\x1a\n".to_vec();
        bytes.resize(MAX_VIEW_IMAGE_BYTES + 1, 0);
        tokio::fs::write(&large, &bytes).await.unwrap();
        let error = view_image(&json!({"path": large})).await.unwrap_err();
        assert!(error.to_string().contains("up to 4 MiB"), "{error}");
    }
}
