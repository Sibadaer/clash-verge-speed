#[cfg(target_os = "windows")]
use crate::core::manager::create_and_assign_sidecar_job;
use crate::{config::Config, core::handle, process::AsyncHandler, utils::dirs};
use anyhow::{Context as _, Result, anyhow};
use clash_verge_logging::{Type, logging};
use futures::{StreamExt as _, stream};
use parking_lot::Mutex as ParkingMutex;
use reqwest::{Client, Proxy};
use serde::{Deserialize, Serialize};
use serde_yaml_ng::{Mapping, Value};
use std::{
    collections::{HashSet, VecDeque},
    path::{Component, Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant as StdInstant},
};
use tauri::ipc::Channel;
use tauri_plugin_shell::{ShellExt as _, process::CommandEvent};
use tokio::time::{Instant, sleep, timeout_at};

const SPEED_TEST_URL: &str = "https://speed.cloudflare.com/__down?bytes=5242880";
const SPEED_TEST_MAX_BYTES: u64 = 6 * 1024 * 1024;
const SPEED_TEST_TIMEOUT: Duration = Duration::from_secs(10);
const SPEED_TEST_CONCURRENCY: usize = 16;
const MAX_SPEED_TEST_NODES: usize = 512;
const API_READY_ATTEMPTS: usize = 100;
const API_READY_INTERVAL: Duration = Duration::from_millis(150);
const PROCESS_LOG_LINES: usize = 8;
const ERROR_DETAIL_LIMIT: usize = 200;

const REMOVED_CONFIG_KEYS: [&str; 27] = [
    "mixed-port",
    "port",
    "socks-port",
    "redir-port",
    "tproxy-port",
    "listeners",
    "tun",
    "external-controller",
    "external-controller-tls",
    "external-controller-unix",
    "external-controller-pipe",
    "external-controller-pipe-user",
    "external-ui",
    "external-ui-name",
    "external-ui-url",
    "external-doh-server",
    "secret",
    "authentication",
    "interface-name",
    "routing-mark",
    "routing-mark-ipv6",
    "ebpf",
    "tunnels",
    "proxy-groups",
    "rule-providers",
    "rules",
    "profile",
];

static ACTIVE_TEST: ParkingMutex<Option<Arc<RunControl>>> = ParkingMutex::new(None);
static NEXT_RUN_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SpeedTestRequest {
    pub proxy_names: Vec<String>,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum SpeedTestStatus {
    Ok,
    Partial,
    Failed,
}

#[derive(Debug, Clone, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SpeedTestResult {
    pub name: String,
    pub status: SpeedTestStatus,
    pub bytes: u64,
    pub speed_bps: f64,
    pub duration_ms: u64,
    pub first_byte_ms: Option<u64>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum SpeedTestPhase {
    Started,
    Result,
    Finished,
}

#[derive(Debug, Clone, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SpeedTestProgress {
    pub phase: SpeedTestPhase,
    pub total: u32,
    pub completed: u32,
    pub result: Option<SpeedTestResult>,
    pub cancelled: bool,
    pub error: Option<String>,
}

struct RunControl {
    id: u64,
    cancel: AtomicBool,
    notify: tokio::sync::Notify,
    process: ParkingMutex<Option<RunningProcess>>,
}

impl RunControl {
    fn new(id: u64) -> Self {
        Self {
            id,
            cancel: AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
            process: ParkingMutex::new(None),
        }
    }

    fn is_cancelled(&self) -> bool {
        self.cancel.load(Ordering::Acquire)
    }
}

struct RunningProcess {
    child: tauri_plugin_shell::process::CommandChild,
    #[cfg(target_os = "windows")]
    _job: std::os::windows::io::OwnedHandle,
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        for attempt in 0..5 {
            if std::fs::remove_dir_all(&self.0).is_ok() || !self.0.exists() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50 * (attempt + 1)));
        }
    }
}

struct ProcessCleanup<'a> {
    control: &'a RunControl,
}

impl Drop for ProcessCleanup<'_> {
    fn drop(&mut self) {
        stop_process(self.control);
    }
}

struct RunOutcome {
    completed: usize,
    cancelled: bool,
}

#[derive(Debug)]
struct AssetCopy {
    source: PathBuf,
    destination: PathBuf,
}

struct RuntimeAssetPlan {
    assets: Vec<AssetCopy>,
    directories: Vec<PathBuf>,
}

struct SpeedTestPlan {
    config_yaml: String,
    assets: Vec<AssetCopy>,
    directories: Vec<PathBuf>,
}

struct AssetCollector<'a> {
    app_home: &'a Path,
    reserved: HashSet<PathBuf>,
    assets: Vec<AssetCopy>,
    directories: Vec<PathBuf>,
    counter: usize,
}

impl<'a> AssetCollector<'a> {
    fn new(app_home: &'a Path) -> Self {
        Self {
            app_home,
            reserved: HashSet::new(),
            assets: Vec::new(),
            directories: Vec::new(),
            counter: 0,
        }
    }

    fn stage_geo_assets(&mut self) {
        for filename in clash_verge_runtime_bundle::GEO_ASSETS {
            let destination = PathBuf::from(filename);
            self.reserved.insert(destination.clone());
            let source = self.app_home.join(filename);
            if source.is_file() {
                self.assets.push(AssetCopy { source, destination });
            }
        }
    }

    fn allocate_copy_path(&mut self, kind: &str, extension: Option<&str>) -> PathBuf {
        loop {
            self.counter += 1;
            let name = match extension {
                Some(extension) => format!("speedtest-{kind}-{}.{extension}", self.counter),
                None => format!("speedtest-{kind}-{}", self.counter),
            };
            let path = PathBuf::from(name);
            if self.reserved.insert(path.clone()) {
                return path;
            }
        }
    }

    fn reserve_provider_path(&mut self, raw_path: &str) -> PathBuf {
        let Some(relative) = sanitize_relative_path(raw_path) else {
            return self.allocate_copy_path("provider", Some("yaml"));
        };
        if !self.reserved.insert(relative.clone()) {
            return self.allocate_copy_path("provider", Some("yaml"));
        }
        if let Some(parent) = relative.parent()
            && !parent.as_os_str().is_empty()
        {
            self.directories.push(parent.to_path_buf());
        }
        relative
    }

    fn stage_proxy_providers(&mut self, config: &mut Mapping) -> Result<()> {
        let Some(providers) = config.get_mut("proxy-providers").and_then(Value::as_mapping_mut) else {
            return Ok(());
        };
        for (_name, value) in providers.iter_mut() {
            let Some(provider) = value.as_mapping_mut() else {
                continue;
            };
            let Some(raw_path) = provider.get("path").and_then(Value::as_str).map(str::to_owned) else {
                continue;
            };
            let source = resolve_config_path(self.app_home, &raw_path);
            let destination = self.reserve_provider_path(&raw_path);
            if source.is_file() {
                self.assets.push(AssetCopy {
                    source,
                    destination: destination.clone(),
                });
            } else if provider.get("type").and_then(Value::as_str) != Some("http") {
                return Err(anyhow!("proxy provider file is unavailable: {}", source.display()));
            }
            provider.insert(Value::from("path"), Value::from(path_to_config_string(&destination)));
        }
        Ok(())
    }

    fn stage_ssh_keys(&mut self, config: &mut Mapping) -> Result<()> {
        if let Some(Value::Sequence(proxies)) = config.get_mut("proxies") {
            self.stage_ssh_sequence(proxies)?;
        }
        if let Some(Value::Mapping(providers)) = config.get_mut("proxy-providers") {
            for provider in providers.values_mut() {
                if let Some(Value::Sequence(payload)) = provider.get_mut("payload") {
                    self.stage_ssh_sequence(payload)?;
                }
            }
        }
        Ok(())
    }

    fn stage_ssh_sequence(&mut self, proxies: &mut [Value]) -> Result<()> {
        for proxy in proxies.iter_mut().filter_map(Value::as_mapping_mut) {
            if proxy.get("type").and_then(Value::as_str) != Some("ssh") {
                continue;
            }
            let Some(raw_key) = proxy.get("private-key").and_then(Value::as_str).map(str::to_owned) else {
                continue;
            };
            if raw_key.is_empty() || raw_key.contains("PRIVATE KEY") {
                continue;
            }
            let source = resolve_config_path(self.app_home, &raw_key);
            if !source.is_file() {
                let name = proxy.get("name").and_then(Value::as_str).unwrap_or("unnamed");
                return Err(anyhow!(
                    "SSH private key for proxy {name:?} is unavailable: {}",
                    source.display()
                ));
            }
            let destination = self.allocate_copy_path("ssh-key", Some("key"));
            self.assets.push(AssetCopy {
                source,
                destination: destination.clone(),
            });
            proxy.insert(
                Value::from("private-key"),
                Value::from(path_to_config_string(&destination)),
            );
        }
        Ok(())
    }
}

pub async fn run_speed_test(request: SpeedTestRequest, on_event: Channel<SpeedTestProgress>) -> Result<()> {
    let names = normalize_names(request.proxy_names)?;
    let run_id = NEXT_RUN_ID.fetch_add(1, Ordering::Relaxed);
    let control = Arc::new(RunControl::new(run_id));
    {
        let mut active = ACTIVE_TEST.lock();
        if active.is_some() {
            return Err(anyhow!("a speed test is already running"));
        }
        *active = Some(Arc::clone(&control));
    }

    let result = Box::pin(run_speed_test_inner(&names, &on_event, &control)).await;
    stop_process(&control);
    let mut active = ACTIVE_TEST.lock();
    if active.as_ref().is_some_and(|current| current.id == run_id) {
        active.take();
    }
    result
}

pub fn cancel_speed_test() {
    let control = ACTIVE_TEST.lock().clone();
    if let Some(control) = control {
        control.cancel.store(true, Ordering::Release);
        control.notify.notify_one();
    }
}

async fn run_speed_test_inner(
    names: &[String],
    on_event: &Channel<SpeedTestProgress>,
    control: &RunControl,
) -> Result<()> {
    let total = names.len();
    send_progress(
        on_event,
        SpeedTestProgress {
            phase: SpeedTestPhase::Started,
            total: to_u32(total)?,
            completed: 0,
            result: None,
            cancelled: false,
            error: None,
        },
    );

    match execute_speed_test(names, on_event, control).await {
        Ok(outcome) => {
            send_progress(
                on_event,
                SpeedTestProgress {
                    phase: SpeedTestPhase::Finished,
                    total: to_u32(total)?,
                    completed: to_u32(outcome.completed)?,
                    result: None,
                    cancelled: outcome.cancelled,
                    error: None,
                },
            );
            Ok(())
        }
        Err(_error) if control.is_cancelled() => {
            send_progress(
                on_event,
                SpeedTestProgress {
                    phase: SpeedTestPhase::Finished,
                    total: to_u32(total)?,
                    completed: 0,
                    result: None,
                    cancelled: true,
                    error: None,
                },
            );
            Ok(())
        }
        Err(error) => {
            let message = truncate(&format!("{error:#}"), ERROR_DETAIL_LIMIT);
            send_progress(
                on_event,
                SpeedTestProgress {
                    phase: SpeedTestPhase::Finished,
                    total: to_u32(total)?,
                    completed: 0,
                    result: None,
                    cancelled: false,
                    error: Some(message),
                },
            );
            Err(error)
        }
    }
}

async fn execute_speed_test(
    names: &[String],
    on_event: &Channel<SpeedTestProgress>,
    control: &RunControl,
) -> Result<RunOutcome> {
    if control.is_cancelled() {
        return Ok(RunOutcome {
            completed: 0,
            cancelled: true,
        });
    }

    let runtime_yaml = Config::runtime_config_yaml().await?;
    let app_home = dirs::app_home_dir()?;
    let clash_core = Config::verge().await.latest_arc().get_valid_clash_core();
    let ports = reserve_local_ports(names.len() + 1)?;
    let Some((&api_port, node_ports)) = ports.split_first() else {
        return Err(anyhow!("failed to reserve local ports for the speed test"));
    };
    let secret = nanoid::nanoid!(24);
    let plan = prepare_speed_test_plan(runtime_yaml.as_str(), names, node_ports, api_port, &secret, &app_home)?;

    let run_dir = std::env::temp_dir().join(format!("clash-verge-speedtest-{}-{}", std::process::id(), control.id));
    if run_dir.exists() {
        let _ = tokio::fs::remove_dir_all(&run_dir).await;
    }
    let _temp_guard = TempDir(run_dir.clone());
    let _process_cleanup = ProcessCleanup { control };
    let home_dir = run_dir.join("home");
    tokio::fs::create_dir_all(&home_dir)
        .await
        .with_context(|| format!("failed to create speed test home {}", home_dir.display()))?;

    for directory in &plan.directories {
        let path = home_dir.join(directory);
        tokio::fs::create_dir_all(&path)
            .await
            .with_context(|| format!("failed to create speed test directory {}", path.display()))?;
    }
    for asset in &plan.assets {
        let destination = home_dir.join(&asset.destination);
        if let Some(parent) = destination.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .with_context(|| format!("failed to create speed test directory {}", parent.display()))?;
        }
        tokio::fs::copy(&asset.source, &destination).await.with_context(|| {
            format!(
                "failed to copy speed test asset {} to {}",
                asset.source.display(),
                destination.display()
            )
        })?;
    }
    let config_path = home_dir.join("config.yaml");
    tokio::fs::write(&config_path, &plan.config_yaml)
        .await
        .with_context(|| format!("failed to write speed test config {}", config_path.display()))?;

    if control.is_cancelled() {
        return Ok(RunOutcome {
            completed: 0,
            cancelled: true,
        });
    }

    let command = handle::Handle::app_handle()
        .shell()
        .sidecar(clash_core.as_str())
        .map_err(|error| anyhow!("failed to build sidecar command for core {clash_core:?}: {error}"))?
        .args([
            "-d",
            dirs::path_to_str(&home_dir)?,
            "-f",
            dirs::path_to_str(&config_path)?,
        ]);
    let (mut rx, child) = command.spawn().map_err(|error| {
        anyhow!(
            "failed to start temporary speed test core {clash_core:?} with config {}: {error}",
            config_path.display()
        )
    })?;

    #[cfg(target_os = "windows")]
    let job = match create_and_assign_sidecar_job(child.pid()) {
        Ok(job) => job,
        Err(error) => {
            let _ = child.kill();
            return Err(error.context("failed to assign speed test core to a job object"));
        }
    };

    let exited = Arc::new(AtomicBool::new(false));
    let logs = Arc::new(ParkingMutex::new(VecDeque::<String>::new()));
    {
        let exited = Arc::clone(&exited);
        let logs = Arc::clone(&logs);
        AsyncHandler::spawn(move || async move {
            while let Some(event) = rx.recv().await {
                match event {
                    CommandEvent::Stdout(line) | CommandEvent::Stderr(line) => {
                        let message = String::from_utf8_lossy(&line).trim().to_string();
                        if !message.is_empty() {
                            let mut logs = logs.lock();
                            if logs.len() >= PROCESS_LOG_LINES {
                                logs.pop_front();
                            }
                            logs.push_back(message);
                        }
                    }
                    CommandEvent::Terminated(_) => {
                        exited.store(true, Ordering::Release);
                        break;
                    }
                    _ => {}
                }
            }
        });
    }

    *control.process.lock() = Some(RunningProcess {
        child,
        #[cfg(target_os = "windows")]
        _job: job,
    });

    if control.is_cancelled() {
        return Ok(RunOutcome {
            completed: 0,
            cancelled: true,
        });
    }
    wait_for_api(api_port, &secret, control, &exited, &logs).await?;
    if control.is_cancelled() {
        return Ok(RunOutcome {
            completed: 0,
            cancelled: true,
        });
    }

    let total = to_u32(names.len())?;
    let mut completed = 0usize;
    let mut cancelled = false;
    let workers = names
        .iter()
        .cloned()
        .zip(node_ports.iter().copied())
        .collect::<Vec<_>>();
    let mut results = Box::pin(
        // Each worker owns its own local listener and client, so slow or dead
        // nodes never block the rest of the batch.
        stream::iter(workers)
            .map(|(name, port)| measure_node(name, port))
            .buffer_unordered(SPEED_TEST_CONCURRENCY),
    );

    loop {
        if control.is_cancelled() {
            cancelled = true;
            break;
        }
        tokio::select! {
            biased;
            _ = control.notify.notified() => {
                cancelled = true;
                break;
            }
            next = results.next() => {
                let Some(result) = next else {
                    break;
                };
                if control.is_cancelled() {
                    cancelled = true;
                    break;
                }
                completed += 1;
                send_progress(
                    on_event,
                    SpeedTestProgress {
                        phase: SpeedTestPhase::Result,
                        total,
                        completed: to_u32(completed)?,
                        result: Some(result),
                        cancelled: false,
                        error: None,
                    },
                );
            }
        }
    }
    if control.is_cancelled() {
        cancelled = true;
    }

    Ok(RunOutcome { completed, cancelled })
}

async fn wait_for_api(
    api_port: u16,
    secret: &str,
    control: &RunControl,
    exited: &AtomicBool,
    logs: &ParkingMutex<VecDeque<String>>,
) -> Result<()> {
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(800))
        .build()
        .context("failed to build temporary core probe client")?;
    let url = format!("http://127.0.0.1:{api_port}/version");
    let auth = format!("Bearer {secret}");

    for _ in 0..API_READY_ATTEMPTS {
        if control.is_cancelled() {
            return Ok(());
        }
        if exited.load(Ordering::Acquire) {
            return Err(anyhow!(
                "temporary speed test core exited during startup: {}",
                log_summary(logs)
            ));
        }
        let ready = client
            .get(&url)
            .header(reqwest::header::AUTHORIZATION, &auth)
            .send()
            .await
            .is_ok_and(|response| response.status().is_success());
        if ready {
            return Ok(());
        }
        tokio::select! {
            _ = sleep(API_READY_INTERVAL) => {}
            _ = control.notify.notified() => {
                if control.is_cancelled() {
                    return Ok(());
                }
            }
        }
    }

    Err(anyhow!(
        "temporary speed test core did not become ready: {}",
        log_summary(logs)
    ))
}

async fn measure_node(name: String, port: u16) -> SpeedTestResult {
    let started = StdInstant::now();
    let proxy = match Proxy::all(format!("http://127.0.0.1:{port}")) {
        Ok(proxy) => proxy,
        Err(error) => return failed_result(name, started, truncate(&error.to_string(), ERROR_DETAIL_LIMIT)),
    };
    let client = match Client::builder()
        .no_proxy()
        .proxy(proxy)
        .use_rustls_tls()
        .http1_only()
        .connect_timeout(Duration::from_secs(5))
        .user_agent("ClashVerge-SpeedTest/1.0")
        .build()
    {
        Ok(client) => client,
        Err(error) => return failed_result(name, started, truncate(&error.to_string(), ERROR_DETAIL_LIMIT)),
    };

    let deadline = Instant::now() + SPEED_TEST_TIMEOUT;
    let mut response = match timeout_at(deadline, client.get(SPEED_TEST_URL).send()).await {
        Err(_) => return failed_result(name, started, "request timed out".to_string()),
        Ok(Err(error)) => return failed_result(name, started, truncate(&error.to_string(), ERROR_DETAIL_LIMIT)),
        Ok(Ok(response)) => response,
    };
    let status = response.status();
    if !status.is_success() {
        return failed_result(name, started, format!("HTTP {}", status.as_u16()));
    }

    let mut bytes = 0u64;
    let mut first_byte_at: Option<StdInstant> = None;
    let mut timed_out = false;
    let mut stream_error = None;

    loop {
        if bytes >= SPEED_TEST_MAX_BYTES {
            break;
        }
        match timeout_at(deadline, response.chunk()).await {
            Err(_) => {
                timed_out = true;
                break;
            }
            Ok(Ok(Some(chunk))) => {
                if first_byte_at.is_none() {
                    first_byte_at = Some(StdInstant::now());
                }
                bytes = bytes.saturating_add(chunk.len() as u64);
            }
            Ok(Ok(None)) => break,
            Ok(Err(error)) => {
                stream_error = Some(truncate(&error.to_string(), ERROR_DETAIL_LIMIT));
                break;
            }
        }
    }

    let finished = StdInstant::now();
    let duration_ms = elapsed_ms(started);
    let first_byte_ms = first_byte_at.map(|time| time.saturating_duration_since(started).as_millis() as u64);
    if bytes == 0 {
        let error = stream_error
            .or_else(|| timed_out.then(|| "timed out".to_string()))
            .unwrap_or_else(|| "empty response".to_string());
        return SpeedTestResult {
            name,
            status: SpeedTestStatus::Failed,
            bytes,
            speed_bps: 0.0,
            duration_ms,
            first_byte_ms,
            error: Some(error),
        };
    }

    let (status, error) = if timed_out {
        (SpeedTestStatus::Partial, Some("timed out".to_string()))
    } else if let Some(error) = stream_error {
        (SpeedTestStatus::Partial, Some(error))
    } else if bytes >= SPEED_TEST_MAX_BYTES {
        (SpeedTestStatus::Partial, Some("download limit reached".to_string()))
    } else {
        (SpeedTestStatus::Ok, None)
    };

    let body_duration = first_byte_at
        .map_or_default(|time| finished.saturating_duration_since(time))
        .max(Duration::from_millis(1));
    let speed_bps = bytes as f64 / body_duration.as_secs_f64();

    SpeedTestResult {
        name,
        status,
        bytes,
        speed_bps,
        duration_ms,
        first_byte_ms,
        error,
    }
}

fn failed_result(name: String, started: StdInstant, error: String) -> SpeedTestResult {
    SpeedTestResult {
        name,
        status: SpeedTestStatus::Failed,
        bytes: 0,
        speed_bps: 0.0,
        duration_ms: elapsed_ms(started),
        first_byte_ms: None,
        error: Some(error),
    }
}

fn send_progress(on_event: &Channel<SpeedTestProgress>, progress: SpeedTestProgress) {
    let _ = on_event.send(progress);
}

fn stop_process(control: &RunControl) {
    let process = control.process.lock().take();
    if let Some(process) = process {
        let pid = process.child.pid();
        #[cfg(target_os = "windows")]
        drop(process._job);
        if let Err(error) = process.child.kill() {
            logging!(
                debug,
                Type::Core,
                "failed to terminate speed test core PID {pid}: {error}"
            );
        }
    }
}

fn normalize_names(names: Vec<String>) -> Result<Vec<String>> {
    let mut seen = HashSet::new();
    let mut normalized = Vec::new();
    for name in names {
        if name.is_empty() || !seen.insert(name.clone()) {
            continue;
        }
        normalized.push(name);
    }
    if normalized.is_empty() {
        return Err(anyhow!("no proxy nodes were selected for the speed test"));
    }
    if normalized.len() > MAX_SPEED_TEST_NODES {
        return Err(anyhow!(
            "too many proxy nodes for one speed test (maximum {MAX_SPEED_TEST_NODES})"
        ));
    }
    Ok(normalized)
}

fn reserve_local_ports(count: usize) -> Result<Vec<u16>> {
    let mut listeners = Vec::with_capacity(count);
    for _ in 0..count {
        listeners.push(std::net::TcpListener::bind(("127.0.0.1", 0)).context("failed to reserve local port")?);
    }
    listeners
        .iter()
        .map(|listener| {
            listener
                .local_addr()
                .map(|addr| addr.port())
                .context("failed to read reserved local port")
        })
        .collect()
}

fn prepare_speed_test_plan(
    runtime_yaml: &str,
    names: &[String],
    node_ports: &[u16],
    api_port: u16,
    secret: &str,
    app_home: &Path,
) -> Result<SpeedTestPlan> {
    if node_ports.len() != names.len() {
        return Err(anyhow!("speed test ports do not match proxy nodes"));
    }
    let mut config: Mapping = serde_yaml_ng::from_str(runtime_yaml).context("failed to parse runtime config")?;
    let runtime_assets = plan_runtime_assets(&mut config, app_home)?;
    sanitize_speed_test_config(&mut config, names, node_ports, api_port, secret);
    let config_yaml =
        serde_yaml_ng::to_string(&Value::Mapping(config)).context("failed to serialize speed test config")?;
    Ok(SpeedTestPlan {
        config_yaml,
        assets: runtime_assets.assets,
        directories: runtime_assets.directories,
    })
}

fn plan_runtime_assets(config: &mut Mapping, app_home: &Path) -> Result<RuntimeAssetPlan> {
    let mut collector = AssetCollector::new(app_home);
    collector.stage_geo_assets();
    collector.stage_proxy_providers(config)?;
    collector.stage_ssh_keys(config)?;
    Ok(RuntimeAssetPlan {
        assets: collector.assets,
        directories: collector.directories,
    })
}

fn sanitize_speed_test_config(config: &mut Mapping, names: &[String], node_ports: &[u16], api_port: u16, secret: &str) {
    for key in REMOVED_CONFIG_KEYS {
        config.remove(key);
    }
    config.insert(Value::from("mode"), Value::from("rule"));
    config.insert(Value::from("log-level"), Value::from("warning"));
    config.insert(Value::from("allow-lan"), Value::Bool(false));
    config.insert(
        Value::from("external-controller"),
        Value::from(format!("127.0.0.1:{api_port}")),
    );
    config.insert(Value::from("secret"), Value::from(secret));
    sanitize_dns(config);
    disable_provider_health_checks(config);
    config.insert(Value::from("rules"), Value::Sequence(vec![Value::from("MATCH,DIRECT")]));

    let mut profile = Mapping::new();
    profile.insert(Value::from("store-selected"), Value::Bool(false));
    profile.insert(Value::from("store-fake-ip"), Value::Bool(false));
    config.insert(Value::from("profile"), Value::Mapping(profile));

    let mut listeners = Vec::with_capacity(names.len());
    for (index, (name, port)) in names.iter().zip(node_ports.iter()).enumerate() {
        let mut listener = Mapping::new();
        listener.insert(Value::from("name"), Value::from(format!("speedtest-{index}")));
        listener.insert(Value::from("type"), Value::from("mixed"));
        listener.insert(Value::from("port"), Value::from(*port));
        listener.insert(Value::from("listen"), Value::from("127.0.0.1"));
        listener.insert(Value::from("udp"), Value::Bool(false));
        listener.insert(Value::from("proxy"), Value::from(name.as_str()));
        listeners.push(Value::Mapping(listener));
    }
    config.insert(Value::from("listeners"), Value::Sequence(listeners));
}

fn sanitize_dns(config: &mut Mapping) {
    let mut dns = match config.remove("dns") {
        Some(Value::Mapping(mapping)) => mapping,
        _ => Mapping::new(),
    };
    for key in [
        "listen",
        "nameserver-policy",
        "proxy-server-nameserver-policy",
        "direct-nameserver-policy",
    ] {
        dns.remove(key);
    }
    dns.insert(Value::from("enable"), Value::Bool(true));
    dns.insert(Value::from("enhanced-mode"), Value::from("redir-host"));
    dns.insert(Value::from("respect-rules"), Value::Bool(false));
    ensure_nameserver(&mut dns, "nameserver");
    ensure_nameserver(&mut dns, "default-nameserver");
    config.insert(Value::from("dns"), Value::Mapping(dns));
}

fn ensure_nameserver(dns: &mut Mapping, key: &str) {
    let has_entries = matches!(dns.get(key), Some(Value::Sequence(items)) if !items.is_empty());
    if !has_entries {
        dns.insert(
            Value::from(key),
            Value::Sequence(vec![Value::from("223.5.5.5"), Value::from("119.29.29.29")]),
        );
    }
}

fn disable_provider_health_checks(config: &mut Mapping) {
    let Some(providers) = config.get_mut("proxy-providers").and_then(Value::as_mapping_mut) else {
        return;
    };
    for provider in providers.values_mut() {
        if let Some(provider) = provider.as_mapping_mut() {
            provider.remove("health-check");
        }
    }
}

fn sanitize_relative_path(raw_path: &str) -> Option<PathBuf> {
    let mut relative = PathBuf::new();
    for component in Path::new(raw_path).components() {
        match component {
            Component::Normal(part) => relative.push(part),
            Component::CurDir => {}
            _ => return None,
        }
    }
    (!relative.as_os_str().is_empty()).then_some(relative)
}

fn resolve_config_path(app_home: &Path, raw_path: &str) -> PathBuf {
    let path = Path::new(raw_path);
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        app_home.join(path)
    }
}

fn path_to_config_string(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).context("value exceeds the speed test event range")
}

fn elapsed_ms(started: StdInstant) -> u64 {
    started.elapsed().as_millis() as u64
}

fn truncate(message: &str, limit: usize) -> String {
    message.chars().take(limit).collect()
}

fn log_summary(logs: &ParkingMutex<VecDeque<String>>) -> String {
    let logs = logs.lock();
    if logs.is_empty() {
        "no core output".to_string()
    } else {
        logs.iter().cloned().collect::<Vec<_>>().join(" | ")
    }
}

#[cfg(test)]
mod tests {
    use super::{
        MAX_SPEED_TEST_NODES, SpeedTestPlan, normalize_names, prepare_speed_test_plan, sanitize_relative_path,
    };
    use anyhow::Result;
    use serde_yaml_ng::{Mapping, Value};
    use std::path::{Path, PathBuf};

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Result<Self> {
            let path = std::env::temp_dir().join(format!(
                "clash-verge-speedtest-test-{name}-{}-{}",
                std::process::id(),
                nanoid::nanoid!(8)
            ));
            std::fs::create_dir_all(&path)?;
            Ok(Self(path))
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn mapping_value<'a>(mapping: &'a Mapping, key: &str) -> Result<&'a Mapping> {
        mapping
            .get(key)
            .and_then(Value::as_mapping)
            .ok_or_else(|| anyhow::anyhow!("missing mapping key {key}"))
    }

    fn write_plan_test_home(home: &Path) -> Result<()> {
        std::fs::create_dir_all(home.join("providers"))?;
        std::fs::create_dir_all(home.join("keys"))?;
        std::fs::write(home.join("providers/remote.yaml"), "proxies: []")?;
        std::fs::write(home.join("providers/local.yaml"), "proxies: []")?;
        std::fs::write(home.join("keys/proxy.key"), "private key")?;
        std::fs::write(home.join("keys/inline.key"), "private key")?;
        std::fs::write(home.join("Country.mmdb"), "mmdb")?;
        Ok(())
    }

    fn assert_core_config_sanitized(config: &Mapping) -> Result<()> {
        for key in [
            "mixed-port",
            "port",
            "socks-port",
            "interface-name",
            "tun",
            "tunnels",
            "proxy-groups",
            "rule-providers",
            "authentication",
            "external-ui",
        ] {
            assert!(!config.contains_key(key), "{key} must be removed");
        }
        assert_eq!(config.get("mode").and_then(Value::as_str), Some("rule"));
        assert_eq!(config.get("allow-lan").and_then(Value::as_bool), Some(false));
        assert_eq!(
            config.get("external-controller").and_then(Value::as_str),
            Some("127.0.0.1:20000")
        );
        assert_eq!(config.get("secret").and_then(Value::as_str), Some("secret-token"));
        assert_eq!(
            config.get("rules").and_then(Value::as_sequence),
            Some(&vec![Value::from("MATCH,DIRECT")])
        );
        assert!(config.get("external-controller-pipe").is_none());

        let listeners = config
            .get("listeners")
            .and_then(Value::as_sequence)
            .ok_or_else(|| anyhow::anyhow!("missing listeners"))?;
        assert_eq!(listeners.len(), 2);
        assert_eq!(listeners[0].get("proxy").and_then(Value::as_str), Some("Node \"A\""));
        assert_eq!(listeners[0].get("port").and_then(Value::as_u64), Some(20001));
        assert_eq!(listeners[1].get("proxy").and_then(Value::as_str), Some("节点 B"));
        assert_eq!(listeners[1].get("port").and_then(Value::as_u64), Some(20002));
        assert_eq!(listeners[0].get("listen").and_then(Value::as_str), Some("127.0.0.1"));
        assert_eq!(listeners[0].get("udp").and_then(Value::as_bool), Some(false));
        Ok(())
    }

    fn assert_dns_sanitized(config: &Mapping) -> Result<()> {
        let dns = mapping_value(config, "dns")?;
        assert!(dns.get("listen").is_none());
        assert!(dns.get("nameserver-policy").is_none());
        assert_eq!(dns.get("enable").and_then(Value::as_bool), Some(true));
        assert_eq!(dns.get("enhanced-mode").and_then(Value::as_str), Some("redir-host"));
        assert_eq!(dns.get("respect-rules").and_then(Value::as_bool), Some(false));
        assert_eq!(
            dns.get("nameserver").and_then(Value::as_sequence),
            Some(&vec![Value::from("1.1.1.1")])
        );
        assert!(
            dns.get("default-nameserver")
                .and_then(Value::as_sequence)
                .is_some_and(|items| !items.is_empty())
        );
        Ok(())
    }

    fn assert_providers_sanitized(config: &Mapping) -> Result<()> {
        let providers = mapping_value(config, "proxy-providers")?;
        let remote = mapping_value(providers, "remote")?;
        assert!(remote.get("health-check").is_none());
        assert_eq!(
            remote.get("path").and_then(Value::as_str),
            Some("providers/remote.yaml")
        );
        let local = mapping_value(providers, "local")?;
        assert_eq!(local.get("path").and_then(Value::as_str), Some("providers/local.yaml"));
        let inline = mapping_value(providers, "inline")?;
        let inline_payload = inline
            .get("payload")
            .and_then(Value::as_sequence)
            .and_then(|items| items.first())
            .and_then(Value::as_mapping)
            .ok_or_else(|| anyhow::anyhow!("missing inline payload"))?;
        assert_ne!(
            inline_payload.get("private-key").and_then(Value::as_str),
            Some("./keys/inline.key")
        );
        Ok(())
    }

    fn assert_ssh_proxies_rewritten(config: &Mapping) -> Result<String> {
        let proxies = config
            .get("proxies")
            .and_then(Value::as_sequence)
            .ok_or_else(|| anyhow::anyhow!("missing proxies"))?;
        let ssh_proxy = proxies[0]
            .as_mapping()
            .ok_or_else(|| anyhow::anyhow!("invalid ssh proxy"))?;
        let rewritten_key = ssh_proxy
            .get("private-key")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("missing rewritten key"))?
            .to_string();
        assert_ne!(rewritten_key, "./keys/proxy.key");
        let inline_key = proxies[1]
            .as_mapping()
            .and_then(|proxy| proxy.get("private-key"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        assert!(inline_key.contains("PRIVATE KEY"));
        Ok(rewritten_key)
    }

    fn assert_plan_assets(plan: &SpeedTestPlan, home: &Path, rewritten_key: &str) {
        let destinations = plan
            .assets
            .iter()
            .map(|asset| asset.destination.to_string_lossy().replace('\\', "/"))
            .collect::<Vec<_>>();
        assert!(destinations.contains(&"Country.mmdb".to_string()));
        assert!(destinations.contains(&"providers/remote.yaml".to_string()));
        assert!(destinations.contains(&"providers/local.yaml".to_string()));
        assert!(destinations.contains(&rewritten_key.to_string()));
        assert!(destinations.iter().any(|path| path.starts_with("speedtest-ssh-key-")));
        assert!(
            plan.assets
                .iter()
                .any(|asset| asset.source == home.join("keys/proxy.key"))
        );
        assert!(
            plan.directories
                .iter()
                .any(|directory| directory.to_string_lossy().replace('\\', "/") == "providers")
        );
    }

    #[test]
    fn plan_sanitizes_config_and_collects_runtime_assets() -> Result<()> {
        let home = TestDir::new("assets")?;
        write_plan_test_home(&home.0)?;

        let runtime_yaml = r#"
mixed-port: 7890
port: 7891
socks-port: 7892
allow-lan: true
mode: global
interface-name: WLAN
external-controller: 127.0.0.1:9090
external-controller-pipe: //./pipe/verge
secret: old-secret
authentication:
  - user:pass
external-ui: ui
tun:
  enable: true
dns:
  enable: false
  listen: 0.0.0.0:1053
  enhanced-mode: fake-ip
  nameserver:
    - 1.1.1.1
  nameserver-policy:
    "geosite:cn": 223.5.5.5
proxy-providers:
  remote:
    type: http
    url: https://example.com/sub.yaml
    path: ./providers/remote.yaml
    health-check:
      enable: true
      url: https://example.com/health
  local:
    type: file
    path: providers/local.yaml
  inline:
    type: inline
    payload:
      - name: SSH Inline
        type: ssh
        server: 192.0.2.2
        port: 22
        username: root
        private-key: ./keys/inline.key
proxies:
  - name: SSH Proxy
    type: ssh
    server: 192.0.2.1
    port: 22
    username: root
    private-key: ./keys/proxy.key
  - name: Inline Key
    type: ssh
    server: 192.0.2.3
    port: 22
    username: root
    private-key: "-----BEGIN OPENSSH PRIVATE KEY-----inline"
proxy-groups:
  - name: PROXY
    type: select
    proxies:
      - SSH Proxy
rule-providers:
  rules:
    type: file
    path: ./rules.yaml
rules:
  - DOMAIN,example.com,PROXY
tunnels:
  - tcp,127.0.0.1:80,example.com:80,SSH Proxy
listeners:
  - name: old
    type: mixed
    port: 7893
"#;
        let names = vec!["Node \"A\"".to_string(), "节点 B".to_string()];
        let plan = prepare_speed_test_plan(runtime_yaml, &names, &[20001, 20002], 20000, "secret-token", &home.0)?;
        let config: Mapping = serde_yaml_ng::from_str(&plan.config_yaml)?;

        assert_core_config_sanitized(&config)?;
        assert_dns_sanitized(&config)?;
        assert_providers_sanitized(&config)?;
        let rewritten_key = assert_ssh_proxies_rewritten(&config)?;
        assert_plan_assets(&plan, &home.0, &rewritten_key);
        Ok(())
    }

    #[test]
    fn plan_rewrites_absolute_provider_paths_and_allows_missing_remote_cache() -> Result<()> {
        let home = TestDir::new("absolute")?;
        let absolute_cache = home.0.join("outside-cache.yaml");
        std::fs::write(&absolute_cache, "proxies: []")?;
        let absolute_cache = absolute_cache.to_string_lossy().replace('\\', "/");
        let runtime_yaml = format!(
            "proxy-providers:\n  absolute:\n    type: http\n    url: https://example.com/abs\n    path: \"{absolute_cache}\"\n  missing:\n    type: http\n    url: https://example.com/missing\n    path: providers/missing.yaml\n"
        );
        let names = vec!["Node A".to_string()];
        let plan = prepare_speed_test_plan(&runtime_yaml, &names, &[20001], 20000, "secret-token", &home.0)?;
        let config: Mapping = serde_yaml_ng::from_str(&plan.config_yaml)?;
        let providers = mapping_value(&config, "proxy-providers")?;
        let absolute = mapping_value(providers, "absolute")?;
        let absolute_path = absolute
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("missing rewritten provider path"))?;
        assert!(absolute_path.starts_with("speedtest-provider-"));
        assert!(
            plan.assets
                .iter()
                .any(|asset| asset.source == home.0.join("outside-cache.yaml"))
        );
        let missing = mapping_value(providers, "missing")?;
        assert_eq!(
            missing.get("path").and_then(Value::as_str),
            Some("providers/missing.yaml")
        );
        assert!(
            plan.directories
                .iter()
                .any(|directory| directory.to_string_lossy().replace('\\', "/") == "providers")
        );
        assert!(
            !plan
                .assets
                .iter()
                .any(|asset| asset.destination.to_string_lossy().replace('\\', "/") == "providers/missing.yaml")
        );
        Ok(())
    }

    #[test]
    fn plan_rejects_missing_local_provider_and_ssh_key() -> Result<()> {
        let home = TestDir::new("missing")?;
        let missing_local = "proxy-providers:\n  local:\n    type: file\n    path: providers/missing-local.yaml\n";
        let names = vec!["Node A".to_string()];
        assert!(prepare_speed_test_plan(missing_local, &names, &[20001], 20000, "secret", &home.0).is_err());

        let missing_key = "proxies:\n  - name: SSH\n    type: ssh\n    server: 192.0.2.1\n    port: 22\n    username: root\n    private-key: ./keys/missing.key\n";
        assert!(prepare_speed_test_plan(missing_key, &names, &[20001], 20000, "secret", &home.0).is_err());
        Ok(())
    }

    #[test]
    fn normalize_names_deduplicates_validates_and_limits() -> Result<()> {
        let names = normalize_names(vec!["A".to_string(), String::new(), "A".to_string(), "B".to_string()])?;
        assert_eq!(names, vec!["A".to_string(), "B".to_string()]);
        assert!(normalize_names(vec![String::new()]).is_err());
        let too_many = (0..=MAX_SPEED_TEST_NODES)
            .map(|index| format!("node-{index}"))
            .collect::<Vec<_>>();
        assert!(normalize_names(too_many).is_err());
        Ok(())
    }

    #[test]
    fn relative_paths_reject_traversal_and_absolute_forms() {
        assert_eq!(
            sanitize_relative_path("./providers/./node.yaml"),
            Some(PathBuf::from("providers").join("node.yaml"))
        );
        assert!(sanitize_relative_path("../outside.yaml").is_none());
        assert!(sanitize_relative_path("/rooted.yaml").is_none());
        assert!(sanitize_relative_path("").is_none());
    }
}
