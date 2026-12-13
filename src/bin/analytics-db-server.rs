use std::{
    error::Error,
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::Path,
};

use analytics_db::{AuthConfig, Coordinator, NativeLimits, TenantContext, server::AnalyticsServer};
use serde_json::json;

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|arg| arg == "init-auth") {
        if args.len() != 3 {
            return Err("usage: analytics-db-server init-auth <new-config-path> <tenant>".into());
        }
        return init_auth(&args[1], &args[2]);
    }
    if args.is_empty() || args.len() > 2 {
        return Err("usage: analytics-db-server <database> [127.0.0.1:3210]; set ANALYTICS_AUTH_FILE; optionally ANALYTICS_QUEUE_CAPACITY, ANALYTICS_READ_TIMEOUT_MS, ANALYTICS_MEMORY_LIMIT_BYTES, ANALYTICS_MAX_TEMP_BYTES, ANALYTICS_NATIVE_THREADS, ANALYTICS_TEMP_DIRECTORY, ANALYTICS_TELEMETRY_INTERVAL_MS".into());
    }
    let auth_path =
        std::env::var_os("ANALYTICS_AUTH_FILE").ok_or("ANALYTICS_AUTH_FILE is required")?;
    let mut bytes = Vec::new();
    File::open(auth_path)?
        .take(1_048_577)
        .read_to_end(&mut bytes)?;
    let auth = AuthConfig::from_json(&bytes)?;
    drop(bytes);
    let capacity = match std::env::var("ANALYTICS_QUEUE_CAPACITY") {
        Ok(value) => value.parse::<usize>()?,
        Err(std::env::VarError::NotPresent) => 64,
        Err(_) => return Err("ANALYTICS_QUEUE_CAPACITY must be valid UTF-8".into()),
    };
    let read_timeout = match std::env::var("ANALYTICS_READ_TIMEOUT_MS") {
        Ok(value) => std::time::Duration::from_millis(value.parse::<u64>()?),
        Err(std::env::VarError::NotPresent) => std::time::Duration::from_secs(5),
        Err(_) => return Err("ANALYTICS_READ_TIMEOUT_MS must be valid UTF-8".into()),
    };
    let defaults = NativeLimits::default();
    let telemetry_ms = unsigned_env("ANALYTICS_TELEMETRY_INTERVAL_MS", 0)?;
    if telemetry_ms != 0 && !(100..=60000).contains(&telemetry_ms) {
        return Err("ANALYTICS_TELEMETRY_INTERVAL_MS must be 0 (disabled) or 100–60000".into());
    }
    let limits = NativeLimits {
        memory_bytes: unsigned_env("ANALYTICS_MEMORY_LIMIT_BYTES", defaults.memory_bytes)?,
        max_temp_bytes: unsigned_env("ANALYTICS_MAX_TEMP_BYTES", defaults.max_temp_bytes)?,
        threads: u16::try_from(unsigned_env(
            "ANALYTICS_NATIVE_THREADS",
            u64::from(defaults.threads),
        )?)
        .map_err(|_| "ANALYTICS_NATIVE_THREADS must be 1–256")?,
        temp_directory: std::env::var_os("ANALYTICS_TEMP_DIRECTORY").map(Into::into),
    };
    let bind: std::net::SocketAddr = args
        .get(1)
        .map(String::as_str)
        .unwrap_or("127.0.0.1:3210")
        .parse()?;
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let address = listener.local_addr()?;
    let (owner, worker) = Coordinator::start_with_limits(&args[0], capacity, read_timeout, limits)?;
    let server = AnalyticsServer::new(owner, auth);
    let telemetry = (telemetry_ms != 0)
        .then(|| Reporter::start(server.clone(), telemetry_ms))
        .transpose()?;
    let shutdown = server.clone();
    eprintln!("analytics server listening at {address}; protocol version 1");
    let served = axum::serve(listener, server.router())
        .with_graceful_shutdown(async move {
            if let Err(error) = shutdown_signal().await {
                eprintln!("shutdown signal unavailable: {error}");
            }
            shutdown.shutdown();
        })
        .await;
    server.shutdown();
    let closed = worker.shutdown().await;
    drop(telemetry);
    served?;
    closed?;
    Ok(())
}

struct Reporter {
    stop: std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Reporter {
    fn start(server: AnalyticsServer, interval_ms: u64) -> std::io::Result<Self> {
        let stop = std::sync::Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let signal = stop.clone();
        let thread = std::thread::Builder::new()
            .name("analytics-telemetry".into())
            .spawn(move || {
                loop {
                    eprintln!("{}", server.telemetry_snapshot());
                    let (stopped, _) = signal
                        .1
                        .wait_timeout_while(
                            signal.0.lock().unwrap(),
                            std::time::Duration::from_millis(interval_ms),
                            |stop| !*stop,
                        )
                        .unwrap();
                    if *stopped {
                        break;
                    }
                }
            })?;
        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }
}
impl Drop for Reporter {
    fn drop(&mut self) {
        *self.stop.0.lock().unwrap() = true;
        self.stop.1.notify_all();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn unsigned_env(name: &str, default: u64) -> Result<u64, Box<dyn Error>> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) => value
            .parse()
            .map_err(|_| format!("{name} exceeds the unsigned integer range").into()),
        Err(std::env::VarError::NotPresent) => Ok(default),
        _ => Err(format!("{name} must be an unsigned decimal integer").into()),
    }
}

async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

fn init_auth(path: &str, tenant: &str) -> Result<(), Box<dyn Error>> {
    TenantContext::new(tenant)?;
    let mut random = [0u8; 32];
    getrandom::fill(&mut random).map_err(|_| std::io::Error::other("OS randomness unavailable"))?;
    let token: String = random.iter().map(|byte| format!("{byte:02x}")).collect();
    let config = json!({"keys":[{"token":token,"tenantId":tenant,"permissions":["ingest","read","deploy"]}],"allowedOrigins":[]});
    let target = Path::new(path);
    if let Some(parent) = target
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent)?;
    }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(target)?;
    file.write_all(serde_json::to_string_pretty(&config)?.as_bytes())?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    // Never print the generated token or configuration to process logs.
    eprintln!("created authentication file; restrict access to its operator account");
    Ok(())
}
