use std::{
    error::Error,
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::Path,
};

use analytics_db::{AuthConfig, Coordinator, TenantContext, server::AnalyticsServer};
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
        return Err("usage: analytics-db-server <database> [127.0.0.1:3210]; set ANALYTICS_AUTH_FILE; optionally ANALYTICS_QUEUE_CAPACITY and ANALYTICS_READ_TIMEOUT_MS".into());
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
    let bind: std::net::SocketAddr = args
        .get(1)
        .map(String::as_str)
        .unwrap_or("127.0.0.1:3210")
        .parse()?;
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let address = listener.local_addr()?;
    let (owner, worker) = Coordinator::start_with_read_timeout(&args[0], capacity, read_timeout)?;
    let server = AnalyticsServer::new(owner, auth);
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
    served?;
    closed?;
    Ok(())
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
