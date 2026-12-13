//! Actual daemon configuration and recovery; synthetic fixture credentials only.
use std::{
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};

use analytics_db::{Engine, NativeLimits, TenantContext, TimeseriesQuery};
use serde_json::{Value, json};

const TOKEN: &str = "synthetic-native-budget-fixture-token-0000";
const ENV: [&str; 7] = [
    "ANALYTICS_MEMORY_LIMIT_BYTES",
    "ANALYTICS_MAX_TEMP_BYTES",
    "ANALYTICS_NATIVE_THREADS",
    "ANALYTICS_TEMP_DIRECTORY",
    "ANALYTICS_READ_TIMEOUT_MS",
    "ANALYTICS_QUEUE_CAPACITY",
    "ANALYTICS_TELEMETRY_INTERVAL_MS",
];

fn auth(path: &Path) {
    std::fs::write(
        path,
        json!({"keys":[{
            "token": TOKEN, "tenantId": "one", "permissions": ["read", "ingest"]
        }]})
        .to_string(),
    )
    .unwrap();
}

fn command(path: &Path, auth: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_analytics-db-server"));
    command.arg(path).env("ANALYTICS_AUTH_FILE", auth);
    for name in ENV {
        command.env_remove(name);
    }
    command
}

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn invalid_daemon_resource_configuration_never_creates_a_database() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("not-created.duckdb");
    let credentials = directory.path().join("auth.json");
    auth(&credentials);
    for (name, value) in [
        (ENV[0], "0"),
        (ENV[0], "32MB"),
        (ENV[0], " 33554432"),
        (ENV[1], "-1"),
        (ENV[1], "18446744073709551615"),
        (ENV[2], "0"),
        (ENV[2], "257"),
        (ENV[2], "65536"),
        (ENV[3], ""),
        (ENV[6], "99"),
    ] {
        let output = command(&path, &credentials)
            .arg("127.0.0.1:0")
            .env(name, value)
            .output()
            .unwrap();
        assert!(!output.status.success(), "accepted invalid {name}");
        assert!(!path.exists(), "created database before rejecting {name}");
        assert!(!String::from_utf8_lossy(&output.stderr).contains(TOKEN));
        assert!(output.stdout.is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_accepts_explicit_budgets_and_recovers_acknowledged_writes_after_exit() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("limited.duckdb");
    let credentials = directory.path().join("auth.json");
    let spill = directory.path().join("spill 'quoted' 雪");
    auth(&credentials);
    let reservation = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    drop(reservation);
    let mut child = Process(
        command(&path, &credentials)
            .arg(address.to_string())
            .env(ENV[0], "67108864")
            .env(ENV[1], "0")
            .env(ENV[2], "1")
            .env(ENV[3], &spill)
            .env(ENV[6], "100")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut stderr = child.0.stderr.take().unwrap();
    let diagnostics = std::thread::spawn(move || {
        let mut output = String::new();
        std::io::Read::read_to_string(&mut stderr, &mut output).unwrap();
        output
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let base = format!("http://{address}");
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "daemon exited during startup"
            );
            if client
                .get(format!("{base}/health"))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let body = json!({"requestId":"durable","events":[{
        "eventId":"event","subjectId":"user","event":"visit","eventTimeMs":1,"amountMicros":"7"
    }]});
    let receipt: Value = client
        .post(format!("{base}/v1/ingest"))
        .bearer_auth(TOKEN)
        .json(&body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let result: Value = client
        .post(format!("{base}/v1/query"))
        .bearer_auth(TOKEN)
        .json(&json!({"fromMs":0,"toMs":60000}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(result["freshThroughCommit"], receipt["commitId"]);
    assert_eq!(result["rows"][0]["count"], "1");
    assert_eq!(result["rows"][0]["totalAmountMicros"], "7");
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Intentionally bypass graceful shutdown to exercise acknowledged WAL recovery.
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let diagnostics = diagnostics.join().unwrap();
    assert!(!diagnostics.contains(TOKEN));
    let samples: Vec<Value> = diagnostics
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect();
    assert!(
        samples
            .iter()
            .any(|sample| sample["counters"]["query_attempts"].as_u64().unwrap_or(0) >= 1)
    );
    let completed = samples
        .iter()
        .find(|sample| {
            sample["reads"]["snapshotCleanup"]["count"]
                .as_u64()
                .unwrap_or(0)
                >= 1
        })
        .unwrap();
    assert_eq!(completed["reads"]["activeSnapshots"], 0);
    assert_eq!(completed["reads"]["waiting"], 0);
    assert!(completed["reads"]["oldestSnapshotAgeUs"].is_null());
    assert!(completed["reads"]["oldestStoppingSnapshotAgeUs"].is_null());
    assert_eq!(completed["reads"]["stoppingSnapshots"], 0);
    // A successful HTTP response drops its future only after native release.
    // That late drop must not manufacture a cancellation duration.
    for cause in ["cancelled", "deadline", "shutdown"] {
        assert_eq!(completed["reads"]["stopToRelease"][cause]["count"], 0);
    }
    #[cfg(windows)]
    assert!(
        samples
            .iter()
            .any(|sample| sample["process"]["rssBytes"].as_u64().unwrap_or(0) > 0)
    );
    let mut engine = Engine::open_with_limits(
        &path,
        &NativeLimits {
            memory_bytes: 64 * 1024 * 1024,
            max_temp_bytes: 0,
            threads: 1,
            temp_directory: Some(spill),
        },
    )
    .unwrap();
    let tenant = TenantContext::new("one").unwrap();
    let events: Vec<analytics_db::Event> = serde_json::from_value(body["events"].clone()).unwrap();
    let replay = engine.ingest(&tenant, "durable", &events).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.commit_id, receipt["commitId"].as_str().unwrap());
    let fresh = engine
        .snapshot()
        .unwrap()
        .timeseries(
            &tenant,
            &TimeseriesQuery {
                from_ms: 0,
                to_ms: 60_000,
                event: None,
            },
        )
        .unwrap();
    assert_eq!(fresh.rows[0].count, "1");
    assert_eq!(fresh.rows[0].total_amount_micros, "7");
}
