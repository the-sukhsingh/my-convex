use std::time::Duration;

use analytics_db::{
    AuthConfig, Coordinator, DatabaseWorker,
    server::{AnalyticsServer, ServerOptions},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{net::TcpStream, sync::oneshot, task::JoinHandle, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

// Synthetic credentials used only by these isolated test instances.
const BOTH_A: &str = "synthetic-tenant-a-read-write-0000000000";
const BOTH_B: &str = "synthetic-tenant-b-read-write-0000000000";
const INGEST_ONLY: &str = "synthetic-tenant-a-ingest-only-000000000";
const READ_ONLY: &str = "synthetic-tenant-a-read-only-00000000000";
const DEPLOY_ONLY: &str = "synthetic-tenant-a-deploy-only-000000000";
const DEPLOY_B: &str = "synthetic-tenant-b-deploy-only-000000000";
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct TestServer {
    base: String,
    ws: String,
    client: reqwest::Client,
    app: AnalyticsServer,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<std::io::Result<()>>>,
    worker: Option<DatabaseWorker>,
}

impl TestServer {
    async fn start(options: ServerOptions) -> Self {
        let auth = AuthConfig::from_json(
            json!({"keys":[
            {"token":BOTH_A,"tenantId":"a","permissions":["read","ingest"]},
            {"token":BOTH_B,"tenantId":"b","permissions":["read","ingest"]},
            {"token":INGEST_ONLY,"tenantId":"a","permissions":["ingest"]},
            {"token":READ_ONLY,"tenantId":"a","permissions":["read"]},
            {"token":DEPLOY_ONLY,"tenantId":"a","permissions":["deploy"]},
            {"token":DEPLOY_B,"tenantId":"b","permissions":["deploy"]}
        ],"allowedOrigins":["http://localhost:5173"]})
            .to_string()
            .as_bytes(),
        )
        .unwrap();
        let (owner, worker) = Coordinator::start(":memory:", 16).unwrap();
        let app = AnalyticsServer::with_options(owner, auth, options).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = app.router();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
        });
        Self {
            base: format!("http://{address}"),
            ws: format!("ws://{address}/v1/subscribe"),
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap(),
            app,
            stop: Some(stop),
            task: Some(task),
            worker: Some(worker),
        }
    }

    async fn ingest(&self, token: &str, id: &str, events: Value) -> reqwest::Response {
        self.client
            .post(format!("{}/v1/ingest", self.base))
            .bearer_auth(token)
            .json(&json!({"requestId":id,"events":events}))
            .send()
            .await
            .unwrap()
    }

    async fn query(&self, token: &str) -> reqwest::Response {
        self.client
            .post(format!("{}/v1/query", self.base))
            .bearer_auth(token)
            .json(&query())
            .send()
            .await
            .unwrap()
    }

    async fn subscribe(&self, token: &str) -> Socket {
        let (mut socket, _) = connect_async(&self.ws).await.unwrap();
        socket
            .send(Message::Text(
                json!({"type":"subscribe","protocolVersion":1,"token":token,"query":query()})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        socket
    }

    async fn finish(mut self) {
        self.app.shutdown();
        self.stop.take().unwrap().send(()).unwrap();
        timeout(Duration::from_secs(10), self.task.take().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        self.worker.take().unwrap().shutdown().await.unwrap();
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.app.shutdown();
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

fn query() -> Value {
    json!({"fromMs":0,"toMs":120000})
}
fn event(id: &str, time: i64) -> Value {
    json!({"eventId":id,"subjectId":"user","event":"visit","eventTimeMs":time,"amountMicros":"7"})
}

fn schema_manifest(fields: Value) -> Value {
    json!({"version":1,"tables":{"events":{"kind":"immutable-events","events":{"visit":{"type":"object","fields":fields}}}}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_schema_http_jobs_are_tenant_scoped_and_publish_an_activation_receipt() {
    let server = TestServer::start(ServerOptions::default()).await;
    let url = format!("{}/v1/schema/stages", server.base);
    let id = "release/../雪?";
    server
        .ingest(BOTH_A, "old", json!([event("old", 1)]))
        .await
        .error_for_status()
        .unwrap();
    assert_eq!(
        server
            .client
            .get(&url)
            .query(&[("requestId", id)])
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    for token in [READ_ONLY, INGEST_ONLY] {
        assert_eq!(
            server
                .client
                .get(&url)
                .query(&[("requestId", id)])
                .bearer_auth(token)
                .send()
                .await
                .unwrap()
                .status(),
            403
        );
        assert_eq!(
            server
                .client
                .post(format!("{url}/cancel"))
                .bearer_auth(token)
                .json(&json!({"requestId":id}))
                .send()
                .await
                .unwrap()
                .status(),
            403
        );
    }
    let request = json!({"requestId":id,"expectedVersion":"0","schema":schema_manifest(json!({}))});
    let response = server
        .client
        .post(&url)
        .bearer_auth(DEPLOY_ONLY)
        .json(&request)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
    assert_eq!(
        response.json::<Value>().await.unwrap()["state"],
        "validating"
    );
    let job: Value = timeout(Duration::from_secs(10), async {
        loop {
            let response = server
                .client
                .get(&url)
                .query(&[("requestId", id)])
                .bearer_auth(DEPLOY_ONLY)
                .send()
                .await
                .unwrap();
            let job: Value = response.error_for_status().unwrap().json().await.unwrap();
            if job["state"] != "validating" {
                break job;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(job["state"], "active");
    assert_eq!(job["validatedEvents"], "1");
    assert_eq!(job["receipt"]["version"], "1");
    assert_eq!(job["receipt"]["commitId"], "2");
    let replay: Value = server
        .client
        .post(&url)
        .bearer_auth(DEPLOY_ONLY)
        .json(&request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replay["receipt"], job["receipt"]);
    let cancelled: Value = server
        .client
        .post(format!("{url}/cancel"))
        .bearer_auth(DEPLOY_ONLY)
        .json(&json!({"requestId":id}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        cancelled["state"], "active",
        "cancellation cannot roll back activation"
    );
    assert_eq!(
        server
            .client
            .get(&url)
            .query(&[("requestId", id)])
            .bearer_auth(DEPLOY_B)
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_admin_permissions_and_raw_http_validation_are_enforced() {
    let server = TestServer::start(ServerOptions::default()).await;
    let url = format!("{}/v1/schema", server.base);
    assert_eq!(server.client.get(&url).send().await.unwrap().status(), 401);
    for token in [BOTH_A, INGEST_ONLY, READ_ONLY] {
        assert_eq!(
            server
                .client
                .get(&url)
                .bearer_auth(token)
                .send()
                .await
                .unwrap()
                .status(),
            403
        );
        assert_eq!(
            server
                .client
                .post(&url)
                .bearer_auth(token)
                .header("Content-Type", "application/json")
                .body("bad json")
                .send()
                .await
                .unwrap()
                .status(),
            403
        );
    }
    let request = json!({"requestId":"schema-1","expectedVersion":"0","schema":schema_manifest(json!({"plan":{"type":"Unicode string"}}))});
    let initial: Value = server
        .client
        .get(&url)
        .bearer_auth(DEPLOY_ONLY)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(initial["active"].is_null());
    let receipt: Value = server
        .client
        .post(&url)
        .bearer_auth(DEPLOY_ONLY)
        .json(&request)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(receipt["version"], "1");
    assert_eq!(server.query(DEPLOY_ONLY).await.status(), 403);
    let mut valid = event("valid", 1);
    valid["properties"] = json!({"plan":"pro"});
    let mut invalid = event("invalid", 1);
    invalid["properties"] = json!({"plan":12,"secret":"do not echo"});
    let response = server
        .ingest(BOTH_A, "batch", json!([valid.clone(), invalid.clone()]))
        .await;
    assert_eq!(response.status(), 400);
    let failure: Value = response.json().await.unwrap();
    assert_eq!(failure["error"]["code"], "schema_validation_failed");
    assert!(!failure.to_string().contains("do not echo"));
    let rows: Value = server.query(READ_ONLY).await.json().await.unwrap();
    assert!(rows["rows"].as_array().unwrap().is_empty());
    assert_eq!(rows["freshThroughCommit"], receipt["commitId"]);
    assert_eq!(
        server
            .ingest(BOTH_A, "batch", json!([valid]))
            .await
            .status(),
        200
    );
    assert_eq!(
        server
            .ingest(BOTH_B, "batch", json!([invalid]))
            .await
            .status(),
        200
    );
    let other: Value = server
        .client
        .get(&url)
        .bearer_auth(DEPLOY_B)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(other["active"].is_null());
    let mut forged = request.clone();
    forged["tenantId"] = json!("b");
    assert_eq!(
        server
            .client
            .post(&url)
            .bearer_auth(DEPLOY_ONLY)
            .json(&forged)
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_deployments_validate_history_compare_versions_and_notify_visibility() {
    let server = TestServer::start(ServerOptions::default()).await;
    let url = format!("{}/v1/schema", server.base);
    let mut old = event("old", 1);
    old["properties"] = json!({"plan":"pro"});
    server
        .ingest(BOTH_A, "old", json!([old]))
        .await
        .error_for_status()
        .unwrap();
    let mut socket = server.subscribe(READ_ONLY).await;
    let initial = message(&mut socket).await;
    assert_eq!(initial["result"]["rows"][0]["count"], "1");
    let first = json!({"requestId":"schema","expectedVersion":"0","schema":schema_manifest(json!({"plan":{"type":"Unicode string"}}))});
    let receipt: Value = server
        .client
        .post(&url)
        .bearer_auth(DEPLOY_ONLY)
        .json(&first)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(receipt["validatedEvents"], 1);
    let advance = message(&mut socket).await;
    assert_eq!(advance["type"], "advance");
    assert_eq!(advance["freshThroughCommit"], receipt["commitId"]);
    let replay: Value = server
        .client
        .post(&url)
        .bearer_auth(DEPLOY_ONLY)
        .json(&first)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replay["commitId"], receipt["commitId"]);
    assert_eq!(replay["replayed"], true);
    let incompatible = json!({"requestId":"bad","expectedVersion":"1","schema":schema_manifest(json!({"plan":{"type":"finite number"}}))});
    let response = server
        .client
        .post(&url)
        .bearer_auth(DEPLOY_ONLY)
        .json(&incompatible)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 409);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["code"],
        "schema_incompatible"
    );
    let mut stale = first.clone();
    stale["requestId"] = json!("stale");
    let response = server
        .client
        .post(&url)
        .bearer_auth(DEPLOY_ONLY)
        .json(&stale)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 409);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["code"],
        "schema_version_conflict"
    );
    let active: Value = server
        .client
        .get(&url)
        .bearer_auth(DEPLOY_ONLY)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(active["active"]["schema"], first["schema"]);
    assert_eq!(active["freshThroughCommit"], receipt["commitId"]);
    socket.close(None).await.unwrap();
    server.finish().await;
}

async fn message(socket: &mut Socket) -> Value {
    timeout(Duration::from_secs(5), async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                Message::Text(text) => return serde_json::from_str(&text).unwrap(),
                Message::Ping(payload) => socket.send(Message::Pong(payload)).await.unwrap(),
                other => panic!("expected JSON message, got {other:?}"),
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_authentication_permissions_and_tenant_scope_are_enforced() {
    let server = TestServer::start(ServerOptions::default()).await;
    assert_eq!(
        server
            .client
            .get(format!("{}/health", server.base))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let response = server
        .client
        .post(format!("{}/v1/ingest", server.base))
        .header("Content-Type", "application/json")
        .body("not json")
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        401,
        "authentication must run before body parsing"
    );
    assert_eq!(response.headers()["www-authenticate"], "Bearer");
    assert_eq!(server.query(INGEST_ONLY).await.status(), 403);
    assert_eq!(
        server
            .ingest(READ_ONLY, "r", json!([event("one", 0)]))
            .await
            .status(),
        403
    );
    assert_eq!(server.query(&"unknown".repeat(8)).await.status(), 401);
    assert_eq!(
        server
            .ingest(BOTH_A, "r", json!([event("one", 0)]))
            .await
            .status(),
        200
    );
    let a: Value = server.query(BOTH_A).await.json().await.unwrap();
    let b: Value = server.query(BOTH_B).await.json().await.unwrap();
    assert_eq!(a["rows"][0]["count"], "1");
    assert_eq!(b["rows"], json!([]));
    let response = server
        .client
        .post(format!("{}/v1/ingest", server.base))
        .bearer_auth(BOTH_A)
        .json(&json!({"tenantId":"b","requestId":"forged","events":[event("two",0)]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    let response = server
        .client
        .post(format!("{}/v1/query", server.base))
        .bearer_auth(BOTH_B)
        .header("X-Tenant-ID", "a")
        .json(&query())
        .send()
        .await
        .unwrap();
    assert_eq!(response.json::<Value>().await.unwrap()["rows"], json!([]));
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_retries_conflicts_and_body_limits_preserve_the_contract() {
    let server = TestServer::start(ServerOptions::default()).await;
    let original: Value = server
        .ingest(BOTH_A, "request", json!([event("one", 0)]))
        .await
        .json()
        .await
        .unwrap();
    let retry: Value = server
        .ingest(BOTH_A, "request", json!([event("one", 0)]))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(retry["replayed"], true);
    assert_eq!(retry["commitId"], original["commitId"]);
    assert_eq!(
        server
            .ingest(BOTH_A, "request", json!([event("different", 0)]))
            .await
            .status(),
        409
    );
    assert_eq!(
        server
            .ingest(BOTH_A, "new-request", json!([event("one", 1)]))
            .await
            .status(),
        409
    );
    let response = server
        .client
        .post(format!("{}/v1/ingest", server.base))
        .bearer_auth(BOTH_A)
        .header("Content-Type", "application/json")
        .body(" ".repeat(1_048_577))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 413);
    let response = server
        .client
        .post(format!("{}/v1/query", server.base))
        .bearer_auth(BOTH_A)
        .header("Content-Type", "application/json")
        .body("not json")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    assert!(!response.text().await.unwrap().contains(BOTH_A));
    let response: Value = server.query(BOTH_A).await.json().await.unwrap();
    assert_eq!(response["rows"][0]["count"], "1");
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_pushes_late_events_and_advances_without_exposing_other_tenants() {
    let server = TestServer::start(ServerOptions::default()).await;
    let mut socket = server.subscribe(READ_ONLY).await;
    let initial = message(&mut socket).await;
    assert_eq!(initial["type"], "snapshot");
    assert_eq!(initial["reset"], true);
    assert_eq!(initial["result"]["rows"], json!([]));
    assert_eq!(
        server
            .ingest(BOTH_A, "first", json!([event("new", 65000)]))
            .await
            .status(),
        200
    );
    let updated = message(&mut socket).await;
    assert_eq!(updated["type"], "update");
    assert_eq!(updated["result"]["rows"][0]["bucketStartMs"], 60000);
    assert_eq!(
        server
            .ingest(BOTH_B, "other-tenant", json!([event("private", 0)]))
            .await
            .status(),
        200
    );
    let advance = message(&mut socket).await;
    assert_eq!(advance["type"], "advance");
    assert!(advance.get("result").is_none());
    assert_eq!(
        server
            .ingest(BOTH_A, "late", json!([event("late", 0)]))
            .await
            .status(),
        200
    );
    let updated = message(&mut socket).await;
    assert_eq!(updated["result"]["rows"].as_array().unwrap().len(), 2);
    assert_eq!(updated["result"]["rows"][0]["bucketStartMs"], 0);
    assert_eq!(
        server
            .ingest(BOTH_A, "duplicates", json!([event("late", 0)]))
            .await
            .status(),
        200
    );
    assert_eq!(message(&mut socket).await["type"], "advance");
    socket.close(None).await.unwrap();
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_handoff_and_reconnect_eventually_reach_the_committed_snapshot() {
    let server = TestServer::start(ServerOptions::default()).await;
    let (mut socket, _) = connect_async(&server.ws).await.unwrap();
    socket
        .send(Message::Text(
            json!({"type":"subscribe","protocolVersion":1,"token":READ_ONLY,"query":query()})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    // This write races the initial subscription evaluation and first frame.
    let committed: Value = server
        .ingest(BOTH_A, "race", json!([event("one", 0)]))
        .await
        .json()
        .await
        .unwrap();
    let target = committed["commitId"]
        .as_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    loop {
        let result = message(&mut socket).await;
        let head = result["result"]["freshThroughCommit"]
            .as_str()
            .or_else(|| result["freshThroughCommit"].as_str())
            .unwrap()
            .parse::<u64>()
            .unwrap();
        if head >= target {
            assert_eq!(result["result"]["rows"][0]["count"], "1");
            break;
        }
    }
    socket.close(None).await.unwrap();
    server
        .ingest(BOTH_A, "after-disconnect", json!([event("two", 0)]))
        .await
        .error_for_status()
        .unwrap();
    let mut reconnected = server.subscribe(READ_ONLY).await;
    let reset = message(&mut reconnected).await;
    assert_eq!(reset["type"], "snapshot");
    assert_eq!(reset["reset"], true);
    assert_eq!(reset["result"]["rows"][0]["count"], "2");
    reconnected.close(None).await.unwrap();
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn origins_preflight_and_websocket_permissions_are_checked() {
    let server = TestServer::start(ServerOptions::default()).await;
    let response = server
        .client
        .request(
            reqwest::Method::OPTIONS,
            format!("{}/v1/query", server.base),
        )
        .header("Origin", "http://localhost:5173")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);
    assert_eq!(
        response.headers()["access-control-allow-origin"],
        "http://localhost:5173"
    );
    let response = server
        .client
        .post(format!("{}/v1/query", server.base))
        .bearer_auth(READ_ONLY)
        .header("Origin", "https://evil.example")
        .json(&query())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
    let mut request = server.ws.clone().into_client_request().unwrap();
    request
        .headers_mut()
        .insert("Origin", "https://evil.example".parse().unwrap());
    let error = connect_async(request).await.unwrap_err();
    assert!(
        matches!(error, tokio_tungstenite::tungstenite::Error::Http(response) if response.status() == 403)
    );
    let mut socket = server.subscribe(INGEST_ONLY).await;
    assert_eq!(message(&mut socket).await["error"]["code"], "forbidden");
    drop(socket);
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unauthenticated_sockets_are_bounded_and_expire() {
    let options = ServerOptions {
        max_websockets: 1,
        handshake_timeout: Duration::from_secs(2),
        ..ServerOptions::default()
    };
    let server = TestServer::start(options).await;
    let (mut waiting, _) = connect_async(&server.ws).await.unwrap();
    let error = connect_async(&server.ws).await.unwrap_err();
    assert!(
        matches!(error, tokio_tungstenite::tungstenite::Error::Http(response) if response.status() == 503 && response.headers()["retry-after"] == "1")
    );
    assert_eq!(
        message(&mut waiting).await["error"]["code"],
        "invalid_subscription"
    );
    drop(waiting);
    let result: Value = server.query(READ_ONLY).await.json().await.unwrap();
    assert_eq!(result["freshThroughCommit"], "0");
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_closes_live_subscriptions_and_marks_readiness_unavailable() {
    let server = TestServer::start(ServerOptions::default()).await;
    let mut socket = server.subscribe(READ_ONLY).await;
    message(&mut socket).await;
    server.app.shutdown();
    let close = timeout(Duration::from_secs(5), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(close, Message::Close(Some(frame)) if u16::from(frame.code) == 1001));
    assert_eq!(
        server
            .client
            .get(format!("{}/health", server.base))
            .send()
            .await
            .unwrap()
            .status(),
        503
    );
    drop(socket);
    server.finish().await;
}

#[test]
fn credential_generation_is_random_private_and_never_overwrites() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("auth.json");
    let command = || {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_analytics-db-server"));
        command.arg("init-auth").arg(&path).arg("tenant");
        command
    };
    let output = command().output().unwrap();
    assert!(output.status.success());
    let bytes = std::fs::read(&path).unwrap();
    let config: Value = serde_json::from_slice(&bytes).unwrap();
    let token = config["keys"][0]["token"].as_str().unwrap();
    assert_eq!(token.len(), 64);
    assert!(token.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert!(!String::from_utf8_lossy(&output.stdout).contains(token));
    assert!(!String::from_utf8_lossy(&output.stderr).contains(token));
    assert!(AuthConfig::from_json(&bytes).is_ok());
    assert!(!command().output().unwrap().status.success());
    assert!(
        std::fs::read(&path).unwrap() == bytes,
        "key generation changed an existing file"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_request_bodies_time_out_before_reaching_the_database() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let options = ServerOptions {
        http_timeout: Duration::from_millis(50),
        ..ServerOptions::default()
    };
    let server = TestServer::start(options).await;
    let address = server.base.strip_prefix("http://").unwrap();
    let mut stream = TcpStream::connect(address).await.unwrap();
    let headers = format!(
        "POST /v1/ingest HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {BOTH_A}\r\nContent-Type: application/json\r\nContent-Length: 1000\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(headers.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&response).starts_with("HTTP/1.1 504"));
    drop(stream);
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_urls_and_unsupported_protocol_versions_are_rejected() {
    let server = TestServer::start(ServerOptions::default()).await;
    let error = connect_async(format!("{}?cursor=1", server.ws))
        .await
        .unwrap_err();
    assert!(
        matches!(error, tokio_tungstenite::tungstenite::Error::Http(response) if response.status() == 400)
    );
    let (mut socket, _) = connect_async(&server.ws).await.unwrap();
    socket
        .send(Message::Text(
            json!({"type":"subscribe","protocolVersion":99,"token":READ_ONLY,"query":query()})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    assert_eq!(
        message(&mut socket).await["error"]["code"],
        "invalid_subscription"
    );
    drop(socket);
    server.finish().await;
}
