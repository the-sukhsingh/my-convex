//! Complete Axum sessions on TCP with optional controlled transport backpressure.
use super::*;
use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::atomic::AtomicUsize,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::tungstenite::Message as Frame;

pub(super) struct Listener {
    inner: TcpListener,
    writes: Arc<AtomicUsize>,
}
impl Listener {
    pub(super) fn new(inner: TcpListener, writes: Arc<AtomicUsize>) -> Self {
        Self { inner, writes }
    }
}
pub(super) struct Stream {
    inner: TcpStream,
    remaining: usize,
}
impl axum::serve::Listener for Listener {
    type Io = Stream;
    type Addr = SocketAddr;
    async fn accept(&mut self) -> (Stream, SocketAddr) {
        let (inner, address) = self.inner.accept().await.unwrap();
        (
            Stream {
                inner,
                remaining: self.writes.load(Ordering::Relaxed),
            },
            address,
        )
    }
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }
}
impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}
impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let size = bytes.len().min(this.remaining);
        if size == 0 && !bytes.is_empty() {
            return Poll::Pending;
        }
        match Pin::new(&mut this.inner).poll_write(cx, &bytes[..size]) {
            Poll::Ready(Ok(size)) => {
                this.remaining -= size;
                Poll::Ready(Ok(size))
            }
            other => other,
        }
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

const ROWS: usize = 8_000;
const SEND_SECONDS: u64 = 10;

fn wide_query() -> TimeseriesQuery {
    TimeseriesQuery {
        from_ms: 0,
        to_ms: ROWS as i64 * 60_000,
        event: None,
    }
}

async fn connect(
    fixture: &Fixture,
    stalled: bool,
) -> tokio_tungstenite::WebSocketStream<tokio::net::TcpStream> {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    if stalled {
        socket.set_recv_buffer_size(4096).unwrap();
    }
    let stream = socket.connect(fixture.address).await.unwrap();
    let (mut peer, _) =
        tokio_tungstenite::client_async(format!("ws://{}/v1/subscribe", fixture.address), stream)
            .await
            .unwrap();
    peer.send(Frame::Text(
        json!({"type":"subscribe","protocolVersion":1,"token":KEY,"query":wide_query()})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    peer
}

async fn wait_for(fixture: &Fixture, seconds: u64, predicate: impl Fn(&Value) -> bool) {
    let waited = timeout(Duration::from_secs(seconds), async {
        loop {
            if predicate(&fixture.server.telemetry_snapshot()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        waited.is_ok(),
        "TCP state wait timed out: {}",
        fixture.server.telemetry_snapshot()
    );
}

async fn verify(fixture: &Fixture, added: usize, head: usize) {
    let mut peer = connect(fixture, false).await;
    let message = timeout(Duration::from_secs(20), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let wire: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
    assert_eq!(wire["type"], "snapshot");
    assert_eq!(wire["reset"], true);
    assert_eq!(wire["result"]["freshThroughCommit"], head.to_string());
    let rows = wire["result"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), ROWS + usize::from(added > 0));
    let count: usize = rows
        .iter()
        .map(|row| row["count"].as_str().unwrap().parse::<usize>().unwrap())
        .sum();
    let sum: i64 = rows
        .iter()
        .map(|row| {
            row["totalAmountMicros"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap()
        })
        .sum();
    assert_eq!(count, ROWS + added);
    assert_eq!(sum, (ROWS + added) as i64 * 7);
    drop(peer);
    wait_for(fixture, 5, |sample| {
        sample["gauges"]["websocketsActive"] == 0
    })
    .await;
}

async fn seed(fixture: &Fixture) {
    let tenant = TenantContext::new("one").unwrap();
    for batch in 0..8 {
        let events = (batch * 1000..(batch + 1) * 1000)
            .map(|index| Event {
                event_id: format!("seed-{index}"),
                subject_id: "user".into(),
                event: "w".repeat(240),
                event_time_ms: index as i64 * 60_000,
                amount_micros: Some(7),
                properties: Default::default(),
            })
            .collect();
        fixture
            .owner
            .ingest(tenant.clone(), format!("seed-{batch}"), events)
            .await
            .unwrap();
    }
}

async fn soak(minimum: Duration) {
    let fixture = Fixture::configured(
        Duration::from_secs(30),
        ServerOptions {
            max_websockets: 2,
            send_timeout: Duration::from_secs(SEND_SECONDS),
            heartbeat_interval: Duration::from_secs(60),
            ..ServerOptions::default()
        },
        Some(4096),
    )
    .await;
    let tenant = TenantContext::new("one").unwrap();
    let other = TenantContext::new("other").unwrap();
    seed(&fixture).await;
    let baseline = fixture
        .owner
        .query(tenant.clone(), wide_query())
        .await
        .unwrap();
    let bytes = serde_json::to_vec(&baseline).unwrap().len();
    assert!(bytes > 2 * 1_048_576 && bytes < MAX_WIRE_BYTES);
    drop(baseline);
    verify(&fixture, 0, 8).await;
    let started = std::time::Instant::now();
    let mut cycles = 0;
    loop {
        let cleanup = fixture.server.telemetry_snapshot()["reads"]["snapshotCleanup"]["count"]
            .as_u64()
            .unwrap();
        let first = connect(&fixture, true).await;
        let second = connect(&fixture, true).await;
        // Neither peer polls after subscribe. Require both native evaluations
        // to finish while both complete sessions still own their socket slots.
        wait_for(&fixture, 8, |sample| {
            sample["reads"]["snapshotCleanup"]["count"]
                .as_u64()
                .unwrap()
                >= cleanup + 2
                && sample["reads"]["activeSnapshots"] == 0
                && sample["reads"]["waiting"] == 0
                && sample["gauges"]["websocketsActive"] == 2
        })
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            fixture.server.telemetry_snapshot()["counters"]["data_send_failures"],
            cycles * 2
        );
        assert_eq!(
            fixture.server.telemetry_snapshot()["gauges"]["websocketsActive"],
            2
        );
        // Saturating socket slots must neither admit a third session nor steal
        // HTTP/read/mutation capacity. This is a real HTTP upgrade rejection.
        match tokio_tungstenite::connect_async(format!("ws://{}/v1/subscribe", fixture.address))
            .await
        {
            Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE)
            }
            _ => panic!("third socket was not rejected at admission"),
        }
        let id = format!("during-stall-{cycles}");
        for context in [&tenant, &other] {
            let event = Event {
                event_id: id.clone(),
                subject_id: "user".into(),
                event: "visit".into(),
                event_time_ms: 1,
                amount_micros: Some(7),
                properties: Default::default(),
            };
            let receipt = fixture
                .owner
                .ingest(context.clone(), id.clone(), vec![event.clone()])
                .await
                .unwrap();
            let replay = fixture
                .owner
                .ingest(context.clone(), id.clone(), vec![event])
                .await
                .unwrap();
            assert!(replay.replayed);
            assert_eq!(receipt.commit_id, replay.commit_id);
        }
        let result: Value = fixture.query().send().await.unwrap().json().await.unwrap();
        assert_eq!(result["freshThroughCommit"], (10 + cycles * 2).to_string());
        let count: usize = result["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["count"].as_str().unwrap().parse::<usize>().unwrap())
            .sum();
        assert_eq!(count, cycles + 2); // One seed row plus the progress events.
        let other_result = fixture
            .owner
            .query(other.clone(), wide_query())
            .await
            .unwrap();
        assert_eq!(other_result.rows.len(), 1);
        assert_eq!(other_result.rows[0].count, (cycles + 1).to_string());
        assert_eq!(
            fixture.server.telemetry_snapshot()["counters"]["data_send_failures"],
            cycles * 2
        );
        wait_for(&fixture, SEND_SECONDS + 5, |sample| {
            sample["gauges"]["websocketsActive"] == 0
                && sample["counters"]["data_send_failures"] == (cycles + 1) * 2
        })
        .await;
        // Retain the unread TCP peers until after server reclamation. Dropping
        // them earlier would turn this into a disconnect test.
        drop((first, second));
        cycles += 1;
        verify(&fixture, cycles, 8 + cycles * 2).await;
        let sample = fixture.server.telemetry_snapshot();
        assert_eq!(sample["reads"]["waiting"], 0);
        assert_eq!(sample["reads"]["activeSnapshots"], 0);
        assert!(sample["reads"]["oldestSnapshotAgeUs"].is_null());
        assert_eq!(
            sample["reads"]["admitted"].as_u64().unwrap(),
            sample["reads"]["dequeued"].as_u64().unwrap()
                + sample["reads"]["discarded"].as_u64().unwrap()
        );
        assert_eq!(sample["counters"]["heartbeat_expired"], 0);
        assert_eq!(sample["counters"]["socket_native_deadlines"], 0);
        if started.elapsed() >= minimum {
            println!(
                "tcp_soak {}",
                json!({"cycles":cycles,"elapsedMs":started.elapsed().as_millis(),"seedRows":ROWS,"snapshotBytes":bytes,"uniqueProgressWrites":cycles * 2,"receiptReplays":cycles * 2,"sendFailures":cycles * 2,"verified":true})
            );
            break;
        }
    }
    fixture.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_sessions_reclaim_tcp_backpressure_and_reset_without_snapshot_leaks() {
    timeout(Duration::from_secs(90), soak(Duration::ZERO))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "three-minute real TCP soak; run explicitly after the normal suite"]
async fn three_minute_tcp_backpressure_soak() {
    timeout(Duration::from_secs(300), soak(Duration::from_secs(180)))
        .await
        .unwrap();
}

fn blocked_options() -> ServerOptions {
    ServerOptions {
        send_timeout: Duration::from_secs(30),
        heartbeat_interval: Duration::from_secs(120),
        ..ServerOptions::default()
    }
}

async fn refresh_peer(
    fixture: &Fixture,
) -> tokio_tungstenite::WebSocketStream<tokio::net::TcpStream> {
    let mut peer = connect(fixture, true).await;
    let frame = timeout(Duration::from_secs(10), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let wire: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    assert_eq!(wire["type"], "snapshot");
    assert_eq!(wire["result"]["freshThroughCommit"], "0");
    assert!(wire["result"]["rows"].as_array().unwrap().is_empty());
    peer // The empty baseline was fully consumed; no future update is polled.
}

async fn blocked(fixture: &Fixture, refreshing: bool) {
    wait_for(fixture, 10, |sample| {
        sample["gauges"]["websocketsActive"] == 2
            && sample["gauges"]["dataSendsActive"] == 2
            && sample["reads"]["activeSnapshots"] == 0
            && sample["reads"]["waiting"] == 0
            && sample["counters"]["setup_attempts"] == 2
            && (!refreshing || sample["counters"]["refresh_attempts"].as_u64().unwrap() >= 1)
            && sample["reads"]["snapshotCleanup"]["count"]
                .as_u64()
                .unwrap()
                >= if refreshing { 3 } else { 2 }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        fixture.server.telemetry_snapshot()["gauges"]["websocketsActive"],
        2
    );
    assert_eq!(
        fixture.server.telemetry_snapshot()["counters"]["data_send_failures"],
        0
    );
}

async fn progress(fixture: &Fixture) -> crate::IngestReceipt {
    let tenant = TenantContext::new("one").unwrap();
    let event = Event {
        event_id: "progress".into(),
        subject_id: "user".into(),
        event: "visit".into(),
        event_time_ms: 1,
        amount_micros: Some(7),
        properties: Default::default(),
    };
    let receipt = fixture
        .owner
        .ingest(tenant.clone(), "progress".into(), vec![event.clone()])
        .await
        .unwrap();
    let replay = fixture
        .owner
        .ingest(tenant.clone(), "progress".into(), vec![event])
        .await
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(receipt.commit_id, replay.commit_id);
    let result: Value = fixture.query().send().await.unwrap().json().await.unwrap();
    assert_eq!(result["freshThroughCommit"], receipt.commit_id);
    let count: usize = result["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["count"].as_str().unwrap().parse::<usize>().unwrap())
        .sum();
    assert_eq!(count, 2);
    receipt
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocked_refresh_send_times_out_then_resets_to_all_acknowledged_writes() {
    timeout(Duration::from_secs(100), async {
        let fixture =
            Fixture::configured(Duration::from_secs(30), blocked_options(), Some(4096)).await;
        fixture.writes.store(1024, Ordering::Relaxed);
        let peer = refresh_peer(&fixture).await;
        seed(&fixture).await;
        let auxiliary = connect(&fixture, true).await;
        blocked(&fixture, true).await;
        let receipt = progress(&fixture).await;
        assert_eq!(receipt.commit_id, "9");
        assert_eq!(
            fixture.server.telemetry_snapshot()["counters"]["data_send_failures"],
            0
        );
        wait_for(&fixture, 35, |sample| {
            sample["gauges"]["websocketsActive"] == 0
                && sample["counters"]["data_send_failures"] == 2
        })
        .await;
        drop((peer, auxiliary)); // Server reclamation must precede client teardown.
        fixture.writes.store(usize::MAX, Ordering::Relaxed);
        verify(&fixture, 1, 9).await;
        let sample = fixture.server.telemetry_snapshot();
        assert_eq!(sample["reads"]["activeSnapshots"], 0);
        assert_eq!(sample["reads"]["waiting"], 0);
        assert_eq!(sample["counters"]["heartbeat_expired"], 0);
        fixture.finish().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_drops_backpressured_initial_and_refresh_sends_before_the_send_deadline() {
    timeout(Duration::from_secs(120), async {
        for refreshing in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("shutdown-backpressure.duckdb");
            let fixture = Fixture::configured_at(
                &path,
                Duration::from_secs(30),
                blocked_options(),
                Some(4096),
            )
            .await;
            fixture.writes.store(1024, Ordering::Relaxed);
            let (peer, receipt) = if refreshing {
                let peer = refresh_peer(&fixture).await;
                seed(&fixture).await;
                let receipt = progress(&fixture).await;
                (peer, receipt)
            } else {
                seed(&fixture).await;
                let receipt = progress(&fixture).await;
                (connect(&fixture, true).await, receipt)
            };
            let auxiliary = connect(&fixture, true).await;
            // Observe the active data sends AFTER all durable-write/HTTP work.
            // Otherwise a phase transition between sends can produce a false
            // shutdown precondition, despite earlier socket occupancy.
            blocked(&fixture, refreshing).await;
            let server = fixture.server.clone();
            assert_eq!(
                server.telemetry_snapshot()["counters"]["data_send_failures"],
                0
            );
            assert_eq!(
                server.telemetry_snapshot()["gauges"]["dataSendsActive"],
                2,
                "refreshing={refreshing}"
            );
            // Unread peers stay alive. Waiting for the 30-second send budget
            // would fail this five-second graceful shutdown fixture guard.
            let stopped = timeout(Duration::from_secs(5), async {
                fixture.finish().await;
                // Axum's HTTP serve future does not join spawned upgrade
                // callbacks. Include their reclamation in the same guard.
                while server.telemetry_snapshot()["gauges"]["websocketsActive"] != 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            assert!(
                stopped.is_ok(),
                "refreshing={refreshing}; shutdown telemetry={}",
                server.telemetry_snapshot()
            );
            let sample = server.telemetry_snapshot();
            assert_eq!(sample["gauges"]["websocketsActive"], 0);
            assert_eq!(sample["reads"]["activeSnapshots"], 0);
            assert_eq!(sample["reads"]["waiting"], 0);
            assert_eq!(sample["gauges"]["dataSendsActive"], 0);
            assert_eq!(
                sample["counters"]["data_send_failures"], 2,
                "refreshing={refreshing}; telemetry={sample}"
            );
            assert!(sample["reads"]["oldestSnapshotAgeUs"].is_null());
            assert_eq!(sample["counters"]["heartbeat_expired"], 0);
            drop((peer, auxiliary, server));
            let (owner, worker) = Coordinator::start(&path, 8).unwrap();
            let tenant = TenantContext::new("one").unwrap();
            let result = owner.query(tenant.clone(), wide_query()).await.unwrap();
            assert_eq!(result.fresh_through_commit, receipt.commit_id);
            assert_eq!(result.rows.len(), ROWS + 1);
            assert_eq!(
                result
                    .rows
                    .iter()
                    .map(|row| row.count.parse::<usize>().unwrap())
                    .sum::<usize>(),
                ROWS + 1
            );
            assert_eq!(
                result
                    .rows
                    .iter()
                    .map(|row| row.total_amount_micros.parse::<i64>().unwrap())
                    .sum::<i64>(),
                (ROWS + 1) as i64 * 7
            );
            let replay = owner
                .ingest(
                    tenant,
                    "progress".into(),
                    vec![Event {
                        event_id: "progress".into(),
                        subject_id: "user".into(),
                        event: "visit".into(),
                        event_time_ms: 1,
                        amount_micros: Some(7),
                        properties: Default::default(),
                    }],
                )
                .await
                .unwrap();
            assert!(replay.replayed);
            assert_eq!(replay.commit_id, receipt.commit_id);
            worker.shutdown().await.unwrap();
        }
    })
    .await
    .unwrap();
}
