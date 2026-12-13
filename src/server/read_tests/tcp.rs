//! Complete Axum/WebSocket sessions on real loopback TCP, without test send hooks.
use super::*;
use tokio_tungstenite::tungstenite::Message as Frame;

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
    timeout(Duration::from_secs(seconds), async {
        loop {
            if predicate(&fixture.server.telemetry_snapshot()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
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
