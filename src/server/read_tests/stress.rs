// Private server fixtures; no production test hooks.
use super::*;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message as Frame, protocol::Role},
};

fn event(id: &str) -> Event {
    Event {
        event_id: id.into(),
        subject_id: "user".into(),
        event: "visit".into(),
        event_time_ms: 1,
        amount_micros: Some(7),
        properties: Default::default(),
    }
}

async fn idle(fixture: &Fixture) {
    timeout(Duration::from_secs(5), async {
        loop {
            let sample = fixture.server.telemetry_snapshot();
            if sample["reads"]["waiting"] == 0
                && sample["reads"]["activeSnapshots"] == 0
                && sample["gauges"]["websocketsActive"] == 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let sample = fixture.server.telemetry_snapshot();
    assert!(sample["reads"]["oldestSnapshotAgeUs"].is_null());
    assert!(sample["reads"]["oldestStoppingSnapshotAgeUs"].is_null());
    assert_eq!(sample["reads"]["stoppingSnapshots"], 0);
    assert_eq!(
        sample["reads"]["admitted"].as_u64().unwrap(),
        sample["reads"]["dequeued"].as_u64().unwrap()
            + sample["reads"]["discarded"].as_u64().unwrap()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prolonged_overload_keeps_writes_atomic_and_recovers_across_cycles() {
    let fixture = Fixture::start(Duration::from_secs(120), Duration::from_secs(2)).await;
    let tenant = TenantContext::new("one").unwrap();
    let other = TenantContext::new("other").unwrap();
    for cycle in 0..3 {
        let mut socket = fixture.socket().await;
        assert_eq!(
            serde_json::from_str::<Value>(socket.next().await.unwrap().unwrap().to_text().unwrap())
                .unwrap()["type"],
            "snapshot"
        );
        let (held, queued) = saturate_reads(&fixture).await;
        // Continue delivering notifications beyond the original admission
        // window. They must not renew that window or consume write slots.
        for step in 0..20 {
            let id = format!("{cycle}-{step}");
            for context in [&tenant, &other] {
                let receipt = timeout(
                    Duration::from_secs(5),
                    fixture
                        .owner
                        .ingest(context.clone(), id.clone(), vec![event(&id)]),
                )
                .await
                .unwrap()
                .unwrap();
                let replay = fixture
                    .owner
                    .ingest(context.clone(), id.clone(), vec![event(&id)])
                    .await
                    .unwrap();
                assert!(replay.replayed);
                assert_eq!(receipt.commit_id, replay.commit_id);
            }
            assert_eq!(
                fixture.query().send().await.unwrap().status(),
                StatusCode::SERVICE_UNAVAILABLE
            );
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        let sample = fixture.server.telemetry_snapshot();
        assert_eq!(sample["counters"]["refresh_admission_timeouts"], cycle + 1);
        assert!(sample["counters"]["refresh_deferred"].as_u64().unwrap() >= 2 * (cycle + 1));
        let frame = timeout(Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let wire: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(wire["error"]["code"], "overloaded");
        drop(socket);
        for release in held {
            release.send(()).unwrap();
        }
        for result in queued {
            result.await.unwrap().unwrap();
        }
        idle(&fixture).await;
        for context in [&tenant, &other] {
            let result = fixture
                .owner
                .query(
                    context.clone(),
                    TimeseriesQuery {
                        from_ms: 0,
                        to_ms: 60000,
                        event: None,
                    },
                )
                .await
                .unwrap();
            assert_eq!(result.rows[0].count, ((cycle + 1) * 20).to_string());
            assert_eq!(
                result.rows[0].total_amount_micros,
                ((cycle + 1) * 140).to_string()
            );
            assert_eq!(result.fresh_through_commit, ((cycle + 1) * 40).to_string());
        }
    }
    let mut recovered = fixture.socket().await;
    let frame = recovered.next().await.unwrap().unwrap();
    let wire: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    assert_eq!(wire["result"]["freshThroughCommit"], "120");
    assert_eq!(wire["result"]["rows"][0]["count"], "60");
    drop(recovered);
    idle(&fixture).await;
    fixture.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nonreading_peers_release_socket_permits_and_reconnect_to_exact_results() {
    let fixture = Fixture::with_heartbeat(
        Duration::from_secs(30),
        Duration::from_secs(10),
        Duration::from_secs(1),
    )
    .await;
    for cycle in 0..3 {
        let mut socket = fixture.socket().await;
        socket.next().await.unwrap().unwrap();
        // Keep the TCP/WebSocket connection open without polling it: even
        // tungstenite's automatic Pong handling cannot run on this peer.
        write(&fixture, &format!("silent-{cycle}")).await;
        idle(&fixture).await;
        assert_eq!(
            fixture.server.telemetry_snapshot()["counters"]["heartbeat_expired"],
            cycle + 1
        );
        let result: Value = fixture.query().send().await.unwrap().json().await.unwrap();
        assert_eq!(result["rows"][0]["count"], (cycle + 1).to_string());
        drop(socket);
    }
    let mut socket = fixture.socket().await;
    let frame = socket.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(frame.to_text().unwrap()).unwrap()["result"]["freshThroughCommit"],
        "3"
    );
    drop(socket);
    idle(&fixture).await;
    fixture.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backpressured_websocket_send_expires_without_pinning_native_snapshot() {
    let fixture = Fixture::start(Duration::from_secs(30), Duration::from_secs(10)).await;
    write(&fixture, "before-stall").await;
    let (_, result) = fixture
        .owner
        .subscribe(
            TenantContext::new("one").unwrap(),
            TimeseriesQuery {
                from_ms: 0,
                to_ms: 60000,
                event: None,
            },
        )
        .await
        .unwrap();
    let text = json!({"type":"snapshot","result":result}).to_string();
    // Real WebSocket framing over a fixed 64-byte transport, with no reader.
    // This isolates backpressure from platform TCP autotuning. It exercises
    // the production data-send deadline helper, not a full socket_session.
    let (transport, _unread_peer) = tokio::io::duplex(64);
    let mut socket = WebSocketStream::from_raw_socket(transport, Role::Server, None).await;
    let (entered, ready) = oneshot::channel();
    let mut sending = tokio::spawn(async move {
        send_before_deadline(
            async {
                let mut send = Box::pin(socket.send(Frame::Text(text.into())));
                std::future::poll_fn(|cx| {
                    assert!(
                        send.as_mut().poll(cx).is_pending(),
                        "transport did not block"
                    );
                    std::task::Poll::Ready(())
                })
                .await;
                entered.send(()).unwrap();
                send.await
            },
            Duration::from_secs(10),
        )
        .await
    });
    ready.await.unwrap();
    assert_eq!(
        fixture.server.telemetry_snapshot()["reads"]["activeSnapshots"],
        0
    );
    // The socket remains blocked while coordinated writes and reads finish.
    write(&fixture, "during-stall").await;
    let result: Value = fixture.query().send().await.unwrap().json().await.unwrap();
    assert_eq!(result["freshThroughCommit"], "2");
    assert_eq!(result["rows"][0]["totalAmountMicros"], "14");
    assert!(!sending.is_finished());
    assert!(
        !timeout(Duration::from_secs(15), &mut sending)
            .await
            .unwrap()
            .unwrap()
    );
    idle(&fixture).await;
    fixture.finish().await;
}
