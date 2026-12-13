use analytics_db::{Coordinator, Event, TenantContext, TimeseriesQuery};

fn tenant(id: &str) -> TenantContext {
    TenantContext::new(id).unwrap()
}

fn query() -> TimeseriesQuery {
    TimeseriesQuery {
        from_ms: 0,
        to_ms: 60_000,
        event: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_read_snapshots_match_a_commit_oracle_during_duplicate_and_late_ingestion() {
    let (owner, worker) = Coordinator::start(":memory:", 64).unwrap();
    let mut readers = Vec::new();
    for index in 0..8 {
        let owner = owner.clone();
        readers.push(tokio::spawn(async move {
            let odd = index % 2 == 0;
            let tenant = tenant(if odd { "odd" } else { "even" });
            let mut previous = 0;
            for _ in 0..40 {
                let result = owner.query(tenant.clone(), query()).await.unwrap();
                let head: u64 = result.fresh_through_commit.parse().unwrap();
                assert!(head >= previous);
                previous = head;
                let count = if odd { head.div_ceil(2) } else { head / 2 };
                let sum = if odd {
                    count * count
                } else {
                    count * (count + 1)
                };
                if count == 0 {
                    assert!(result.rows.is_empty());
                } else {
                    assert_eq!(result.rows.len(), 1);
                    assert_eq!(result.rows[0].count, count.to_string());
                    assert_eq!(result.rows[0].total_amount_micros, sum.to_string());
                }
            }
        }));
    }
    for sequence in 1..=32 {
        let tenant = tenant(if sequence % 2 == 1 { "odd" } else { "even" });
        // IDs deliberately collide across tenants; timestamps arrive backwards.
        let event = Event {
            event_id: format!("event-{}", (sequence + 1) / 2),
            subject_id: "subject".into(),
            event: "visit".into(),
            event_time_ms: 60_000 - sequence,
            amount_micros: Some(sequence),
            properties: Default::default(),
        };
        let id = format!("request-{}", (sequence + 1) / 2);
        let receipt = owner
            .ingest(tenant.clone(), id.clone(), vec![event.clone()])
            .await
            .unwrap();
        assert_eq!(receipt.commit_id, sequence.to_string());
        let replay = owner.ingest(tenant, id, vec![event]).await.unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.commit_id, receipt.commit_id);
    }
    for reader in readers {
        reader.await.unwrap();
    }
    let (subscription, result) = owner.subscribe(tenant("odd"), query()).await.unwrap();
    assert_eq!(result.fresh_through_commit, "32");
    assert_eq!(result.rows[0].count, "16");
    assert_eq!(result.rows[0].total_amount_micros, "256");
    let (subscription, update) = owner.refresh(subscription).await.unwrap();
    assert!(update.is_none());
    assert_eq!(subscription.fresh_through_commit(), "32");
    worker.shutdown().await.unwrap();
}
