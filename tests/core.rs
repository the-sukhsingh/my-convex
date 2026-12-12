use analytics_db::{AnalyticsError, Engine, Event, TenantContext, TimeseriesQuery};
use serde_json::json;

fn tenant(name: &str) -> TenantContext {
    TenantContext::new(name).unwrap()
}

fn event(id: &str, time: i64, amount: i64) -> Event {
    Event {
        event_id: id.into(),
        subject_id: "subject".into(),
        event: "purchase".into(),
        event_time_ms: time,
        amount_micros: Some(amount),
        properties: Default::default(),
    }
}

fn range(from: i64, to: i64) -> TimeseriesQuery {
    TimeseriesQuery {
        from_ms: from,
        to_ms: to,
        event: None,
    }
}

#[test]
fn duplicates_do_not_inflate_counts_or_money() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    let first = event("a", 10, 12);
    let receipt = db
        .ingest(&tenant, "r1", &[first.clone(), first.clone()])
        .unwrap();
    assert_eq!((receipt.inserted, receipt.duplicates), (1, 1));
    let receipt = db
        .ingest(&tenant, "r2", &[first, event("b", 20, -2)])
        .unwrap();
    assert_eq!((receipt.inserted, receipt.duplicates), (1, 1));
    let result = db
        .snapshot()
        .unwrap()
        .timeseries(&tenant, &range(0, 60_000))
        .unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].count, "2");
    assert_eq!(result.rows[0].total_amount_micros, "10");
}

#[test]
fn request_replay_returns_original_receipt_without_a_commit() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    let events = [event("a", 0, 1)];
    let original = db.ingest(&tenant, "request", &events).unwrap();
    let repeated = db.ingest(&tenant, "request", &events).unwrap();
    assert_eq!(original.commit_id, repeated.commit_id);
    assert!(repeated.replayed);
    assert_eq!(repeated.inserted, 1);
    assert_eq!(db.snapshot().unwrap().commit_id(), "1");
    assert!(matches!(
        db.ingest(&tenant, "request", &[event("a", 0, 2)]),
        Err(AnalyticsError::Conflict(_))
    ));
    assert_eq!(db.snapshot().unwrap().commit_id(), "1");
}

#[test]
fn conflicting_event_rolls_back_other_events_in_its_batch() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    db.ingest(&tenant, "original", &[event("a", 0, 7)]).unwrap();
    assert!(matches!(
        db.ingest(
            &tenant,
            "conflict",
            &[event("new", 0, 99), event("a", 0, 8)]
        ),
        Err(AnalyticsError::Conflict(_))
    ));
    let result = db
        .snapshot()
        .unwrap()
        .timeseries(&tenant, &range(0, 60_000))
        .unwrap();
    assert_eq!(result.fresh_through_commit, "1");
    assert_eq!(result.rows[0].count, "1");
    assert_eq!(result.rows[0].total_amount_micros, "7");
    // A failed request did not consume the ID or leave staging data behind.
    assert_eq!(
        db.ingest(&tenant, "conflict", &[event("new", 0, 99)])
            .unwrap()
            .inserted,
        1
    );
}

#[test]
fn conflicting_duplicate_inside_batch_has_no_effect() {
    let mut db = Engine::open(":memory:").unwrap();
    assert!(matches!(
        db.ingest(
            &tenant("one"),
            "request",
            &[event("a", 0, 1), event("a", 0, 2)]
        ),
        Err(AnalyticsError::Conflict(_))
    ));
    assert_eq!(db.snapshot().unwrap().commit_id(), "0");
}

#[test]
fn tenant_scope_covers_events_receipts_queries_and_subscriptions() {
    let mut db = Engine::open(":memory:").unwrap();
    let one = tenant("one");
    let two = tenant("two");
    let (mut watched, initial) = db.subscribe(&one, range(0, 60_000)).unwrap();
    assert!(initial.rows.is_empty());
    db.ingest(&two, "same-request", &[event("same-event", 0, 22)])
        .unwrap();
    assert!(watched.refresh(&db).unwrap().is_none());
    db.ingest(&one, "same-request", &[event("same-event", 0, 11)])
        .unwrap();
    assert_eq!(
        watched.refresh(&db).unwrap().unwrap().rows[0].total_amount_micros,
        "11"
    );
    assert_eq!(
        db.snapshot()
            .unwrap()
            .timeseries(&two, &range(0, 60_000))
            .unwrap()
            .rows[0]
            .total_amount_micros,
        "22"
    );
}

#[test]
fn pinned_snapshot_stays_consistent_while_later_writes_commit() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    db.ingest(&tenant, "r1", &[event("a", 0, 1)]).unwrap();
    let old = db.snapshot().unwrap();
    db.ingest(&tenant, "r2", &[event("b", 0, 2)]).unwrap();
    let original = old.timeseries(&tenant, &range(0, 60_000)).unwrap();
    assert_eq!(original.fresh_through_commit, "1");
    assert_eq!(original.rows[0].count, "1");
    assert_eq!(
        old.timeseries(&tenant, &range(0, 60_000)).unwrap(),
        original
    );
    let latest = db
        .snapshot()
        .unwrap()
        .timeseries(&tenant, &range(0, 60_000))
        .unwrap();
    assert_eq!(latest.fresh_through_commit, "2");
    assert_eq!(latest.rows[0].count, "2");
}

#[test]
fn empty_subscription_catches_a_commit_before_its_first_refresh() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    let (mut watch, initial) = db.subscribe(&tenant, range(0, 60_000)).unwrap();
    assert!(initial.rows.is_empty());
    // Models the interval between initial evaluation and transport registration.
    db.ingest(&tenant, "r1", &[event("a", 0, 10)]).unwrap();
    db.ingest(&tenant, "r2", &[event("b", 0, 20)]).unwrap();
    let updated = watch.refresh(&db).unwrap().unwrap();
    assert_eq!(updated.fresh_through_commit, "2");
    assert_eq!(updated.rows[0].count, "2");
    assert!(watch.refresh(&db).unwrap().is_none());
}

#[test]
fn irrelevant_changes_are_skipped_but_late_events_refresh_historical_buckets() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    let (mut watch, _) = db.subscribe(&tenant, range(0, 60_000)).unwrap();
    db.ingest(&tenant, "newer", &[event("new", 120_000, 1)])
        .unwrap();
    assert!(watch.refresh(&db).unwrap().is_none());
    db.ingest(&tenant, "late", &[event("late", 1, 2)]).unwrap();
    assert_eq!(
        watch.refresh(&db).unwrap().unwrap().rows[0].total_amount_micros,
        "2"
    );
}

#[test]
fn bucket_boundaries_are_half_open_and_ordered() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    db.ingest(
        &tenant,
        "r1",
        &[event("b", 60_000, 2), event("a", 59_999, 1)],
    )
    .unwrap();
    let rows = db
        .snapshot()
        .unwrap()
        .timeseries(&tenant, &range(0, 120_000))
        .unwrap()
        .rows;
    assert_eq!(
        rows.iter()
            .map(|row| row.bucket_start_ms)
            .collect::<Vec<_>>(),
        vec![0, 60_000]
    );
    assert_eq!(
        db.snapshot()
            .unwrap()
            .timeseries(&tenant, &range(60_000, 120_000))
            .unwrap()
            .rows
            .len(),
        1
    );
    assert!(
        db.snapshot()
            .unwrap()
            .timeseries(&tenant, &range(1, 60_000))
            .is_err()
    );
}

#[test]
fn last_supported_event_time_has_a_valid_half_open_query_range() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    let last = 253_402_300_799_999;
    db.ingest(&tenant, "last", &[event("last", last, 1)])
        .unwrap();
    let result = db
        .snapshot()
        .unwrap()
        .timeseries(&tenant, &range(last / 60_000 * 60_000, last + 1))
        .unwrap();
    assert_eq!(result.rows[0].count, "1");
}

#[test]
fn event_filter_and_null_amount_have_defined_results() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    let mut visit = event("visit", 0, 0);
    visit.event = "visit".into();
    visit.amount_micros = None;
    db.ingest(&tenant, "r1", &[visit, event("buy", 0, 12)])
        .unwrap();
    let mut query = range(0, 60_000);
    query.event = Some("visit".into());
    let result = db.snapshot().unwrap().timeseries(&tenant, &query).unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].count, "1");
    assert_eq!(result.rows[0].total_amount_micros, "0");
}

#[test]
fn numeric_values_remain_lossless_at_the_json_boundary() {
    let mut input = serde_json::to_value(event("big", 0, i64::MAX)).unwrap();
    assert_eq!(input["amountMicros"], i64::MAX.to_string());
    assert_eq!(
        serde_json::from_value::<Event>(input.clone())
            .unwrap()
            .amount_micros,
        Some(i64::MAX)
    );
    input["amountMicros"] = json!(42);
    assert!(serde_json::from_value::<Event>(input).is_err());
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    db.ingest(
        &tenant,
        "r1",
        &[event("a", 0, i64::MAX), event("b", 0, i64::MAX)],
    )
    .unwrap();
    let result = db
        .snapshot()
        .unwrap()
        .timeseries(&tenant, &range(0, 60_000))
        .unwrap();
    assert_eq!(
        result.rows[0].total_amount_micros,
        (i64::MAX as i128 * 2).to_string()
    );
}

#[test]
fn excessive_breakdown_results_fail_instead_of_truncating() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    for start in (0..10_001).step_by(1000) {
        let events: Vec<Event> = (start..(start + 1000).min(10_001))
            .map(|i| {
                let mut item = event(&format!("event-{i}"), 0, 1);
                item.event = format!("kind-{i}");
                item
            })
            .collect();
        db.ingest(&tenant, &format!("batch-{start}"), &events)
            .unwrap();
    }
    assert!(matches!(
        db.snapshot()
            .unwrap()
            .timeseries(&tenant, &range(0, 60_000)),
        Err(AnalyticsError::InvalidInput(_))
    ));
}

#[test]
fn invalid_and_oversized_batches_do_not_advance_the_commit() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    assert!(db.ingest(&tenant, "empty", &[]).is_err());
    assert!(
        db.ingest(&tenant, "bad-time", &[event("a", -1, 0)])
            .is_err()
    );
    assert!(
        db.ingest(&tenant, "many", &vec![event("a", 0, 0); 10_001])
            .is_err()
    );
    let mut oversized = event("large", 0, 0);
    oversized
        .properties
        .insert("payload".into(), json!("x".repeat(1_048_576)));
    assert!(db.ingest(&tenant, "large", &[oversized]).is_err());
    assert_eq!(db.snapshot().unwrap().commit_id(), "0");
    assert!(TenantContext::new(" ").is_err());
}

#[test]
fn receipts_rollups_and_journal_survive_reopening_the_database() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("analytics.duckdb");
    let tenant = tenant("one");
    let events = [event("a", 0, 7)];
    let (mut watch, _) = {
        let mut db = Engine::open(&path).unwrap();
        let watched = db.subscribe(&tenant, range(0, 60_000)).unwrap();
        db.ingest(&tenant, "request", &events).unwrap();
        watched
    };
    let mut db = Engine::open(&path).unwrap();
    let result = watch.refresh(&db).unwrap().unwrap();
    assert_eq!(result.rows[0].total_amount_micros, "7");
    assert!(db.ingest(&tenant, "request", &events).unwrap().replayed);
    assert_eq!(db.snapshot().unwrap().commit_id(), "1");
}

#[test]
fn duplicate_only_requests_do_not_invalidate_a_subscription() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    let events = [event("a", 0, 7)];
    db.ingest(&tenant, "first", &events).unwrap();
    let (mut watch, _) = db.subscribe(&tenant, range(0, 60_000)).unwrap();
    let receipt = db.ingest(&tenant, "second", &events).unwrap();
    assert_eq!((receipt.inserted, receipt.duplicates), (0, 1));
    assert_eq!(receipt.commit_id, "2");
    assert!(watch.refresh(&db).unwrap().is_none());
}

#[test]
fn generated_batches_match_an_independent_reference_aggregate() {
    use std::collections::BTreeMap;
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one");
    let mut reference: BTreeMap<(i64, String), (u64, i128)> = BTreeMap::new();
    let events: Vec<Event> = (0..1200)
        .map(|i| {
            // Out-of-order timestamps and negative amounts exercise delta merging.
            let time = ((i * 7919) % 600_000) as i64;
            let mut item = event(&format!("event-{i}"), time, i as i64 - 600);
            item.event = format!("kind-{}", i % 7);
            let value = reference
                .entry((time / 60_000 * 60_000, item.event.clone()))
                .or_default();
            value.0 += 1;
            value.1 += item.amount_micros.unwrap() as i128;
            item
        })
        .collect();
    for (i, chunk) in events.chunks(100).enumerate() {
        db.ingest(&tenant, &format!("batch-{i}"), chunk).unwrap();
        db.ingest(&tenant, &format!("duplicate-{i}"), chunk)
            .unwrap();
    }
    let result = db
        .snapshot()
        .unwrap()
        .timeseries(&tenant, &range(0, 600_000))
        .unwrap();
    let actual: BTreeMap<_, _> = result
        .rows
        .into_iter()
        .map(|row| {
            (
                (row.bucket_start_ms, row.event),
                (
                    row.count.parse::<u64>().unwrap(),
                    row.total_amount_micros.parse::<i128>().unwrap(),
                ),
            )
        })
        .collect();
    assert_eq!(actual, reference);
}

#[test]
fn query_values_are_data_even_when_they_look_like_sql() {
    let mut db = Engine::open(":memory:").unwrap();
    let tenant = tenant("one' OR true --");
    let mut item = event("a", 0, 7);
    item.event = "purchase'; DROP TABLE events; --".into();
    db.ingest(&tenant, "request", std::slice::from_ref(&item))
        .unwrap();
    let mut query = range(0, 60_000);
    query.event = Some(item.event.clone());
    assert_eq!(
        db.snapshot()
            .unwrap()
            .timeseries(&tenant, &query)
            .unwrap()
            .rows[0]
            .count,
        "1"
    );
    assert!(
        db.snapshot()
            .unwrap()
            .timeseries(&TenantContext::new("other").unwrap(), &query)
            .unwrap()
            .rows
            .is_empty()
    );
}

#[test]
fn unclean_process_exit_recovers_the_wal_and_original_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("unclean.duckdb");
    let tenant = tenant("recovery");
    let (mut watch, _) = {
        let db = Engine::open(&path).unwrap();
        db.subscribe(&tenant, range(0, 60_000)).unwrap()
    };
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "recovery_child", "--nocapture"])
        .env("ANALYTICS_DB_RECOVERY_PROBE_PATH", &path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let wal = path.with_extension("duckdb.wal");
    assert!(
        std::fs::metadata(&wal).unwrap().len() > 0,
        "child must leave an uncheckpointed WAL"
    );
    let mut db = Engine::open(&path).unwrap();
    let recovered = watch.refresh(&db).unwrap().unwrap();
    assert_eq!(recovered.rows[0].total_amount_micros, "7");
    let retry = db
        .ingest(&tenant, "unclean-request", &[event("unclean-event", 0, 7)])
        .unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.commit_id, "1");
}

#[test]
fn recovery_child() {
    let Some(path) = std::env::var_os("ANALYTICS_DB_RECOVERY_PROBE_PATH") else {
        return;
    };
    let mut db = Engine::open(path).unwrap();
    db.ingest(
        &tenant("recovery"),
        "unclean-request",
        &[event("unclean-event", 0, 7)],
    )
    .unwrap();
    // Deliberately bypass Rust destructors: the connection cannot cleanly
    // checkpoint or close. The parent verifies WAL recovery and a lost-ack retry.
    std::process::exit(0);
}
