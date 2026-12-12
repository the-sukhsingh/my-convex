use analytics_db::{
    AnalyticsError, Coordinator, Engine, Event, SchemaDeployment, TenantContext, TimeseriesQuery,
};
use serde_json::{Value, json};

fn tenant(name: &str) -> TenantContext {
    TenantContext::new(name).unwrap()
}
fn manifest(fields: Value) -> Value {
    json!({"version":1,"tables":{"events":{"kind":"immutable-events","events":{
        "purchase":{"type":"object","fields":fields}
    }}}})
}
fn request(id: &str, expected: &str, schema: Value) -> SchemaDeployment {
    SchemaDeployment {
        request_id: id.into(),
        expected_version: expected.into(),
        schema,
    }
}
fn event(id: &str, properties: Value) -> Event {
    Event {
        event_id: id.into(),
        subject_id: "subject".into(),
        event: "purchase".into(),
        event_time_ms: 1,
        amount_micros: Some(7),
        properties: properties.as_object().unwrap().clone(),
    }
}
fn range() -> TimeseriesQuery {
    TimeseriesQuery {
        from_ms: 0,
        to_ms: 60_000,
        event: None,
    }
}

#[test]
fn active_schema_rejects_direct_ingest_atomically_and_keeps_tenants_separate() {
    let mut db = Engine::open(":memory:").unwrap();
    let (one, other) = (tenant("one"), tenant("other"));
    let schema = manifest(json!({"plan":{"type":"Unicode string"}}));
    let receipt = db
        .deploy_schema(&one, &request("deploy", "0", schema))
        .unwrap();
    assert_eq!(receipt.version, "1");
    assert_eq!(receipt.commit_id, "1");
    assert_eq!(receipt.validated_events, 0);
    let valid = event("valid", json!({"plan":"pro"}));
    let invalid = event("invalid", json!({"plan":12,"secret":"never echo this"}));
    let failure = db
        .ingest(&one, "batch", &[valid.clone(), invalid.clone()])
        .unwrap_err();
    assert!(matches!(failure, AnalyticsError::SchemaValidation(_)));
    assert!(!failure.to_string().contains("never echo this"));
    assert_eq!(db.snapshot().unwrap().commit_id(), "1");
    assert!(
        db.snapshot()
            .unwrap()
            .timeseries(&one, &range())
            .unwrap()
            .rows
            .is_empty()
    );
    // No receipt/event identity escaped the rejected transaction.
    assert_eq!(db.ingest(&one, "batch", &[valid]).unwrap().inserted, 1);
    assert_eq!(db.ingest(&other, "batch", &[invalid]).unwrap().inserted, 1);
    assert!(db.schema_status(&other).unwrap().active.is_none());
    let mut undeclared = event("new-kind", json!({"plan":"pro"}));
    undeclared.event = "not-declared".into();
    assert!(matches!(
        db.ingest(&one, "unknown", &[undeclared]),
        Err(AnalyticsError::SchemaValidation(_))
    ));
}

#[test]
fn deployment_checks_history_and_failed_changes_leave_the_active_catalog_untouched() {
    let mut db = Engine::open(":memory:").unwrap();
    let one = tenant("one");
    let row = event("old", json!({"plan":"pro"}));
    let original = db.ingest(&one, "old", std::slice::from_ref(&row)).unwrap();
    let incompatible = request(
        "deploy",
        "0",
        manifest(json!({"plan":{"type":"finite number"}})),
    );
    assert!(matches!(
        db.deploy_schema(&one, &incompatible),
        Err(AnalyticsError::SchemaIncompatible(_))
    ));
    assert!(db.schema_status(&one).unwrap().active.is_none());
    assert_eq!(db.snapshot().unwrap().commit_id(), original.commit_id);
    let first = request(
        "deploy",
        "0",
        manifest(json!({"plan":{"type":"Unicode string"}})),
    );
    let deployed = db.deploy_schema(&one, &first).unwrap();
    assert_eq!(deployed.validated_events, 1);
    let required = request(
        "required",
        "1",
        manifest(json!({"plan":{"type":"Unicode string"},"new":{"type":"boolean"}})),
    );
    assert!(matches!(
        db.deploy_schema(&one, &required),
        Err(AnalyticsError::SchemaIncompatible(_))
    ));
    let optional = request(
        "optional",
        "1",
        manifest(
            json!({"plan":{"type":"Unicode string"},"new":{"type":"optional","value":{"type":"boolean"}}}),
        ),
    );
    let second = db.deploy_schema(&one, &optional).unwrap();
    assert_eq!(second.version, "2");
    let replay = db.deploy_schema(&one, &first).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.version, "1");
    assert_eq!(replay.commit_id, deployed.commit_id);
    assert_eq!(db.schema_status(&one).unwrap().active.unwrap().version, "2");
    assert_eq!(db.snapshot().unwrap().commit_id(), second.commit_id);
    assert!(db.ingest(&one, "old", &[row]).unwrap().replayed);
    assert!(matches!(
        db.deploy_schema(&one, &request("stale", "1", first.schema.clone())),
        Err(AnalyticsError::SchemaConflict(_))
    ));
    assert!(matches!(
        db.deploy_schema(&one, &request("deploy", "0", optional.schema)),
        Err(AnalyticsError::Conflict(_))
    ));
}

#[test]
fn catalog_and_validation_survive_reopen_with_the_original_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("schema.duckdb");
    let one = tenant("one");
    let deployment = request(
        "schema",
        "0",
        manifest(json!({"plan":{"type":"Unicode string"}})),
    );
    let hash;
    {
        let mut db = Engine::open(&path).unwrap();
        hash = db.deploy_schema(&one, &deployment).unwrap().schema_hash;
        db.ingest(&one, "one", &[event("one", json!({"plan":"pro"}))])
            .unwrap();
    }
    let mut db = Engine::open(&path).unwrap();
    let active = db.schema_status(&one).unwrap().active.unwrap();
    assert_eq!(active.schema_hash, hash);
    assert_eq!(active.schema, deployment.schema);
    assert!(db.deploy_schema(&one, &deployment).unwrap().replayed);
    assert!(matches!(
        db.ingest(&one, "bad", &[event("bad", json!({}))]),
        Err(AnalyticsError::SchemaValidation(_))
    ));
}

#[test]
fn all_sdk_validator_kinds_have_server_wire_semantics() {
    let mut db = Engine::open(":memory:").unwrap();
    let one = tenant("one");
    let schema = manifest(json!({
        "s":{"type":"Unicode string"}, "n":{"type":"finite number"},"b":{"type":"boolean"},"nil":{"type":"null"},
        "time":{"type":"UTC millisecond timestamp"},"money":{"type":"signed int64 bigint"},
        "kind":{"type":"literal","value":"pro"},
        "tags":{"type":"array","value":{"type":"Unicode string"}},
        "nested":{"type":"object","fields":{"ok":{"type":"boolean"}}},
        "optional":{"type":"optional","value":{"type":"Unicode string"}},
        "union":{"type":"union","values":[{"type":"finite number"},{"type":"null"}]},
        "maybe":{"type":"union","values":[{"type":"optional","value":{"type":"boolean"}},{"type":"null"}]}
    }));
    db.deploy_schema(&one, &request("all", "0", schema))
        .unwrap();
    let valid = json!({"s":"hello","n":1.5,"b":true,"nil":null,"time":253402300799999u64,
        "money":"-9223372036854775808","kind":"pro","tags":["a"],"nested":{"ok":true},"union":null});
    db.ingest(&one, "valid", &[event("valid", valid.clone())])
        .unwrap();
    for (i, (key, value)) in [
        ("money", json!(9223372036854775807u64)),
        ("money", json!("9223372036854775808")),
        ("money", json!("01")),
        ("money", json!("+1")),
        ("money", json!("-0")),
        ("time", json!(1.5)),
        ("time", json!(-1)),
        ("nested", json!({"ok":true,"extra":false})),
        ("optional", json!(null)),
        ("tags", json!([null])),
        ("kind", json!("free")),
        ("union", json!("1")),
        ("s", json!(true)),
        ("nil", json!(false)),
    ]
    .into_iter()
    .enumerate()
    {
        let mut bad = valid.clone();
        bad[key] = value;
        assert!(matches!(
            db.ingest(&one, &format!("r{i}"), &[event(&format!("e{i}"), bad)]),
            Err(AnalyticsError::SchemaValidation(_))
        ));
    }
}

#[test]
fn malformed_and_unsupported_descriptors_never_create_a_catalog_version() {
    let mut db = Engine::open(":memory:").unwrap();
    let one = tenant("one");
    let mut bad_version = manifest(json!({}));
    bad_version["version"] = json!(2);
    let mut extra = manifest(json!({}));
    extra["disableValidation"] = json!(true);
    let mut deep = json!({"type":"Unicode string"});
    for _ in 0..34 {
        deep = json!({"type":"optional","value":deep});
    }
    for schema in [
        bad_version,
        extra,
        manifest(json!({"x":{"type":"sql","query":"select secret"}})),
        manifest(json!({"x":{"type":"Unicode string","ignored":true}})),
        manifest(json!({"x":{"type":"union","values":[]}})),
        manifest(json!({"x":{"type":"literal","value":{}}})),
        manifest(json!({"x":deep})),
        manifest(json!({"x":{"type":"literal","value":"x".repeat(262144)}})),
    ] {
        assert!(matches!(
            db.deploy_schema(&one, &request("bad", "0", schema)),
            Err(AnalyticsError::InvalidInput(_))
        ));
        assert_eq!(db.snapshot().unwrap().commit_id(), "0");
    }
    for version in ["-1", "01", "+1", "9223372036854775808"] {
        assert!(
            db.deploy_schema(&one, &request("bad", version, manifest(json!({}))))
                .is_err()
        );
    }
}

#[tokio::test]
async fn coordinator_orders_deployment_and_ingestion_and_advances_subscriptions() {
    let (owner, worker) = Coordinator::start(":memory:", 16).unwrap();
    let one = tenant("one");
    let (subscription, initial) = owner.subscribe(one.clone(), range()).await.unwrap();
    assert!(initial.rows.is_empty());
    let mut notifications = owner.notifications();
    let candidate = request(
        "first",
        "0",
        manifest(json!({"plan":{"type":"Unicode string"}})),
    );
    let competing = request("second", "0", candidate.schema.clone());
    let (a, b) = tokio::join!(
        owner.deploy_schema(one.clone(), candidate),
        owner.deploy_schema(one.clone(), competing)
    );
    assert!(a.is_ok() ^ b.is_ok());
    notifications.changed().await.unwrap();
    let receipt = a.or(b).unwrap();
    let (mut subscription, changed) = owner.refresh(subscription).await.unwrap();
    assert!(changed.is_none());
    assert_eq!(subscription.fresh_through_commit(), receipt.commit_id);
    assert!(
        owner
            .ingest(one.clone(), "bad".into(), vec![event("bad", json!({}))])
            .await
            .is_err()
    );
    assert!(!notifications.has_changed().unwrap());
    let inserted = owner
        .ingest(
            one.clone(),
            "good".into(),
            vec![event("good", json!({"plan":"pro"}))],
        )
        .await
        .unwrap();
    let (updated, changed) = owner.refresh(subscription).await.unwrap();
    subscription = updated;
    assert_eq!(changed.unwrap().rows[0].count, "1");
    assert_eq!(subscription.fresh_through_commit(), inserted.commit_id);
    assert_eq!(
        owner
            .schema_status(one)
            .await
            .unwrap()
            .active
            .unwrap()
            .version,
        "1"
    );
    worker.shutdown().await.unwrap();
}

#[test]
fn version_one_database_is_migrated_without_losing_events_or_journal() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("legacy.duckdb");
    {
        // Physical-version fixture; application writes continue to use Engine.
        let connection = duckdb::Connection::open(&path).unwrap();
        connection
            .execute_batch(include_str!("../src/schema.sql"))
            .unwrap();
        connection.execute_batch("INSERT INTO events (tenant_id, event_id, subject_id, event_name, event_time_ms, amount_micros, properties_json, payload_hash)
            VALUES ('one', 'legacy', 'subject', 'purchase', 1, 7, '{}', 'legacy-fixture');
            INSERT INTO minute_rollups VALUES ('one', 0, 'purchase', 1, 7);
            INSERT INTO receipts VALUES ('one', 'legacy', 'legacy-fixture', 1, 1, 0);
            INSERT INTO change_journal VALUES (1, 'one', 0, 1, 1); UPDATE catalog SET commit_id = 1;").unwrap();
    }
    let mut db = Engine::open(&path).unwrap();
    assert_eq!(db.snapshot().unwrap().commit_id(), "1");
    assert_eq!(
        db.snapshot()
            .unwrap()
            .timeseries(&tenant("one"), &range())
            .unwrap()
            .rows[0]
            .count,
        "1"
    );
    db.deploy_schema(&tenant("one"), &request("new", "0", manifest(json!({}))))
        .unwrap();
    drop(db);
    let connection = duckdb::Connection::open(&path).unwrap();
    let kinds: Vec<String> = connection
        .prepare("SELECT kind FROM change_journal ORDER BY commit_id")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(kinds, ["events", "schema"]);
    let version: i32 = connection
        .query_row("SELECT schema_version FROM catalog", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 3);
}

#[test]
fn schema_recovery_child() {
    let Some(path) = std::env::var_os("ANALYTICS_SCHEMA_RECOVERY_CHILD") else {
        return;
    };
    let mut db = Engine::open(path).unwrap();
    db.deploy_schema(
        &tenant("one"),
        &request(
            "crash",
            "0",
            manifest(json!({"plan":{"type":"Unicode string"}})),
        ),
    )
    .unwrap();
    std::process::exit(0); // Skip destructors/checkpoint after durable commit.
}

#[test]
fn unclean_exit_recovers_schema_activation_and_idempotent_deployment_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("crash.duckdb");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "schema_recovery_child", "--nocapture"])
        .env("ANALYTICS_SCHEMA_RECOVERY_CHILD", &path)
        .output()
        .unwrap();
    assert!(output.status.success());
    let mut db = Engine::open(path).unwrap();
    let deployed = db
        .deploy_schema(
            &tenant("one"),
            &request(
                "crash",
                "0",
                manifest(json!({"plan":{"type":"Unicode string"}})),
            ),
        )
        .unwrap();
    assert!(deployed.replayed);
    assert_eq!(deployed.commit_id, "1");
    assert!(matches!(
        db.ingest(&tenant("one"), "invalid", &[event("invalid", json!({}))]),
        Err(AnalyticsError::SchemaValidation(_))
    ));
}
