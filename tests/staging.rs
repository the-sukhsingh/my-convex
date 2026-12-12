use analytics_db::{
    Coordinator, Engine, Event, SchemaDeployment, StageState, TenantContext, TimeseriesQuery,
};
use serde_json::json;
use std::time::Duration;

fn tenant() -> TenantContext {
    TenantContext::new("large").unwrap()
}
fn request() -> SchemaDeployment {
    SchemaDeployment {
        request_id: "background".into(),
        expected_version: "0".into(),
        schema: json!({"version":1,"tables":{"events":{"kind":"immutable-events","events":{"visit":{"type":"object","fields":{}}}}}}),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validates_more_than_one_hundred_thousand_events_while_ingestion_continues() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("large.duckdb");
    {
        // A compact historical fixture, built with native set operations rather
        // than claiming its setup speed is application ingestion throughput.
        let mut connection = duckdb::Connection::open(&path).unwrap();
        let tx = connection.transaction().unwrap();
        tx.execute_batch(include_str!("../src/schema.sql")).unwrap();
        tx.execute_batch(include_str!("../src/schema_v2.sql"))
            .unwrap();
        tx.execute_batch(include_str!("../src/schema_v3.sql"))
            .unwrap();
        tx.execute_batch("INSERT INTO events (tenant_id, event_id, subject_id, event_name, event_time_ms, properties_json, payload_hash)
            SELECT 'large', 'seed-' || lpad(i::VARCHAR, 7, '0'), 'subject', 'visit', 1, '{}', 'historical-fixture' FROM range(100001) r(i);
            INSERT INTO minute_rollups VALUES ('large', 0, 'visit', 100001, 0);
            INSERT INTO change_journal VALUES (1, 'large', 1, 1, 100001, 'events');
            UPDATE catalog SET commit_id = 1;").unwrap();
        tx.commit().unwrap();
    }
    let (owner, worker) = Coordinator::start(&path, 32).unwrap();
    let started = owner.stage_schema(tenant(), request()).await.unwrap();
    assert_eq!(started.state, StageState::Validating);
    let mut live = 0;
    let mut last_progress = String::from("0");
    let result = tokio::time::timeout(Duration::from_secs(180), async {
        loop {
            let job = owner
                .schema_stage(tenant(), "background".into(), false)
                .await
                .unwrap();
            last_progress = job.validated_events.clone();
            if job.state != StageState::Validating {
                break job;
            }
            if live < 8 {
                let event = Event {
                    event_id: format!("aaa-live-{live}"),
                    subject_id: "live".into(),
                    event: "visit".into(),
                    event_time_ms: 1,
                    amount_micros: None,
                    properties: Default::default(),
                };
                let receipt = tokio::time::timeout(
                    Duration::from_secs(5),
                    owner.ingest(tenant(), format!("live-{live}"), vec![event]),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(receipt.inserted, 1);
                live += 1;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    // Always close both native connections before the temporary directory drops.
    let rows = owner
        .query(
            tenant(),
            TimeseriesQuery {
                from_ms: 0,
                to_ms: 60_000,
                event: None,
            },
        )
        .await
        .unwrap();
    worker.shutdown().await.unwrap();
    let done = result.unwrap_or_else(|_| {
        panic!(
            "large background deployment exceeded test budget at {last_progress} historical rows"
        )
    });
    assert_eq!(done.state, StageState::Active, "{:?}", done.error_code);
    assert_eq!(done.validated_events, "100001");
    assert!(
        live > 0,
        "foreground ingestion did not overlap background validation"
    );
    assert_eq!(rows.rows[0].count, (100001 + live).to_string());
    assert_eq!(done.receipt.unwrap().validated_events, "100001");
}

#[test]
fn staged_recovery_child() {
    let Some(path) = std::env::var_os("ANALYTICS_STAGED_RECOVERY") else {
        return;
    };
    let mut db = Engine::open(path).unwrap();
    db.stage_schema(&tenant(), &request()).unwrap();
    std::process::exit(0); // Persisted admission, no destructor/checkpoint/worker.
}

#[tokio::test]
async fn accepted_jobs_resume_automatically_after_unclean_process_exit() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("resume.duckdb");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "staged_recovery_child", "--nocapture"])
        .env("ANALYTICS_STAGED_RECOVERY", &path)
        .output()
        .unwrap();
    assert!(output.status.success());
    let (owner, worker) = Coordinator::start(&path, 8).unwrap();
    let done = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let job = owner
                .schema_stage(tenant(), "background".into(), false)
                .await
                .unwrap();
            if job.state != StageState::Validating {
                break job;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(done.state, StageState::Active);
    assert_eq!(done.validated_events, "0");
    assert_eq!(
        owner.stage_schema(tenant(), request()).await.unwrap().state,
        StageState::Active
    );
    worker.shutdown().await.unwrap();
}
