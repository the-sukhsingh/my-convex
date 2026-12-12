//! Small, reproducible smoke measurement. This is not the mixed-workload gate.
use std::{error::Error, time::Instant};

use analytics_db::{Engine, Event, TenantContext, TimeseriesQuery};
use serde_json::json;

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let count: usize = args
        .first()
        .map(String::as_str)
        .unwrap_or("10000")
        .parse()?;
    let batch_size: usize = args.get(1).map(String::as_str).unwrap_or("1000").parse()?;
    let path = args.get(2).map(String::as_str).unwrap_or(":memory:");
    if count == 0 || count > 10_000_000 || batch_size == 0 || batch_size > 1000 {
        return Err("use 1–10,000,000 events and batch sizes of 1–1,000".into());
    }
    let mut engine = Engine::open(path)?;
    if engine.snapshot()?.commit_id() != "0" {
        return Err("benchmark requires a new, empty database".into());
    }
    let tenant = TenantContext::new("benchmark")?;
    let query = TimeseriesQuery {
        from_ms: 0,
        to_ms: 86_400_000,
        event: None,
    };
    let (mut subscription, _) = engine.subscribe(&tenant, query.clone())?;
    let started = Instant::now();
    let mut latencies = Vec::new();
    for start in (0..count).step_by(batch_size) {
        let events: Vec<Event> = (start..(start + batch_size).min(count))
            .map(|i| Event {
                event_id: format!("event-{i}"),
                subject_id: format!("user-{}", i % 1000),
                event: format!("event-type-{}", i % 5),
                event_time_ms: (i % 86_400) as i64 * 1000,
                amount_micros: Some(10),
                properties: Default::default(),
            })
            .collect();
        let commit_started = Instant::now();
        engine.ingest(&tenant, &format!("batch-{start}"), &events)?;
        latencies.push(commit_started.elapsed().as_secs_f64() * 1000.0);
        // Includes a reactive read after every batch, rather than write-only throughput.
        subscription.refresh(&engine)?;
    }
    let elapsed = started.elapsed().as_secs_f64();
    let query_started = Instant::now();
    let result = engine.snapshot()?.timeseries(&tenant, &query)?;
    let query_ms = query_started.elapsed().as_secs_f64() * 1000.0;
    let actual: u64 = result
        .rows
        .iter()
        .map(|row| row.count.parse::<u64>().unwrap())
        .sum();
    if actual != count as u64 {
        return Err(format!("wrong result: expected {count} events, got {actual}").into());
    }
    latencies.sort_by(f64::total_cmp);
    let percentile =
        |p: f64| latencies[((latencies.len() as f64 * p).ceil() as usize).saturating_sub(1)];
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "kind": "single-tenant-smoke", "duckdb": engine.engine_version()?,
            "events": count, "batchSize": batch_size, "persistent": path != ":memory:",
            "elapsedSeconds": elapsed, "eventsPerSecond": count as f64 / elapsed,
            "commitP50Ms": percentile(0.50), "commitP95Ms": percentile(0.95),
            "commitP99Ms": percentile(0.99), "queryMs": query_ms, "resultRows": result.rows.len(),
            "verifiedEventCount": actual,
            "limitations": "debug build unless --release; one tenant and one subscription; no concurrent load, crash durability, or production capacity claim"
        }))?
    );
    Ok(())
}
