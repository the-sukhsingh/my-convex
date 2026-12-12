use std::{
    error::Error,
    io::{self, Read},
};

use analytics_db::{Engine, Event, TenantContext, TimeseriesQuery};
use serde_json::json;

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("demo") if args.len() <= 2 => {
            let mut engine = Engine::open(args.get(1).map(String::as_str).unwrap_or(":memory:"))?;
            let tenant = TenantContext::new("demo-project")?;
            let query = TimeseriesQuery {
                from_ms: 0,
                to_ms: 120_000,
                event: None,
            };
            let (mut subscription, initial) = engine.subscribe(&tenant, query)?;
            println!("{}", json!({"type": "snapshot", "result": initial}));
            let events = vec![Event {
                event_id: "demo-purchase".into(),
                subject_id: "demo-user".into(),
                event: "purchase".into(),
                event_time_ms: 65_000,
                amount_micros: Some(9_990_000),
                properties: Default::default(),
            }];
            let receipt = engine.ingest(&tenant, "demo-request", &events)?;
            println!("{}", json!({"type": "committed", "receipt": receipt}));
            println!(
                "{}",
                json!({"type": "refresh", "result": subscription.refresh(&engine)?})
            );
            println!(
                "{}",
                json!({"type": "retry", "receipt": engine.ingest(&tenant, "demo-request", &events)?})
            );
        }
        Some("ingest") if args.len() == 4 => {
            let tenant = TenantContext::new(&args[2])?;
            let mut input = Vec::new();
            io::stdin().take(1_048_577).read_to_end(&mut input)?;
            if input.len() > 1_048_576 {
                return Err("input exceeds 1 MiB".into());
            }
            let events: Vec<Event> = serde_json::from_slice(&input)?;
            let receipt = Engine::open(&args[1])?.ingest(&tenant, &args[3], &events)?;
            println!("{}", serde_json::to_string(&receipt)?);
        }
        Some("query") if (5..=6).contains(&args.len()) => {
            let tenant = TenantContext::new(&args[2])?;
            let query = TimeseriesQuery {
                from_ms: args[3].parse()?,
                to_ms: args[4].parse()?,
                event: args.get(5).cloned(),
            };
            let engine = Engine::open(&args[1])?;
            println!(
                "{}",
                serde_json::to_string(&engine.snapshot()?.timeseries(&tenant, &query)?)?
            );
        }
        _ => {
            return Err(concat!(
                "usage:\n  analytics-db demo [database]\n",
                "  analytics-db ingest <database> <tenant> <request-id> < events.json\n",
                "  analytics-db query <database> <tenant> <from-ms> <to-ms> [event]"
            )
            .into());
        }
    }
    Ok(())
}
