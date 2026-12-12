//! Experimental single-owner analytical database. See the executable contract in docs/api-contract.md.

mod engine;
mod model;
mod subscription;

pub use engine::{Engine, Snapshot};
pub use model::{
    AnalyticsError, Event, IngestReceipt, QueryResult, TenantContext, TimeseriesQuery,
    TimeseriesRow,
};
pub use subscription::Subscription;
