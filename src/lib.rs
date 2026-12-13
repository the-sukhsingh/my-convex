//! Experimental single-owner analytical database. See the executable contract in docs/api-contract.md.

mod auth;
mod coordinator;
mod engine;
mod model;
mod native_limits;
mod query_reader;
mod read_control;
mod read_metrics;
mod read_queue;
mod schema_catalog;
mod schema_definition;
mod schema_reader;
mod schema_staging;
pub mod server;
mod subscription;
mod telemetry;

pub use auth::{AuthConfig, AuthFailure, Permission};
pub use coordinator::{Coordinator, CoordinatorError, DatabaseWorker};
pub use engine::{Engine, Snapshot};
pub use model::{
    AnalyticsError, Event, IngestReceipt, QueryResult, TenantContext, TimeseriesQuery,
    TimeseriesRow,
};
pub use native_limits::NativeLimits;
pub use schema_catalog::{DeployedSchema, SchemaDeployment, SchemaReceipt, SchemaStatus};
pub use schema_staging::{SchemaStage, StageReceipt, StageState};
pub use subscription::Subscription;
