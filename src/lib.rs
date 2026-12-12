//! Experimental single-owner analytical database. See the executable contract in docs/api-contract.md.

mod auth;
mod coordinator;
mod engine;
mod model;
mod schema_catalog;
mod schema_definition;
pub mod server;
mod subscription;

pub use auth::{AuthConfig, AuthFailure, Permission};
pub use coordinator::{Coordinator, CoordinatorError, DatabaseWorker};
pub use engine::{Engine, Snapshot};
pub use model::{
    AnalyticsError, Event, IngestReceipt, QueryResult, TenantContext, TimeseriesQuery,
    TimeseriesRow,
};
pub use schema_catalog::{DeployedSchema, SchemaDeployment, SchemaReceipt, SchemaStatus};
pub use subscription::Subscription;
