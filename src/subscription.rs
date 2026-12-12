use crate::{AnalyticsError, Engine, QueryResult, TenantContext, TimeseriesQuery};

/// A transport-independent subscription. The caller drives `refresh` after a
/// commit signal. Durable cursor replay closes the initial read/handoff race.
/// The spike deliberately retains all journal entries; truncation requires a
/// replay floor and snapshot reset before it can be introduced safely.
pub struct Subscription {
    tenant: TenantContext,
    query: TimeseriesQuery,
    cursor: i64,
}

impl Engine {
    pub fn subscribe(
        &self,
        tenant: &TenantContext,
        query: TimeseriesQuery,
    ) -> Result<(Subscription, QueryResult), AnalyticsError> {
        let snapshot = self.snapshot()?;
        let initial = snapshot.timeseries(tenant, &query)?;
        Ok((
            Subscription {
                tenant: tenant.clone(),
                query,
                cursor: snapshot.commit_id,
            },
            initial,
        ))
    }
}

impl Subscription {
    /// The last snapshot through which this subscription was checked, including
    /// commits that did not change its result.
    pub fn fresh_through_commit(&self) -> String {
        self.cursor.to_string()
    }

    pub fn refresh(&mut self, engine: &Engine) -> Result<Option<QueryResult>, AnalyticsError> {
        let snapshot = engine.snapshot()?;
        if snapshot.commit_id < self.cursor {
            return Err(AnalyticsError::InvalidInput(
                "database commit sequence moved backwards; recreate this subscription".into(),
            ));
        }
        let result = if snapshot.overlaps_since(&self.tenant, &self.query, self.cursor)? {
            Some(snapshot.timeseries(&self.tenant, &self.query)?)
        } else {
            None
        };
        // Advance only after a successful query. Failed refreshes remain retryable.
        self.cursor = snapshot.commit_id;
        Ok(result)
    }
}
