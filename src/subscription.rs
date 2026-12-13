use crate::{AnalyticsError, Engine, QueryResult, Snapshot, TenantContext, TimeseriesQuery};

/// A transport-independent subscription. The caller drives `refresh` after a
/// commit signal. Durable cursor replay closes the initial read/handoff race.
/// The spike deliberately retains all journal entries; truncation requires a
/// replay floor and snapshot reset before it can be introduced safely.
#[derive(Clone)]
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
        self.snapshot()?.subscribe(tenant, query)
    }
}

impl Snapshot {
    /// Evaluate and create a cursor at this snapshot. Journal replay on a later
    /// refresh covers commits made before the caller receives the initial result.
    pub fn subscribe(
        &self,
        tenant: &TenantContext,
        query: TimeseriesQuery,
    ) -> Result<(Subscription, QueryResult), AnalyticsError> {
        let initial = self.timeseries(tenant, &query)?;
        Ok((
            Subscription {
                tenant: tenant.clone(),
                query,
                cursor: self.commit_id,
            },
            initial,
        ))
    }
}

impl Subscription {
    pub(crate) fn tenant_id(&self) -> &str {
        self.tenant.id()
    }

    /// The last snapshot through which this subscription was checked, including
    /// commits that did not change its result.
    pub fn fresh_through_commit(&self) -> String {
        self.cursor.to_string()
    }

    pub fn refresh(&mut self, engine: &Engine) -> Result<Option<QueryResult>, AnalyticsError> {
        self.refresh_at(&engine.snapshot()?)
    }

    /// Check dependencies and evaluate against one pinned snapshot. A stale
    /// snapshot is rejected without moving the cursor, including across readers.
    pub fn refresh_at(
        &mut self,
        snapshot: &Snapshot,
    ) -> Result<Option<QueryResult>, AnalyticsError> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_handoff_replays_late_writes_and_rejects_backward_refreshes() {
        let mut engine = Engine::open(":memory:").unwrap();
        let tenant = TenantContext::new("one").unwrap();
        let old = engine.snapshot().unwrap();
        let query = TimeseriesQuery {
            from_ms: 0,
            to_ms: 60_000,
            event: None,
        };
        let event = crate::Event {
            event_id: "late".into(),
            subject_id: "subject".into(),
            event: "visit".into(),
            event_time_ms: 1,
            amount_micros: Some(7),
            properties: Default::default(),
        };
        engine.ingest(&tenant, "write", &[event]).unwrap();
        // Initial evaluation can finish after a newer commit is already visible
        // on the writer. Its cursor still belongs to its own native snapshot.
        let (mut subscription, initial) = old.subscribe(&tenant, query).unwrap();
        assert!(initial.rows.is_empty());
        assert_eq!(initial.fresh_through_commit, "0");
        let fresh = engine.snapshot().unwrap();
        let update = subscription.refresh_at(&fresh).unwrap().unwrap();
        assert_eq!(update.rows[0].total_amount_micros, "7");
        assert_eq!(subscription.fresh_through_commit(), "1");
        assert!(subscription.refresh_at(&old).is_err());
        assert_eq!(subscription.fresh_through_commit(), "1");
        assert!(subscription.refresh_at(&fresh).unwrap().is_none());
    }
}
