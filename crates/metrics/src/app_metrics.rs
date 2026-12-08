//! Бизнес-метрики приложения

use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::gauge::Gauge;
use std::sync::Arc;

/// Бизнес-метрики для отслеживания событий и обработки данных
pub struct AppMetrics {
    pub events_received_total: Counter,
    pub events_published_total: Counter,
    pub duplicates_dropped_total: Counter,
    pub windows_closed_total: Counter,
    pub event_channel_capacity: Gauge,
}

impl AppMetrics {
    pub fn new() -> Self {
        Self {
            events_received_total: Counter::default(),
            events_published_total: Counter::default(),
            duplicates_dropped_total: Counter::default(),
            windows_closed_total: Counter::default(),
            event_channel_capacity: Gauge::default(),
        }
    }

    pub fn inc_events_received(&self) {
        self.events_received_total.inc();
    }

    pub fn inc_events_published(&self, count: u64) {
        self.events_published_total.inc_by(count);
    }

    pub fn inc_duplicates_dropped(&self, count: u64) {
        self.duplicates_dropped_total.inc_by(count);
    }

    pub fn inc_windows_closed(&self, count: u64) {
        self.windows_closed_total.inc_by(count);
    }

    pub fn set_channel_capacity(&self, capacity: usize) {
        self.event_channel_capacity.set(capacity as i64);
    }

    pub fn into_arc(self) -> Arc<Self> {
        Arc::new(self)
    }
}

impl Default for AppMetrics {
    fn default() -> Self {
        Self::new()
    }
}
