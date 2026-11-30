use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

pub struct AppMetrics {
    pub events_received: AtomicU64,
    pub events_published: AtomicU64,
    pub duplicates_dropped: AtomicU64,
    pub windows_closed: AtomicU64,
    pub http_request_count: AtomicU64,
    pub http_request_duration_us: AtomicU64,
}

impl AppMetrics {
    pub fn new() -> Self {
        Self {
            events_received: AtomicU64::new(0),
            events_published: AtomicU64::new(0),
            duplicates_dropped: AtomicU64::new(0),
            windows_closed: AtomicU64::new(0),
            http_request_count: AtomicU64::new(0),
            http_request_duration_us: AtomicU64::new(0),
        }
    }

    pub fn inc_events_received(&self) {
        self.events_received.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_events_published(&self, count: u64) {
        self.events_published.fetch_add(count, Ordering::Relaxed);
    }

    pub fn inc_duplicates_dropped(&self, count: u64) {
        self.duplicates_dropped.fetch_add(count, Ordering::Relaxed);
    }

    pub fn inc_windows_closed(&self, count: u64) {
        self.windows_closed.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_http_request(&self, duration_us: u64) {
        self.http_request_count.fetch_add(1, Ordering::Relaxed);
        self.http_request_duration_us.fetch_add(duration_us, Ordering::Relaxed);
    }

    pub fn get_channel_size(&self, current_size: usize) -> u64 {
        current_size as u64
    }

    pub fn to_prometheus(&self, channel_size: usize) -> String {
        let avg_duration = if self.http_request_count.load(Ordering::Relaxed) > 0 {
            self.http_request_duration_us.load(Ordering::Relaxed) as f64 
                / self.http_request_count.load(Ordering::Relaxed) as f64 
                / 1_000_000.0
        } else {
            0.0
        };

        format!(
            "# HELP events_received_total Total events received via HTTP\n\
             # TYPE events_received_total counter\n\
             events_received_total {}\n\n\
             # HELP events_published_total Total events published to Kafka\n\
             # TYPE events_published_total counter\n\
             events_published_total {}\n\n\
             # HELP duplicates_dropped_total Total duplicate events dropped\n\
             # TYPE duplicates_dropped_total counter\n\
             duplicates_dropped_total {}\n\n\
             # HELP windows_closed_total Total aggregation windows closed\n\
             # TYPE windows_closed_total counter\n\
             windows_closed_total {}\n\n\
             # HELP channel_size Current size of the event channel\n\
             # TYPE channel_size gauge\n\
             channel_size {}\n\n\
             # HELP http_request_duration_seconds Average HTTP request duration\n\
             # TYPE http_request_duration_seconds gauge\n\
             http_request_duration_seconds {:.6}\n",
            self.events_received.load(Ordering::Relaxed),
            self.events_published.load(Ordering::Relaxed),
            self.duplicates_dropped.load(Ordering::Relaxed),
            self.windows_closed.load(Ordering::Relaxed),
            channel_size,
            avg_duration,
        )
    }
}

impl Default for AppMetrics {
    fn default() -> Self {
        Self::new()
    }
}
