//! Реестр метрик Prometheus с удобным API для регистрации и экспорта

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::{counter::Counter, gauge::Gauge, histogram::Histogram};
use prometheus_client::registry::Registry;
use std::sync::Arc;

/// Контейнер для всех метрик приложения
pub struct MetricsRegistry {
    pub registry: Registry,
    pub http_requests_total: Family<HttpRequestLabels, Counter>,
    pub http_request_duration_seconds: Family<HttpRequestLabels, Histogram>,
    pub active_connections: Gauge,
}

/// Лейблы для HTTP-метрик.
///
/// Макрос #[derive(EncodeLabelSet)] автоматически реализует необходимый трейт.
/// Имена лейблов в Prometheus будут соответствовать именам полей: method, path, status.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct HttpRequestLabels {
    pub method: String,
    pub path: String,
    pub status: String,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        let mut registry = Registry::default();

        let http_requests_total = Family::<HttpRequestLabels, Counter>::default();
        registry.register(
            "http_requests_total",
            "Total number of HTTP requests",
            http_requests_total.clone(),
        );

        // Используем стандартные бакеты для гистограммы длительности запросов
        let http_request_duration_seconds =
            Family::<HttpRequestLabels, Histogram>::new_with_constructor(|| {
                Histogram::new(
                    vec![
                        0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
                    ]
                    .into_iter(),
                )
            });
        registry.register(
            "http_request_duration_seconds",
            "HTTP request duration in seconds",
            http_request_duration_seconds.clone(),
        );

        let active_connections = Gauge::default();
        registry.register(
            "active_connections",
            "Number of active HTTP connections",
            active_connections.clone(),
        );

        Self {
            registry,
            http_requests_total,
            http_request_duration_seconds,
            active_connections,
        }
    }

    /// Экспорт метрик в формате Prometheus exposition format
    pub fn encode(&self) -> String {
        let mut buffer = String::new();
        prometheus_client::encoding::text::encode(&mut buffer, &self.registry)
            .expect("Failed to encode metrics");
        buffer
    }

    pub fn into_arc(self) -> Arc<Self> {
        Arc::new(self)
    }
}

pub struct WorkerMetrics {
    pub kafka_messages_received_total: Counter,
    pub kafka_deserialize_errors_total: Counter,
    pub events_processed_total: Counter,
    pub events_failed_total: Counter,
    pub db_writes_total: Counter,
    pub db_write_errors_total: Counter,
    pub db_write_duration_seconds: Histogram,
    pub windows_closed_total: Counter,
    pub open_windows: Gauge,
    pub processing_duration_seconds: Histogram,
}

impl WorkerMetrics {
    pub fn new(registry: &mut Registry) -> Self {
        let kafka_messages_received_total = Counter::default();
        registry.register(
            "kafka_messages_received_total",
            "Total Kafka messages received",
            kafka_messages_received_total.clone(),
        );

        let kafka_deserialize_errors_total = Counter::default();
        registry.register(
            "kafka_deserialize_errors_total",
            "Total Kafka deserialization errors",
            kafka_deserialize_errors_total.clone(),
        );

        let events_processed_total = Counter::default();
        registry.register(
            "events_processed_total",
            "Total events processed by worker",
            events_processed_total.clone(),
        );

        let events_failed_total = Counter::default();
        registry.register(
            "events_failed_total",
            "Total events failed during processing",
            events_failed_total.clone(),
        );

        let db_writes_total = Counter::default();
        registry.register(
            "db_writes_total",
            "Total successful DB writes",
            db_writes_total.clone(),
        );

        let db_write_errors_total = Counter::default();
        registry.register(
            "db_write_errors_total",
            "Total DB write errors",
            db_write_errors_total.clone(),
        );

        let db_write_duration_seconds =
            Histogram::new((1..=12).map(|i| 0.001 * 2.0_f64.powi(i - 1)));
        registry.register(
            "db_write_duration_seconds",
            "DB write duration in seconds",
            db_write_duration_seconds.clone(),
        );

        let windows_closed_total = Counter::default();
        registry.register(
            "windows_closed_total",
            "Total aggregation windows closed",
            windows_closed_total.clone(),
        );

        let open_windows = Gauge::default();
        registry.register(
            "open_windows",
            "Current number of open aggregation windows",
            open_windows.clone(),
        );
        let processing_duration_seconds =
            Histogram::new((1..=12).map(|i| 0.001 * 2.0_f64.powi(i - 1)));
        registry.register(
            "processing_duration_seconds",
            "Batch processing duration in seconds",
            processing_duration_seconds.clone(),
        );

        Self {
            kafka_messages_received_total,
            kafka_deserialize_errors_total,
            events_processed_total,
            events_failed_total,
            db_writes_total,
            db_write_errors_total,
            db_write_duration_seconds,
            windows_closed_total,
            open_windows,
            processing_duration_seconds,
        }
    }
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new()
    }
}
