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

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new()
    }
}
