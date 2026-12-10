//! # Модуль метрик Prometheus
//!
//! Предоставляет типизированные метрики приложения и middleware
//! для автоматического сбора HTTP-статистики.
//!
//! ## Архитектура
//!
//! - [`AppMetrics`] — контейнер бизнес-метрик (счетчики, гистограммы)
//! - [`HttpMetricsLayer`] — tower-layer для автоматического инструментирования HTTP-запросов
//! - [`MetricsRegistry`] — обертка над prometheus-client registry для удобного экспорта

pub mod app_metrics;
pub mod http_middleware;
pub mod registry;

pub use app_metrics::AppMetrics;
pub use http_middleware::HttpMetricsLayer;
pub use registry::MetricsRegistry;
pub use registry::WorkerMetrics;
