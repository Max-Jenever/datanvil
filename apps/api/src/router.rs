//! # Модуль конфигурации HTTP-маршрутизации
//!
//! Отвечает за композицию HTTP-эндпоинтов приложения, связывание URL-путей
//! с конкретными функциями-обработчиками и внедрение контейнера зависимостей
//! ([`ApiState`]) во все обработчики.
//!
//! ## Архитектурная роль
//! Является единой точкой определения поверхности HTTP API.

use axum::{
    routing::{get, post},
    Router,
};
// Явное указание на внешний крейт metrics из workspace
use ::metrics::{HttpMetricsLayer, MetricsRegistry};
use std::sync::Arc;
use tower_layer::Layer;

use crate::handlers::{events, health, metrics as handlers_metrics, prometheus};
use crate::state::ApiState;

pub fn build_router(state: Arc<ApiState>, metrics_registry: Arc<MetricsRegistry>) -> Router {
    let base_router = Router::new()
        .route("/health", get(health::health_aggregated))
        .route("/health/postgres", get(health::health_postgres))
        .route("/health/redis", get(health::health_redis))
        .route("/health/kafka", get(health::health_kafka))
        .route("/v1/events", post(events::create_events))
        .route("/v1/events", get(events::list_events))
        // Используем алиас для локального модуля handlers::metrics
        .route("/v1/metrics", get(handlers_metrics::get_metrics))
        .route("/metrics", get(prometheus::prometheus_metrics))
        .with_state(state);

    let metrics_layer = HttpMetricsLayer::new(
        metrics_registry.http_requests_total.clone(),
        metrics_registry.http_request_duration_seconds.clone(),
    );

    base_router.layer(metrics_layer)
}
