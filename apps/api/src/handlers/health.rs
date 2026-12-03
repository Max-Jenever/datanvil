//! # Обработчики health-check эндпоинтов
//!
//! Реализует четыре HTTP-обработчика для диагностики доступности подсистем:
//! - Точечные проверки: PostgreSQL, Redis, Kafka
//! - Агрегированная проверка: сводный статус всех подсистем
//!
//! ## Использование
//! - `/health/*` — для Kubernetes liveness/readiness probes и ручной диагностики.
//! - `/health` (агрегированный) — для оркестраторов, которым нужен единый статус.
//!
//! ## HTTP-коды
//! - `200 OK` — подсистема доступна.
//! - `503 Service Unavailable` — подсистема недоступна или деградирована.


use application::health::{HealthStatus, Status};
use axum::{extract::State, http::StatusCode, response::IntoResponse, Json};
use serde::Serialize;
use std::sync::Arc;

use crate::state::ApiState;

/// DTO для агрегированного health-check ответа.
///
/// Сериализуется в JSON с полем `status` (общий статус) и детализацией
/// по каждой подсистеме.
#[derive(Debug, Serialize)]
struct AggregatedHealth {
    pub status: Status,
    pub postgres: HealthStatus,
    pub redis: HealthStatus,
    pub kafka: HealthStatus,
}

/// Точечная проверка доступности PostgreSQL.
///
/// Выполняет `SELECT 1` через пул соединений. Возвращает детальный
/// `HealthStatus` с временем ответа и возможной ошибкой.
pub async fn health_postgres(State(state): State<Arc<ApiState>>) -> impl IntoResponse {
    let status = state.pg_health.check().await;
    let http_status = if status.status == Status::Up {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (http_status, Json(status))
}

/// Точечная проверка доступности Redis.
///
/// Выполняет команду `PING`. Возвращает детальный `HealthStatus`.
pub async fn health_redis(State(state): State<Arc<ApiState>>) -> impl IntoResponse {
    let status = state.redis_health.check().await;
    let http_status = if status.status == Status::Up {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (http_status, Json(status))
}

/// Точечная проверка доступности Kafka.
///
/// Запрашивает метаданные брокера. Возвращает детальный `HealthStatus`.
pub async fn health_kafka(State(state): State<Arc<ApiState>>) -> impl IntoResponse {
    let status = state.kafka_health.check().await;
    let http_status = if status.status == Status::Up {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (http_status, Json(status))
}

/// Агрегированный health-check всех подсистем.
///
/// Выполняет проверки PostgreSQL, Redis и Kafka **параллельно** через
/// `tokio::join!`, что минимизирует общее время ответа (равно времени
/// самой медленной проверки, а не сумме всех трёх).
///
/// # Логика определения общего статуса
///
/// - `Status::Up` — только если **все три** подсистемы вернули `Up`.
/// - `Status::Down` — если хотя бы одна подсистема недоступна.
///
/// Это строгая политика: частичная деградация приравнивается к полному
/// отказу с точки зрения оркестратора. Если требуется более мягкая
/// логика (например,容忍 Redis при доступных БД и Kafka), её следует
/// реализовать отдельным эндпоинтом.
pub async fn health_aggregated(State(state): State<Arc<ApiState>>) -> impl IntoResponse {
    let (postgres, redis, kafka) = tokio::join!(
        state.pg_health.check(),
        state.redis_health.check(),
        state.kafka_health.check(),
    );

    let overall = if postgres.status == Status::Up
        && redis.status == Status::Up
        && kafka.status == Status::Up
    {
        Status::Up
    } else {
        Status::Down
    };

    let http_status = if overall == Status::Up {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };

    let payload = AggregatedHealth {
        status: overall,
        postgres,
        redis,
        kafka,
    };

    (http_status, Json(payload))
}
