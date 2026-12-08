//! # Контейнер зависимостей для HTTP-обработчиков
//!
//! Определяет структуру [`ApiState`], которая собирается один раз в `main.rs`
//! и внедряется во все обработчики через `axum::extract::State`.
//!
//! ## Принцип инверсии зависимостей
//! Поля `pg_health`, `redis_health`, `kafka_health`, `event_repo` хранятся
//! как trait-объекты (`Arc<dyn Trait>`), что обеспечивает слабую связанность
//! HTTP-слоя с инфраструктурными реализациями.

use application::event_repository::EventRepository;
use application::health::{KafkaHealthChecker, PostgresHealthChecker, RedisHealthChecker};
use contracts::EventDto;
use infrastructure::redis_hot_aggregates::RedisHotAggregates;
use metrics::{AppMetrics as PrometheusAppMetrics, MetricsRegistry};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

/// Контейнер зависимостей для HTTP-обработчиков Axum.
///
/// Оборачивается в `Arc` в `main.rs` для совместного владения между
/// параллельными обработчиками.
pub struct ApiState {
    /// Проверка доступности PostgreSQL (выполняет `SELECT 1`).
    pub pg_health: Arc<dyn PostgresHealthChecker>,
    /// Проверка доступности Redis (выполняет `PING`).
    pub redis_health: Arc<dyn RedisHealthChecker>,
    /// Проверка доступности Kafka (проверка метаданных брокера).
    pub kafka_health: Arc<dyn KafkaHealthChecker>,
    /// Sender для передачи событий в фоновый `BatchWriter`.
    /// При переполнении канала (емкость 100 000) обработчик возвращает `503`.
    pub event_tx: mpsc::Sender<EventDto>,
    /// Репозиторий для чтения событий из PostgreSQL.
    /// Используется обработчиком `list_events`.
    pub event_repo: Arc<dyn EventRepository>,
    /// "Горячие" агрегаты в Redis (TTL = 120 сек).
    /// Обновляются асинхронно через `tokio::spawn` в обработчике `create_events`.
    pub hot_aggregates: Arc<Mutex<RedisHotAggregates>>,
    /// Бизнес-метрики приложения (атомарные счетчики).
    /// Обновляются при каждом HTTP-запросе.
    pub metrics: Arc<PrometheusAppMetrics>,
    /// Токен отмены для graceful shutdown.
    /// Проверяется обработчиком `create_events` для возврата `503`
    /// во время завершения работы сервера.
    pub shutdown_token: CancellationToken,
    pub metrics_registry: Arc<MetricsRegistry>,
}
