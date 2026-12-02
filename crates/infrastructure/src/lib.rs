//! # Низкоуровневый контейнер инфраструктуры
//!
//! Отвечает за создание и проверку "сырых" клиентов внешних систем:
//! PostgreSQL, Redis, Kafka. Используется в `main.rs` как первый этап
//! инициализации перед сборкой [`crate::ApiState`].
//!
//! ## Отличие от ApiState
//! `AppState` содержит только инфраструктурные клиенты (пулы, соединения).
//! `ApiState` — высокоуровневый контейнер с trait-объектами и сервисами
//! для HTTP-обработчиков.

pub mod batch_writer;
pub mod event_repository;
pub mod health;
pub mod kafka_producer;
pub mod redis_dedup;
pub mod redis_hot_aggregates;
pub mod app_metrics;

use app_config::Settings;
use rdkafka::ClientConfig;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use anyhow::Context;

/// Контейнер "сырых" инфраструктурных клиентов.
///
/// Создается один раз при старте приложения. Содержит:
/// - Пул соединений PostgreSQL
/// - Клиент Redis (не соединение — соединения создаются отдельно)
/// - Kafka-продюсер
pub struct AppState {
    pub db_pool: sqlx::PgPool,
    pub redis_client: redis::Client,
    pub kafka_producer: Arc<rdkafka::producer::FutureProducer>,
}

impl AppState {
    /// Инициализация инфраструктуры с health-check каждого компонента.
    ///
    /// # Последовательность
    /// 1. Создание пула PostgreSQL + проверка через `SELECT 1`
    /// 2. Инициализация клиента Redis + проверка через `PING`
    /// 3. Создание Kafka-продюсера
    ///
    /// # Ошибки
    /// Возвращает `anyhow::Error` с контекстом, если любой из компонентов
    /// недоступен. Приложение не запустится при сбое инициализации.
    pub async fn new(settings: &Settings) -> Result<Self, anyhow::Error> {
        // 1. PostgreSQL — пул соединений + health-check
        let db_pool = PgPoolOptions::new()
            .max_connections(settings.database.max_connections)
            .connect(&settings.database.url)
            .await
            .context("failed to establish connection pool to PostgreSQL")?;

        sqlx::query("SELECT 1")
            .execute(&db_pool)
            .await
            .context("PostgreSQL health check failed (SELECT 1 query)")?;

        // 2. Redis — клиент + мультиплексированное соединение + PING
        let redis_client = redis::Client::open(settings.redis.url.as_str())
            .context("Failed to initialize Redis client (invalid URL or configuration)")?;

        let mut conn = redis_client
            .get_multiplexed_async_connection()
            .await
            .context("Failed to establish multiplexed async connection to Redis")?;

        let _: String = redis::cmd("PING")
            .query_async(&mut conn)
            .await
            .context("Redis health check failed (PING command)")?;

        // 3. Kafka — FutureProducer с таймаутом 5000 мс
        let kafka_producer: rdkafka::producer::FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &settings.kafka.brokers)
            .set("message.timeout.ms", "5000")
            .create()
            .context("Failed to create Kafka FutureProducer (check brokers config)")?;

        Ok(Self {
            db_pool,
            redis_client,
            kafka_producer: Arc::new(kafka_producer),
        })
    }
}
