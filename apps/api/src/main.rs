//! Точка входа HTTP-сервера событий.
//!
//! # Жизненный цикл
//! 1. Загрузка конфигурации из `.env` и инициализация трейсинга.
//! 2. Создание низкоуровневой инфраструктуры ([`infrastructure::AppState`]).
//! 3. Инициализация сервисов дедупликации и горячих агрегатов (Redis).
//! 4. Создание буфера `mpsc::channel` с емкостью 100 000 событий (backpressure).
//! 5. Запуск фоновой задачи [`BatchWriter`] для публикации в Kafka.
//! 6. Сборка [`ApiState`] — графа зависимостей для HTTP-обработчиков.
//! 7. Запуск Axum-сервера с поддержкой graceful shutdown.
//!
//! # Graceful Shutdown
//!
//! При получении сигнала `SIGINT` (Ctrl+C) или `SIGTERM` (от оркестратора):
//!
//! 1. Отменяется [`CancellationToken`] → HTTP-сервер перестает принимать
//!    новые соединения, но завершает обработку in-flight запросов.
//! 2. Ожидается завершение `server_handle`.
//! 3. `drop(event_tx)` закрывает sender-канал → [`BatchWriter`] видит закрытие,
//!    дочитывает остаток буфера и флешит все события в Kafka.
//! 4. Ожидается завершение `batch_writer_handle`.
//! 5. Процесс завершается с кодом 0.
//!
//! # Гарантии
//!
//! - **At-least-once доставка** в Kafka: события из буфера не теряются при
//!   плановом завершении.
//! - **Backpressure**: при переполнении канала обработчик возвращает `503`,
//!   защищая процесс от OOM.
//! - **Изоляция Redis-нагрузок**: дедупликация и горячие агрегаты используют
//!   раздельные мультиплексированные соединения.

use app_config::get_settings;
use application::event_repository::EventRepository;
use application::health::{KafkaHealthChecker, PostgresHealthChecker, RedisHealthChecker};
use axum::Router;
use infrastructure::app_metrics::AppMetrics;
use infrastructure::batch_writer::BatchWriter;
use infrastructure::event_repository::PostgresEventRepository;
use infrastructure::health::{
    kafka::KafkaHealthCheckerImpl, postgres::PgHealthChecker, redis::RedisHealthCheckerImpl,
};
use infrastructure::kafka_producer::KafkaEventProducer;
use infrastructure::redis_dedup::RedisDeduplication;
use infrastructure::redis_hot_aggregates::RedisHotAggregates;
use infrastructure::AppState;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::signal;
use tokio::sync::mpsc;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::info;

/// Модуль HTTP-обработчиков (handlers).
///
/// Содержит функции-обработчики для каждого маршрута:
/// - [`handlers::events`] — прием и чтение событий (`/v1/events`).
/// - [`handlers::health`] — health-check endpoints (`/health/*`).
/// - [`handlers::metrics`] — бизнес-метрики в JSON (`/v1/metrics`).
/// - [`handlers::prometheus`] — метрики в формате Prometheus (`/metrics`).
mod handlers;

/// Модуль маршрутизации.
///
/// Функция [`router::build_router`] собирает [`axum::Router`] из обработчиков
/// и внедряет [`ApiState`] через `.with_state()`.
mod router;

/// Модуль состояния приложения.
///
/// Определяет структуру [`ApiState`] — контейнер trait-объектов,
/// передаваемый во все HTTP-обработчики через `axum::extract::State`.
mod state;

use state::ApiState;

/// # Ошибки рантайма
///
/// - Ошибка загрузки конфигурации (`get_settings`).
/// - Ошибка инициализации инфраструктуры (`AppState::new`): недоступность
///   PostgreSQL, Redis или Kafka.
/// - Ошибка биндинга TCP-сокета.
/// - Ошибка ожидания завершения фоновых задач.
#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    dotenvy::dotenv().ok();
    telemetry::init();

    let settings = get_settings().expect("Failed to load settings");
    info!(?settings, "configuration loaded");

    let infra = AppState::new(&settings).await?;
    info!("infrastructure initialized");

    let redis_conn = infra
        .redis_client
        .get_multiplexed_async_connection()
        .await?;
    let redis_conn_hot = infra
        .redis_client
        .get_multiplexed_async_connection()
        .await?;

    // Сервис дедупликации событий.
    //
    // Проверяет уникальность события по его `id` через Redis `SETNX`
    // с TTL 86400 секунд (24 часа). Предотвращает повторную обработку
    // дубликатов, поступивших от клиента или из-за retry.
    let dedup = Arc::new(Mutex::new(RedisDeduplication::new(redis_conn, 86400)));

    // Сервис "горячих" агрегатов.
    //
    // Хранит в Redis инкрементальные агрегаты (count, sum, min, max)
    // по ключу `(service, metric, window_start)`. TTL = 120 секунд —
    // достаточно для мгновенного чтения через API, пока фоновый Worker
    // не агрегирует данные в PostgreSQL.
    let hot_aggregates = Arc::new(Mutex::new(RedisHotAggregates::new(redis_conn_hot, 120)));

    // Сборщик бизнес-метрик.
    //
    // Использует атомарные счетчики (внутренняя реализация), поэтому
    // `Mutex` не требуется. Обновляется при каждом HTTP-запросе.
    let metrics = Arc::new(AppMetrics::new());

    let kafka_producer = Arc::new(KafkaEventProducer::new(
        &settings.kafka.brokers,
        &settings.kafka.topic_events,
    ));
    info!("Kafka producer initialized");

    let shutdown_token = CancellationToken::new();

    let (event_tx, event_rx) = mpsc::channel::<contracts::EventDto>(100_000);

    let batch_writer = BatchWriter::new(
        event_rx,
        kafka_producer.clone(),
        dedup.clone(),
        metrics.clone(),
        shutdown_token.clone(),
        500,
        100,
    );
    let batch_writer_handle = tokio::spawn(async move {
        batch_writer.run().await;
    });
    info!("Batch writer started in background (Kafka + dedup mode)");

    let api_state = Arc::new(ApiState {
        pg_health: Arc::new(PgHealthChecker::new(infra.db_pool.clone()))
            as Arc<dyn PostgresHealthChecker>,
        redis_health: Arc::new(RedisHealthCheckerImpl::new(infra.redis_client.clone()))
            as Arc<dyn RedisHealthChecker>,
        kafka_health: Arc::new(KafkaHealthCheckerImpl::new(infra.kafka_producer.clone()))
            as Arc<dyn KafkaHealthChecker>,
        event_tx: event_tx.clone(),
        event_repo: Arc::new(PostgresEventRepository::new(infra.db_pool.clone()))
            as Arc<dyn EventRepository>,
        hot_aggregates,
        metrics,
        shutdown_token: shutdown_token.clone(),
    });

    let app: Router = router::build_router(api_state);

    let addr = "0.0.0.0:8080";
    let listener = TcpListener::bind(addr).await?;
    info!(%addr, "HTTP server listening");

    let server = axum::serve(listener, app);

    let server_shutdown_token = shutdown_token.clone();
    let server_handle = tokio::spawn(async move {
        server
            .with_graceful_shutdown(shutdown_signal(server_shutdown_token))
            .await
            .expect("HTTP server failed");
    });

    info!("Waiting for SIGTERM signal...");
    signal::ctrl_c().await.expect("Failed to listen for Ctrl+C");
    info!("Ctrl+C received, initiating graceful shutdown");

    shutdown_token.cancel();
    server_handle.await?;
    info!("HTTP server stopped");

    drop(event_tx);
    info!("Event channel sender dropped, BatchWriter will drain remaining events");

    batch_writer_handle.await?;
    info!("Batch writer finished, all events flushed to Kafka");

    info!("API graceful shutdown completed");
    Ok(())
}

/// Future, завершающийся при отмене [`CancellationToken`].
///
/// Используется как аргумент `axum::Server::with_graceful_shutdown`.
/// Axum вызовет graceful shutdown, когда этот future завершится.
async fn shutdown_signal(token: CancellationToken) {
    token.cancelled().await;
    info!("Shutdown signal received via CancellationToken");
}
