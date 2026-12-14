//! Точка входа воркера агрегации событий.
//!
//! # Жизненный цикл
//! 1. Загрузка конфигурации из `.env` и инициализация системы телеметрии (`telemetry::init`).
//! 2. Инициализация пула соединений PostgreSQL (`sqlx::PgPool`) с ограничением до 5 соединений.
//! 3. Создание реестра метрик Prometheus и инициализация специфичных для воркера метрик (`WorkerMetrics`).
//! 4. Инициализация [`KafkaConsumer`] с ручной фиксацией смещений (manual commit) и подпиской на топик событий.
//! 5. Создание экземпляров [`AggregateWriter`] (для записи в БД) и [`Aggregator`] (с размером tumbling-окна 10 секунд).
//! 6. Создание [`CancellationToken`] для координации корректного завершения работы.
//! 7. Инициализация [`ConsumerRunner`], объединяющего потребитель, агрегатор и репозиторий.
//! 8. Запуск фонового HTTP-сервера (Axum) на порту `9001` для отдачи метрик в формате Prometheus.
//! 9. Запуск фоновой задачи прослушивания сигнала `SIGINT` (Ctrl+C) для триггера отмены токена.
//! 10. Вход в основной цикл обработки через [`ConsumerRunner::run`], ожидающий завершения по токену.
//! 11. Вызов [`ConsumerRunner::shutdown`] для принудительного закрытия и сохранения всех незавершенных окон агрегации.
//!
//! # Graceful Shutdown
//!
//! При получении сигнала `SIGINT` (Ctrl+C):
//!
//! 1. Фоновая задача сигнала вызывает `shutdown_token.cancel()`.
//! 2. Основной цикл [`ConsumerRunner::run`] прерывается через `tokio::select!`.
//! 3. Вызывается метод [`ConsumerRunner::shutdown`], который:
//!    - Принудительно закрывает все открытые окна агрегации (`aggregator.close_windows`).
//!    - Выполняет синхронную запись (`upsert`) оставшихся агрегатов в PostgreSQL.
//! 4. Процесс завершается с кодом 0 только после успешного сохранения остаточных данных.
//!
//! # Гарантии
//!
//! - **Отсутствие потери данных при завершении**: все агрегаты, накопленные в памяти, принудительно флешатся в БД на этапе shutdown.
//! - **At-least-once семантика**: смещения в Kafka коммитятся только после успешной записи агрегатов в PostgreSQL (логика реализована в [`runner.rs`]).
//! - **Изоляция метрик**: HTTP-сервер метрик работает на выделенном порту (`9001`), не блокируя основной цикл обработки сообщений и не зависящий от основного API.

mod aggregator;
mod consumer;
mod repository;
mod runner;

use aggregator::Aggregator;
use app_config::get_settings;
use consumer::KafkaConsumer;
use metrics::WorkerMetrics;
use prometheus_client::encoding::text::encode;
use repository::AggregateWriter;
use runner::ConsumerRunner;
use std::sync::Arc;
use tokio::signal;
use tokio_util::sync::CancellationToken;
use tracing::info;

/// # Ошибки рантайма
///
/// - Ошибка загрузки конфигурации (`get_settings`).
/// - Ошибка подключения к базе данных PostgreSQL (недоступность, неверные учетные данные, исчерпание лимита соединений).
/// - Ошибка инициализации или подписки Kafka-потребителя (недоступность брокеров).
/// - Ошибка биндинга TCP-сокета для HTTP-сервера метрик (порт 9001 занят).
/// - Ошибка выполнения финального флеша агрегатов при graceful shutdown.
#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    dotenvy::dotenv().ok();
    telemetry::init();

    let settings = get_settings().expect("Failed to load settings");
    info!(?settings, "Worker configuration loaded");

    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(5)
        .connect(&settings.database.url)
        .await?;

    let mut registry = prometheus_client::registry::Registry::default();
    let worker_metrics = Arc::new(WorkerMetrics::new(&mut registry));

    let consumer = KafkaConsumer::new(
        &settings.kafka.brokers,
        &settings.kafka.topic_events,
        "aggregator-group",
    );
    let writer = AggregateWriter::new(pool);
    let aggregator = Aggregator::new(10);
    let shutdown_token = CancellationToken::new();

    let mut runner = ConsumerRunner::new(
        consumer,
        writer,
        aggregator,
        shutdown_token.clone(),
        worker_metrics.clone(),
    );

    // HTTP-сервер для метрик на порту 9000
    let registry_arc = Arc::new(registry);
    let registry_for_server = registry_arc.clone();

    tokio::spawn(async move {
        let app = axum::Router::new()
            .route("/metrics", axum::routing::get(metrics_handler))
            .with_state(registry_for_server);

        let listener = tokio::net::TcpListener::bind("0.0.0.0:9001")
            .await
            .expect("Failed to bind metrics server");
        info!("Metrics server listening on 0.0.0.0:9001");
        axum::serve(listener, app)
            .await
            .expect("Metrics server failed");
    });

    let token_clone = shutdown_token.clone();
    tokio::spawn(async move {
        signal::ctrl_c().await.expect("Failed to listen for Ctrl+C");
        info!("Ctrl+C received, initiating graceful shutdown");
        token_clone.cancel();
    });

    info!("Worker started");

    tokio::select! {
        _ = runner.run() => {
            info!("Consumer runner finished");
        }
    }

    runner.shutdown().await?;

    info!("Worker graceful shutdown completed");
    Ok(())
}

/// HTTP-обработчик для отдачи метрик в формате Prometheus.
///
/// Извлекает [`prometheus_client::registry::Registry`] из состояния Axum,
/// сериализует его в текстовый формат (версия 0.0.4) и возвращает с соответствующим
/// заголовком `content-type`.
async fn metrics_handler(
    axum::extract::State(registry): axum::extract::State<
        Arc<prometheus_client::registry::Registry>,
    >,
) -> impl axum::response::IntoResponse {
    let mut buffer = String::new();
    encode(&mut buffer, &registry).unwrap();
    ([("content-type", "text/plain; version=0.0.4")], buffer)
}
