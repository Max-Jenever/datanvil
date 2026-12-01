use application::event_repository::EventRepository;
use application::health::{KafkaHealthChecker, PostgresHealthChecker, RedisHealthChecker};
use app_config::get_settings;
use axum::Router;
use infrastructure::app_metrics::AppMetrics;
use infrastructure::batch_writer::BatchWriter;
use infrastructure::event_repository::PostgresEventRepository;
use infrastructure::health::{
    kafka::KafkaHealthCheckerImpl,
    postgres::PgHealthChecker,
    redis::RedisHealthCheckerImpl,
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

mod handlers;
mod router;
mod state;

use state::ApiState;

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    dotenvy::dotenv().ok();
    telemetry::init();

    let settings = get_settings().expect("Failed to load settings");
    info!(?settings, "configuration loaded");

    let infra = AppState::new(&settings).await?;
    info!("infrastructure initialized");

    let redis_conn = infra.redis_client.get_multiplexed_async_connection().await?;
    let redis_conn_hot = infra.redis_client.get_multiplexed_async_connection().await?;

    let dedup = Arc::new(Mutex::new(RedisDeduplication::new(redis_conn, 86400)));
    let hot_aggregates = Arc::new(Mutex::new(RedisHotAggregates::new(redis_conn_hot, 120)));
    let metrics = Arc::new(AppMetrics::new());

    let kafka_producer = Arc::new(KafkaEventProducer::new(
        &settings.kafka.brokers,
        &settings.kafka.topic_events,
    ));
    info!("Kafka producer initialized");

    // CancellationToken для graceful shutdown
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
        pg_health: Arc::new(PgHealthChecker::new(infra.db_pool.clone())) as Arc<dyn PostgresHealthChecker>,
        redis_health: Arc::new(RedisHealthCheckerImpl::new(infra.redis_client.clone())) as Arc<dyn RedisHealthChecker>,
        kafka_health: Arc::new(KafkaHealthCheckerImpl::new(infra.kafka_producer.clone())) as Arc<dyn KafkaHealthChecker>,
        event_tx: event_tx.clone(),
        event_repo: Arc::new(PostgresEventRepository::new(infra.db_pool.clone())) as Arc<dyn EventRepository>,
        hot_aggregates,
        metrics,
        shutdown_token: shutdown_token.clone(),
    });

    let app: Router = router::build_router(api_state);

    let addr = "0.0.0.0:8080";
    let listener = TcpListener::bind(addr).await?;
    info!(%addr, "HTTP server listening");

    // Запуск HTTP сервера с graceful shutdown
    // Запуск HTTP сервера с graceful shutdown
    let server = axum::serve(listener, app);
    
    // Клонируем токен ПЕРЕД перемещением в замыкание
    let server_shutdown_token = shutdown_token.clone();
    let server_handle = tokio::spawn(async move {
        server
            .with_graceful_shutdown(shutdown_signal(server_shutdown_token))
            .await
            .expect("HTTP server failed");
    });

    // Ожидание SIGTERM
    info!("Waiting for SIGTERM signal...");
    signal::ctrl_c().await.expect("Failed to listen for Ctrl+C");
    info!("Ctrl+C received, initiating graceful shutdown");

    // Отмена токена → HTTP сервер перестаёт принимать новые запросы
    shutdown_token.cancel();
    // Ждём завершения HTTP сервера
    server_handle.await?;
    info!("HTTP server stopped");

    // Закрываем sender канала → BatchWriter увидит закрытие и дочитает остаток
    drop(event_tx);
    info!("Event channel sender dropped, BatchWriter will drain remaining events");

    // Ждём завершения BatchWriter
    batch_writer_handle.await?;
    info!("Batch writer finished, all events flushed to Kafka");

    info!("API graceful shutdown completed");
    Ok(())
}

async fn shutdown_signal(token: CancellationToken) {
    token.cancelled().await;
    info!("Shutdown signal received via CancellationToken");
}
