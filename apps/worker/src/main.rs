mod aggregator;
mod consumer;
mod repository;
mod runner;

use aggregator::Aggregator;
use app_config::get_settings;
use consumer::KafkaConsumer;
use repository::AggregateWriter;
use runner::ConsumerRunner;
use tokio::signal;
use tokio_util::sync::CancellationToken;
use tracing::info;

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

    let consumer = KafkaConsumer::new(
        &settings.kafka.brokers,
        &settings.kafka.topic_events,
        "aggregator-group",
    );
    let writer = AggregateWriter::new(pool);
    let aggregator = Aggregator::new(60);
    let shutdown_token = CancellationToken::new();

    let mut runner = ConsumerRunner::new(consumer, writer, aggregator, shutdown_token.clone());

    // Слушатель Ctrl+C в отдельной задаче
    let token_clone = shutdown_token.clone();
    tokio::spawn(async move {
        signal::ctrl_c().await.expect("Failed to listen for Ctrl+C");
        info!("Ctrl+C received, initiating graceful shutdown");
        token_clone.cancel();
    });

    info!("Worker started");

    // Основной цикл: либо shutdown, либо завершение consume loop
    tokio::select! {
        _ = runner.run() => {
            info!("Consumer runner finished");
        }
    }

    // Финальный flush — runner владеет aggregator'ом и writer'ом
    runner.shutdown().await?;

    info!("Worker graceful shutdown completed");
    Ok(())
}
