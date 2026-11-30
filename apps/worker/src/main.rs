use aggregator::Aggregator;
use app_config::get_settings;
use consumer::KafkaConsumer;
use repository::AggregateWriter;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::info;

mod aggregator;
mod consumer;
mod repository;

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
    let mut aggregator = Aggregator::new(60);
    let windows_closed = Arc::new(AtomicU64::new(0));

    info!("Worker started, entering consume loop");

    loop {
        let (events, tpl) = consumer.poll_batch(1000, Duration::from_secs(5)).await;

        if events.is_empty() {
            let now = chrono::Utc::now();
            let closed = aggregator.close_windows(now);
            if !closed.is_empty() {
                writer.upsert(&closed).await?;
                windows_closed.fetch_add(closed.len() as u64, Ordering::Relaxed);
                info!(flushed = closed.len(), "Flushed closed windows (idle tick)");
            }
            continue;
        }

        for event in &events {
            aggregator.ingest(event);
        }

        let now = chrono::Utc::now();
        let closed = aggregator.close_windows(now);
        if !closed.is_empty() {
            writer.upsert(&closed).await?;
            windows_closed.fetch_add(closed.len() as u64, Ordering::Relaxed);
            info!(flushed = closed.len(), open = aggregator.open_window_count(), "Flushed closed windows");
        }

        consumer.commit(&tpl).await?;
        info!(processed = events.len(), "Batch processed and committed");
    }
}
