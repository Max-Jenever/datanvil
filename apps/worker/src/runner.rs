use crate::aggregator::Aggregator;
use crate::consumer::KafkaConsumer;
use crate::repository::AggregateWriter;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::info;

pub struct ConsumerRunner {
    consumer: KafkaConsumer,
    writer: AggregateWriter,
    aggregator: Aggregator,
    shutdown_token: CancellationToken,
}

impl ConsumerRunner {
    pub fn new(
        consumer: KafkaConsumer,
        writer: AggregateWriter,
        aggregator: Aggregator,
        shutdown_token: CancellationToken,
    ) -> Self {
        Self {
            consumer,
            writer,
            aggregator,
            shutdown_token,
        }
    }

    pub async fn run(&mut self) {
        info!("Consumer runner started");

        // Клонируем токен в локальную переменную, чтобы избежать конфликта заимствований
        let shutdown_token = self.shutdown_token.clone();

        loop {
            tokio::select! {
                _ = shutdown_token.cancelled() => {
                    info!("Shutdown signal received, stopping consume loop");
                    break;
                }
                _ = self.consume_batch() => {}
            }
        }
    }

    /// Финальный flush: закрывает все открытые окна и пишет в PG.
    /// Вызывается из main после завершения run().
    pub async fn shutdown(mut self) -> Result<(), sqlx::Error> {
        let closed = self.aggregator.close_windows(chrono::Utc::now());
        if !closed.is_empty() {
            info!(windows = closed.len(), "Closing all remaining open windows");
            self.writer.upsert(&closed).await?;
            info!(
                windows = closed.len(),
                "All remaining windows flushed to PostgreSQL"
            );
        } else {
            info!("No open windows to close");
        }
        Ok(())
    }

    async fn consume_batch(&mut self) {
        let (events, tpl) = self.consumer.poll_batch(1000, Duration::from_secs(5)).await;

        if events.is_empty() {
            let now = chrono::Utc::now();
            let closed = self.aggregator.close_windows(now);
            if !closed.is_empty() {
                if let Err(e) = self.writer.upsert(&closed).await {
                    tracing::error!(error = %e, "Failed to write closed windows");
                }
                info!(flushed = closed.len(), "Flushed closed windows (idle tick)");
            }
            return;
        }

        for event in &events {
            self.aggregator.ingest(event);
        }

        let now = chrono::Utc::now();
        let closed = self.aggregator.close_windows(now);
        if !closed.is_empty() {
            if let Err(e) = self.writer.upsert(&closed).await {
                tracing::error!(error = %e, "Failed to write closed windows");
            }
            info!(
                flushed = closed.len(),
                open = self.aggregator.open_window_count(),
                "Flushed closed windows"
            );
        }

        if let Err(e) = self.consumer.commit(&tpl).await {
            tracing::error!(error = %e, "Failed to commit offsets");
        }
        info!(processed = events.len(), "Batch processed and committed");
    }
}
