use crate::aggregator::Aggregator;
use crate::consumer::KafkaConsumer;
use crate::repository::AggregateWriter;
use metrics::WorkerMetrics;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::info;

pub struct ConsumerRunner {
    consumer: KafkaConsumer,
    writer: AggregateWriter,
    aggregator: Aggregator,
    shutdown_token: CancellationToken,
    metrics: Arc<WorkerMetrics>,
}

impl ConsumerRunner {
    pub fn new(
        consumer: KafkaConsumer,
        writer: AggregateWriter,
        aggregator: Aggregator,
        shutdown_token: CancellationToken,
        metrics: Arc<WorkerMetrics>,
    ) -> Self {
        Self {
            consumer,
            writer,
            aggregator,
            shutdown_token,
            metrics,
        }
    }

    pub async fn run(&mut self) {
        info!("Consumer runner started");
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

    pub async fn shutdown(mut self) -> Result<(), sqlx::Error> {
        let closed = self.aggregator.close_windows(chrono::Utc::now());
        if !closed.is_empty() {
            info!(windows = closed.len(), "Closing all remaining open windows");
            self.metrics
                .windows_closed_total
                .inc_by(closed.len() as u64);
            self.writer.upsert(&closed, &self.metrics).await?;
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
        let start = Instant::now();

        let (events, tpl) = self.consumer.poll_batch(1000, Duration::from_secs(5)).await;

        if events.is_empty() {
            let now = chrono::Utc::now();
            let closed = self.aggregator.close_windows(now);
            if !closed.is_empty() {
                self.metrics
                    .windows_closed_total
                    .inc_by(closed.len() as u64);
                if let Err(e) = self.writer.upsert(&closed, &self.metrics).await {
                    tracing::error!(error = %e, "Failed to write closed windows");
                }
                info!(flushed = closed.len(), "Flushed closed windows (idle tick)");
            }
            self.metrics
                .open_windows
                .set(self.aggregator.open_window_count() as i64);
            return;
        }

        self.metrics
            .kafka_messages_received_total
            .inc_by(events.len() as u64);

        for event in &events {
            self.aggregator.ingest(event);
        }

        let now = chrono::Utc::now();
        let closed = self.aggregator.close_windows(now);
        if !closed.is_empty() {
            self.metrics
                .windows_closed_total
                .inc_by(closed.len() as u64);
            if let Err(e) = self.writer.upsert(&closed, &self.metrics).await {
                tracing::error!(error = %e, "Failed to write closed windows");
                self.metrics.db_write_errors_total.inc();
            } else {
                self.metrics.db_writes_total.inc();
            }
            info!(
                flushed = closed.len(),
                open = self.aggregator.open_window_count(),
                "Flushed closed windows"
            );
        }

        self.metrics
            .open_windows
            .set(self.aggregator.open_window_count() as i64);

        if let Err(e) = self.consumer.commit(&tpl).await {
            tracing::error!(error = %e, "Failed to commit offsets");
            self.metrics.events_failed_total.inc();
        } else {
            self.metrics
                .events_processed_total
                .inc_by(events.len() as u64);
        }

        let duration = start.elapsed().as_secs_f64();
        self.metrics.processing_duration_seconds.observe(duration);

        info!(processed = events.len(), "Batch processed and committed");
    }
}
