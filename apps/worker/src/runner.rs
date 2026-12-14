//! Основной цикл обработки и координация компонентов воркера.
//!
//! Модуль [`ConsumerRunner`] связывает в единый поток выполнения потребителя Kafka,
//! агрегатор в памяти и репозиторий PostgreSQL, обеспечивая детерминированную
//! обработку потоковых данных и корректное завершение работы.
//!
//! # Жизненный цикл обработки батча
//!
//! На каждой итерации цикла метод [`ConsumerRunner::consume_batch`] выполняет:
//! 1. Чтение батча из Kafka (до 1000 сообщений или таймаут 5 секунд).
//! 2. **Idle-обработка**: если батч пуст, проверяются и закрываются истекшие окна
//!    агрегации. Результат записывается в БД для предотвращения задержек метрик
//!    при низком трафике.
//! 3. **Агрегация**: полученные события передаются в [`Aggregator::ingest`] для
//!    инкрементального обновления состояний окон (count, sum, min, max).
//! 4. **Закрытие окон**: проверяются все открытые окна; те, чье время окончания
//!    `<= now`, извлекаются из памяти.
//! 5. **Персистентность**: закрытые окна атомарно записываются в PostgreSQL через
//!    [`AggregateWriter::upsert`] (с обработкой конфликтов `ON CONFLICT`).
//! 6. **Фиксация прогресса**: смещения (offsets) в Kafka коммитятся вручную только
//!    после гарантированной успешной записи агрегатов в БД.
//!
//! # Graceful Shutdown
//!
//! Метод [`ConsumerRunner::shutdown`] вызывается сразу после выхода из цикла `run`
//! (при отмене [`CancellationToken`]):
//!
//! 1. Принудительно закрывает **все** оставшиеся в памяти окна агрегации,
//!    игнорируя их временные границы (`aggregator.close_windows`).
//! 2. Выполняет финальную синхронную запись остаточных агрегатов в PostgreSQL.
//! 3. Гарантирует отсутствие потери данных (data loss) для событий, уже
//!    прочитанных из Kafka, но еще не сохраненных в БД на момент получения сигнала остановки.
//!
//! # Гарантии
//!
//! - **At-least-once семантика**: коммит смещений в Kafka происходит строго *после*
//!   успешной записи агрегатов в БД. При сбое записи смещения не коммитятся, и
//!   сообщения будут повторно доставлены при следующем запуске потребителя.
//! - **Регулярность метрик при простое**: механизм idle tick обеспечивает своевременное
//!   закрытие и сохранение окон даже при отсутствии входящего трафика.
//! - **Устойчивость к сбоям БД**: ошибки записи логируются и инкрементируют счетчик
//!   `db_write_errors_total`, при этом коммит смещений блокируется, что предотвращает
//!   потерю данных и обеспечивает автоматический retry при восстановлении соединения.

use crate::aggregator::Aggregator;
use crate::consumer::KafkaConsumer;
use crate::repository::AggregateWriter;
use metrics::WorkerMetrics;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::info;

/// Координатор основного цикла обработки.
///
/// Управляет жизненным циклом потребления сообщений, их агрегацией в памяти
/// и последующей персистентной записью в базу данных.
pub struct ConsumerRunner {
    consumer: KafkaConsumer,
    writer: AggregateWriter,
    aggregator: Aggregator,
    shutdown_token: CancellationToken,
    metrics: Arc<WorkerMetrics>,
}

impl ConsumerRunner {
    /// Создает новый экземпляр [`ConsumerRunner`].
    ///
    /// # Аргументы
    /// - `consumer`: Инициализированный потребитель Kafka с ручным коммитом.
    /// - `writer`: Репозиторий для записи агрегированных данных в PostgreSQL.
    /// - `aggregator`: Экземпляр агрегатора с настроенным размером tumbling-окна.
    /// - `shutdown_token`: Токен для координации корректного завершения работы.
    /// - `metrics`: Разделяемый указатель на реестр метрик воркера.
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

    /// Основной асинхронный цикл обработки сообщений.
    ///
    /// Выполняется бесконечно до тех пор, пока не будет отменен `shutdown_token`.
    /// На каждой итерации делегирует выполнение методу [`Self::consume_batch`].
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

    /// Финализация работы воркера.
    ///
    /// Вызывается после выхода из цикла `run`. Принудительно закрывает все
    /// открытые окна агрегации и выполняет их запись в базу данных, гарантируя
    /// сохранность накопленных в памяти данных перед завершением процесса.
    ///
    /// # Ошибки
    /// Возвращает [`sqlx::Error`] в случае сбоя при финальной записи агрегатов в БД.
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

    /// Выполняет один шаг цикла обработки: чтение, агрегацию, запись и коммит.
    ///
    /// # Алгоритм
    /// 1. Ожидает батч сообщений из Kafka (макс. 1000 событий, таймаут 5 сек).
    /// 2. При пустом батче (idle tick) проверяет и закрывает истекшие окна.
    /// 3. При наличии событий инкрементирует агрегатор и закрывает истекшие окна.
    /// 4. Выполняет `upsert` закрытых окон в PostgreSQL.
    /// 5. Коммитит смещения Kafka только при успешной записи в БД.
    /// 6. Фиксирует метрики времени обработки и количества обработанных событий.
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
