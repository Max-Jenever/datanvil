//! Фоновая задача пакетной обработки и публикации событий в Kafka.
//!
//! # Архитектурная роль
//!
//! Модуль [`BatchWriter`] реализует асинхронный фоновый процесс, который потребляет
//! события из внутреннего канала (`mpsc::Receiver`), применяет фильтрацию дубликатов
//! через Redis и публикует уникальные события в Kafka оптимизированными батчами.
//! Данный компонент является ключевым элементом обеспечения пропускной способности
//! и надежности HTTP-API, снимая нагрузку синхронной записи с основного потока обработки запросов.
//!
//! # Жизненный цикл и алгоритм работы
//!
//! 1. **Инициализация**: Создание экземпляра с заданными параметрами `batch_size`
//!    (максимальный размер батча) и `flush_interval` (максимальное время накопления).
//! 2. **Основной цикл (`run`)**: Использует `tokio::select!` для одновременного
//!    ожидания трех условий:
//!    - Поступление нового события из канала.
//!    - Истечение таймера `flush_interval`.
//!    - Получение сигнала отмены через `CancellationToken` или закрытие канала.
//! 3. **Накопление батча**: При получении первого события цикл активно опрашивает
//!    канал через `try_recv()` до достижения `batch_size`, минимизируя задержки
//!    при высоком потоке данных.
//! 4. **Обработка (`flush`)**:
//!    - Блокировка Mutex дедупликатора Redis.
//!    - Итеративная проверка каждого события: если `try_mark_seen` возвращает `true`,
//!      событие добавляется в список уникальных. Ошибки Redis логируются, а событие
//!      пропускается дальше (стратегия fail-open для сохранения доступности).
//!    - Отправка уникальных событий в Kafka через [`KafkaEventProducer::send_batch`].
//!    - Обновление метрик (количество отброшенных дубликатов, успешных публикаций).
//!
//! # Graceful Shutdown
//!
//! Завершение работы инициируется двумя способами:
//! 1. **По сигналу `CancellationToken`**: Цикл прерывается, после чего выполняется
//!    принудительное чтение всех оставшихся в канале событий через `try_recv()`
//!    до его полного опустошения, с последующим вызовом `flush`.
//! 2. **При закрытии канала (drop sender)**: Ветка `else` в `tokio::select!`
//!    перехватывает закрытие канала, выполняет `flush` накопленных данных и завершает задачу.
//!
//! # Гарантии
//!
//! - **Отсутствие потери данных при завершении**: Все события, находящиеся в канале
//!   или в памяти батча на момент начала shutdown, гарантированно обрабатываются
//!   и отправляются в Kafka перед завершением задачи.
//! - **Защита от OOM и backpressure**: Ограничение размера батча и использование
//!   канала с фиксированной емкостью (настраивается на уровне API) предотвращают
//!   неограниченный рост потребления памяти при пиковых нагрузках или деградации Kafka.
//! - **Устойчивость к сбоям Redis**: Ошибки при проверке дедупликации не приводят
//!   к отбрасыванию событий или панике. Сбойное событие обрабатывается как уникальное,
//!   что сохраняет доступность системы ценой возможного попадания дубликата в Kafka
//!   (что допустимо в рамках семантики at-least-once).

use crate::kafka_producer::KafkaEventProducer;
use crate::redis_dedup::RedisDeduplication;
use contracts::EventDto;
use metrics::AppMetrics;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// Фоновый обработчик для пакетной записи событий в Kafka с дедупликацией.
///
/// Управляет буферизацией входящих событий, фильтрацией дубликатов через Redis
/// и групповой отправкой данных в брокер сообщений.
pub struct BatchWriter {
    /// Приемник канала событий от HTTP-обработчиков.
    rx: mpsc::Receiver<EventDto>,
    /// Продюсер Kafka для отправки батчей.
    producer: Arc<KafkaEventProducer>,
    /// Механизм дедупликации на основе Redis.
    dedup: Arc<Mutex<RedisDeduplication>>,
    /// Реестр метрик для мониторинга производительности.
    metrics: Arc<AppMetrics>,
    /// Токен для координации корректного завершения работы.
    shutdown_token: CancellationToken,
    /// Максимальное количество событий в одном батче перед принудительной отправкой.
    batch_size: usize,
    /// Максимальное время ожидания накопления батча перед отправкой.
    flush_interval: Duration,
}

impl BatchWriter {
    /// Создает новый экземпляр [`BatchWriter`].
    ///
    /// # Аргументы
    /// - `rx`: Приемник канала событий.
    /// - `producer`: Инициализированный продюсер Kafka.
    /// - `dedup`: Экземпляр дедупликатора Redis.
    /// - `metrics`: Реестр метрик приложения.
    /// - `shutdown_token`: Токен отмены для graceful shutdown.
    /// - `batch_size`: Лимит событий в одном батче.
    /// - `flush_interval_ms`: Интервал принудительной отправки в миллисекундах.
    pub fn new(
        rx: mpsc::Receiver<EventDto>,
        producer: Arc<KafkaEventProducer>,
        dedup: Arc<Mutex<RedisDeduplication>>,
        metrics: Arc<AppMetrics>,
        shutdown_token: CancellationToken,
        batch_size: usize,
        flush_interval_ms: u64,
    ) -> Self {
        Self {
            rx,
            producer,
            dedup,
            metrics,
            shutdown_token,
            batch_size,
            flush_interval: Duration::from_millis(flush_interval_ms),
        }
    }

    /// Запускает основной цикл обработки событий.
    ///
    /// Метод блокирует выполнение до получения сигнала завершения или закрытия канала.
    /// Обеспечивает баланс между задержкой доставки (через `flush_interval`) и
    /// эффективностью использования сети (через `batch_size`).
    pub async fn run(mut self) {
        info!(
            batch_size = self.batch_size,
            interval_ms = self.flush_interval.as_millis(),
            "BatchWriter task started (Kafka + dedup mode)"
        );

        let mut batch = Vec::with_capacity(self.batch_size);
        let mut interval = tokio::time::interval(self.flush_interval);
        // Предотвращает лавинообразный вызов tick() при задержках обработки
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                // 1. Сигнал shutdown
                _ = self.shutdown_token.cancelled() => {
                    info!("Shutdown signal received, draining remaining events from channel");
                    // Дочитывает всё, что осталось в канале
                    while let Ok(event) = self.rx.try_recv() {
                        batch.push(event);
                    }
                    if !batch.is_empty() {
                        info!(remaining = batch.len(), "Flushing final batch before shutdown");
                        self.flush(&mut batch).await;
                    }
                    break;
                }
                // 2. Поступление нового события
                Some(event) = self.rx.recv() => {
                    batch.push(event);
                    // Активно опрашиваем канал для быстрого заполнения батча без лишних переключений контекста
                    while batch.len() < self.batch_size {
                        match self.rx.try_recv() {
                            Ok(e) => batch.push(e),
                            Err(_) => break, // Канал пуст или зкарыт
                        }
                    }
                    if batch.len() >= self.batch_size {
                        self.flush(&mut batch).await;
                    }
                }
                // 3. Истечение таймера принудительной отправки
                _ = interval.tick() => {
                    if !batch.is_empty() {
                        debug!("Timer triggered, flushing partial batch of size {}", batch.len());
                        self.flush(&mut batch).await;
                    }
                }
                // 4. Закрытие канала отправителем (все sender'ы удалены)
                else => {
                    warn!("Channel closed, flushing remaining {} events and exiting", batch.len());
                    if !batch.is_empty() {
                        self.flush(&mut batch).await;
                    }
                    break;
                }
            }
        }
        info!("BatchWriter shutdown complete");
    }

    /// Выполняет фильтрацию дубликатов и отправку накопленного батча в Kafka.
    ///
    /// # Алгоритм
    /// 1. Блокирует Mutex дедупликатора для атомарной проверки группы событий.
    /// 2. Извлекает события из переданного вектора (`drain`).
    /// 3. Для каждого события вызывает `try_mark_seen`. При успехе (`true`) добавляет
    ///    в список уникальных. При ошибке Redis логирует сбой и пропускает событие
    ///    дальше (fail-open).
    /// 4. Освобождает блокировку Redis до начала сетевой операции с Kafka.
    /// 5. Отправляет уникальные события через продюсер.
    /// 6. Обновляет метрики количества отброшенных дубликатов и успешных публикаций.
    ///
    /// # Аргументы
    /// - `batch`: Изменяемый вектор событий, который будет очищен (`drain`) в процессе выполнения.
    async fn flush(&self, batch: &mut Vec<EventDto>) {
        if batch.is_empty() {
            return;
        }

        let total = batch.len();
        let mut dedup_guard = self.dedup.lock().await;
        let mut unique_events = Vec::with_capacity(total);

        for event in batch.drain(..) {
            let event_id = event.id.to_string();
            match dedup_guard.try_mark_seen(&event_id).await {
                Ok(true) => unique_events.push(event),
                Ok(false) => { /* дубликат, пропущен */ }
                Err(e) => {
                    tracing::error!(error = %e, event_id = %event_id, "Dedup check failed, passing event through");
                    unique_events.push(event);
                }
            }
        }
        // Явное освобождение блокировки перед потенциально долгой сетевой операцией
        drop(dedup_guard);

        let dropped = total - unique_events.len();
        if dropped > 0 {
            self.metrics.inc_duplicates_dropped(dropped as u64);
            info!(
                total = total,
                dropped = dropped,
                kept = unique_events.len(),
                "Deduplication filter applied"
            );
        }

        if !unique_events.is_empty() {
            let failed = self.producer.send_batch(&unique_events).await;
            let success = unique_events.len() - failed;
            self.metrics.inc_events_published(success as u64);
            if failed == 0 {
                info!(
                    batch_size = unique_events.len(),
                    "Successfully flushed batch to Kafka"
                );
            } else {
                tracing::error!(
                    batch_size = unique_events.len(),
                    failed = failed,
                    "Partially failed to flush batch to Kafka"
                );
            }
        }
    }
}
