//! # Обработчик метрик в формате Prometheus
//!
//! Реализует эндпоинт `GET /metrics` для экспорта бизнес-метрик приложения
//! в формате [Prometheus Exposition Format](https://prometheus.io/docs/instrumenting/exposition_formats/).
//!
//! ## Использование
//!
//! Эндпоинт предназначен для автоматического scrape'а Prometheus-сервером
//! или совместимыми системами мониторинга (VictoriaMetrics, Grafana Agent).
//! Стандартный интервал scrape — 15-30 секунд.
//!
//! ## Формат ответа
//!
//! - **Content-Type**: `text/plain; version=0.0.4; charset=utf-8`
//! - **Тело**: текст в формате Prometheus (метрики с лейблами, HELP и TYPE).
//!
//! ## Включаемые метрики
//!
//! 1. **Бизнес-метрики** (из [`AppMetrics`]):
//!    - Счетчики обработанных событий.
//!    - Счетчики ошибок.
//!    - Latency HTTP-запросов (если реализовано).
//!
//! 2. **Системные метрики**:
//!    - `event_channel_capacity` —剩余容量 `mpsc`-канала (индикатор backpressure).
//!      Низкое значение сигнализирует о перегрузке системы.

use axum::{extract::State, http::StatusCode, response::IntoResponse};
use std::sync::Arc;

use crate::state::ApiState;

/// Экспорт метрик в формате Prometheus.
///
/// # Контракт
///
/// - **Request**: `GET /metrics` (без параметров).
/// - **Response**:
///   - `200 OK` с телом в формате Prometheus exposition format.
///   - `Content-Type: text/plain; version=0.0.4; charset=utf-8`.
///
/// # Поток обработки
///
/// 1. Получение剩余容量 `mpsc`-канала через `event_tx.capacity()`.
///    Это количество слотов, доступных для новых событий (максимум 100 000).
///    Низкое значение (< 10%) указывает на перегрузку системы.
///
/// 2. Генерация текста метрик через `AppMetrics::to_prometheus(channel_size)`.
///    Метод форматирует внутренние счетчики в стандартный Prometheus-формат:
///    ```text
///    # HELP events_processed_total Total number of processed events
///    # TYPE events_processed_total counter
///    events_processed_total{service="auth",metric="login"} 12345
///    # HELP event_channel_capacity_remaining Remaining capacity of event channel
///    # TYPE event_channel_capacity_remaining gauge
///    event_channel_capacity_remaining 95000
///    ```
///
/// 3. Возврат ответа с правильным `Content-Type` для Prometheus scrape.
///
/// # Производительность
///
/// Операция легковесная: чтение атомарных счетчиков и форматирование строки.
/// Не блокирует другие запросы.
///
/// # Мониторинг
///
/// Рекомендуемые алерты на основе этих метрик:
/// - `event_channel_capacity_remaining < 10000` — критическая перегрузка.
/// - `rate(events_processed_total[5m]) == 0` — остановка обработки событий.
///
/// Экспорт метрик в формате Prometheus
pub async fn prometheus_metrics(State(state): State<Arc<ApiState>>) -> impl IntoResponse {
    // Обновляем gauge емкости канала
    let channel_size = state.event_tx.capacity();
    state.metrics.set_channel_capacity(channel_size);

    // Объединяем метрики из обоих реестров
    let mut metrics_text = state.metrics_registry.encode();

    // Добавляем бизнес-метрики вручную (так как они не зарегистрированы в основном реестре)
    // Обновляем gauge емкости канала перед экспортом
    let channel_size = state.event_tx.capacity();
    state.metrics.set_channel_capacity(channel_size);

    metrics_text.push_str(&format!(
        "# HELP events_received_total Total events received via HTTP\n\
     # TYPE events_received_total counter\n\
     events_received_total {}\n\n\
     # HELP events_published_total Total events published to Kafka\n\
     # TYPE events_published_total counter\n\
     events_published_total {}\n\n\
     # HELP duplicates_dropped_total Total duplicate events dropped\n\
     # TYPE duplicates_dropped_total counter\n\
     duplicates_dropped_total {}\n\n\
     # HELP windows_closed_total Total aggregation windows closed\n\
     # TYPE windows_closed_total counter\n\
     windows_closed_total {}\n\n\
     # HELP event_channel_capacity Remaining capacity of the event channel\n\
     # TYPE event_channel_capacity gauge\n\
     event_channel_capacity {}\n\n",
        state.metrics.events_received_total.get(),
        state.metrics.events_published_total.get(),
        state.metrics.duplicates_dropped_total.get(),
        state.metrics.windows_closed_total.get(),
        state.metrics.event_channel_capacity.get(),
    ));
    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
        metrics_text,
    )
}
