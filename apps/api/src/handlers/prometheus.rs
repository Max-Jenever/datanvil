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
pub async fn prometheus_metrics(State(state): State<Arc<ApiState>>) -> impl IntoResponse {

    // Получение mpsc канала (сколько событий ещё можно принять до переполнения).
    // Максимум = 100 000 (задано в main.rs).
    let channel_size = state.event_tx.capacity();
    // Генерация текста метрик в формате Prometheus.
    // Включает бизнес-метрики и системный индикатор channel_size.
    let metrics_text = state.metrics.to_prometheus(channel_size);

    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
        metrics_text,
    )
}
