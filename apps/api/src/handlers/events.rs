//! # Обработчики бизнес-эндпоинтов событий
//!
//! Содержит два ключевых HTTP-обработчика:
//! - [`create_events`] — прием пакета событий (основной ingress-путь).
//! - [`list_events`] — чтение последних событий из PostgreSQL.
//!
//! ## Архитектурные особенности `create_events`
//! - **Backpressure**: при переполнении `mpsc`-канала возвращается `503`.
//! - **Fast Path**: обновление "горячих" агрегатов в Redis выполняется
//!   асинхронно через `tokio::spawn` и не блокирует ответ клиенту.
//! - **Graceful Shutdown-aware**: во время завершения работы новые события
//!   отклоняются с `503`.
//! - **Tumbling Windows**: для каждого события вычисляется начало
//!   60-секундного окна, используемое как ключ агрегации.

use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use chrono::{DateTime, Utc};
use contracts::{EventDto, EventsResponse};
use serde::Deserialize;
use std::sync::Arc;
use tokio::sync::mpsc::error::TrySendError;

use crate::state::ApiState;

/// Query-параметры для эндпоинта `GET /v1/events`.
///
/// Позволяет клиенту ограничить количество возвращаемых событий.
/// Значение по умолчанию — 100, максимум — 1000 (принудительно через `clamp`).
#[derive(Debug, Deserialize)]
pub struct ListEventsQuery {
    /// Максимальное количество событий в ответе.
    #[serde(default = "default_limit")]
    pub limit: i64,
}

/// Значение `limit` по умолчанию при отсутствии параметра в запросе.
fn default_limit() -> i64 {
    100
}

/// Прием пакета событий от клиента.
///
/// # Контракт
///
/// - **Request**: `POST /v1/events` с телом `Vec<EventDto>` (JSON).
/// - **Response**:
///   - `202 Accepted` — события приняты в обработку.
///   - `400 Bad Request` — пустой массив событий.
///   - `503 Service Unavailable` — сервер в состоянии shutdown ИЛИ
///     канал переполнен (backpressure).
///
/// # Поток обработки (для каждого события в пакете)
///
/// 1. **Проверка shutdown**: если `CancellationToken` отменен — немедленный `503`.
/// 2. **Вычисление `window_start`**: выравнивание timestamp события по началу
///    60-секундного tumbling-окна. Формула: `ts - (ts % 60)`.
/// 3. **Fast Path (Redis)**: асинхронное обновление "горячего" агрегата
///    (`count`, `sum`, `min`, `max`) в Redis. Выполняется в отдельной задаче
///    через `tokio::spawn` — ошибка логируется, но не влияет на ответ клиенту.
/// 4. **Reliable Path (канал)**: событие отправляется в `mpsc`-канал
///    емкостью 100 000 через `try_send`. При переполнении — `503`.
///
/// # Гарантии
///
/// - Ответ клиенту возвращается **до** фактической публикации в Kafka.
/// - При graceful shutdown остаток канала будет дочитан `BatchWriter`'ом
///   и отправлен в Kafka (см. `main.rs`).
/// - Дедупликация выполняется на стороне `BatchWriter`, а не здесь —
///   это снижает latency ответа.
///
/// # Производительность
///
/// Обработка пакета линейна по количеству событий. Для каждого события
/// создается одна `tokio::spawn` задача для Redis — это допустимо при
/// умеренном трафике, но при высокой нагрузке может потребоваться
/// пакетное обновление Redis.
pub async fn create_events(
    State(state): State<Arc<ApiState>>,
    Json(events): Json<Vec<EventDto>>,
) -> impl IntoResponse {
    // Отклоняем запросы во время graceful shutdown, чтобы не накапливать
    // события в канале, который уже не будет обработан до конца.
    if state.shutdown_token.is_cancelled() {
        tracing::warn!("Shutdown in progress, rejecting new events");
        return (StatusCode::SERVICE_UNAVAILABLE, "server is shutting down").into_response();
    }

    if events.is_empty() {
        return (StatusCode::BAD_REQUEST, "events array is empty").into_response();
    }

    // Вычисление начала tumbling-окна (60 секунд).
    // Все события с timestamp в диапазоне [window_start, window_start + 60)
    // попадут в один и тот же агрегат.
    for event in events {
        let window_start = {
            let ts = event.timestamp.timestamp();
            let window_secs = 60;
            let aligned = ts - ts.rem_euclid(window_secs);
            DateTime::from_timestamp(aligned, 0).unwrap_or(Utc::now())
        };

        // Fast Path: асинхронное обновление горячего агрегата в Redis.
        // Clone полей необходим, так как они перемещаются в замыкание spawn-задачи.
        let hot = state.hot_aggregates.clone();
        let service = event.service.clone();
        let metric = event.metric.clone();
        let value = event.value;
        tokio::spawn(async move {
            if let Err(e) = hot
                .lock()
                .await
                .update(&service, &metric, window_start, value)
                .await
            {
                tracing::error!(error = %e, "Failed to update hot aggregate in Redis");
            }
        });

        // Reliable Path: отправка в канал для последующей публикации в Kafka.
        // try_send не блокирует — при переполнении немедленно возвращаем 503.
        if let Err(TrySendError::Full(_)) = state.event_tx.try_send(event) {
            tracing::warn!("Channel is full, returning 503 Service Unavailable");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "system overloaded, please retry later",
            )
                .into_response();
        }
    }

    (StatusCode::ACCEPTED, "events accepted for processing").into_response()
}

/// Чтение последних событий из PostgreSQL.
///
/// # Контракт
///
/// - **Request**: `GET /v1/events?limit=N` (N опционален, default=100).
/// - **Response**:
///   - `200 OK` с телом `EventsResponse { count, events }`.
///   - `500 Internal Server Error` при ошибке БД.
///
/// # Валидация `limit`
///
/// Значение принудительно ограничивается диапазоном `[1, 1000]` через `clamp`,
/// чтобы предотвратить:
/// - `limit <= 0` — бессмысленный запрос.
/// - `limit > 1000` — потенциально тяжелый запрос к БД (DoS-риск).
pub async fn list_events(
    State(state): State<Arc<ApiState>>,
    Query(query): Query<ListEventsQuery>,
) -> impl IntoResponse {
    let limit = query.limit.clamp(1, 1000);

    match state.event_repo.get_latest_events(limit).await {
        Ok(events) => (
            StatusCode::OK,
            Json(EventsResponse {
                count: events.len(),
                events,
            }),
        )
            .into_response(),
        Err(e) => {
            tracing::error!(error = %e, "failed to fetch events");
            (StatusCode::INTERNAL_SERVER_ERROR, "database error").into_response()
        }
    }
}
