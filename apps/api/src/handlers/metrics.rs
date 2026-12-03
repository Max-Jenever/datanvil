//! # Обработчик бизнес-метрик
//!
//! Реализует эндпоинт `GET /v1/metrics` для чтения агрегированных метрик
//! по заданным `service` и `metric` с опциональным фильтром по временному
//! диапазону.
//!
//! ## Архитектурная особенность: объединение двух источников данных
//!
//! Эндпоинт читает данные одновременно из двух хранилищ:
//! 1. **Redis** (`hot_aggregates`) — "горячие" агрегаты за последние ~2 минуты
//!    (TTL = 120 сек). Это данные, которые ещё не успел обработать Worker.
//! 2. **PostgreSQL** (`event_repo`) — исторические агрегаты, записанные Worker'ом
//!    после закрытия tumbling-окон.
//!
//! Результаты объединяются с **приоритетом Redis**: если для одного и того же
//! окна (`window_start`) существуют записи в обоих источниках, версия из Redis
//! перезаписывает версию из PostgreSQL. Это гарантирует актуальность данных
//! в переходный период между закрытием окна и его записью в БД.
//!
//! ## Контракт ответа
//!
//! Каждое окно в ответе содержит поле `source` (`"redis"` или `"postgres"`),
//! позволяющее клиенту понять происхождение данных. Окна отсортированы по
//! убыванию `window_start` (свежие первыми).

use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::state::ApiState;

/// Query-параметры для эндпоинта `GET /v1/metrics`.
///
/// # Обязательные параметры
/// - `service` — имя сервиса (например, `auth-service`).
/// - `metric` — имя метрики (например, `login_attempts`).
///
/// # Опциональные параметры
/// - `from` — нижняя граница временного диапазона в формате RFC3339
///   (например, `2026-12-03T10:00:00Z`).
/// - `to` — верхняя граница временного диапазона в формате RFC3339.
///
/// Если `from`/`to` не указаны или невалидны — фильтрация по времени
/// не применяется, возвращаются все доступные окна.
#[derive(Debug, Deserialize)]
pub struct MetricsQuery {
    pub service: String,
    pub metric: String,
    pub from: Option<String>,
    pub to: Option<String>,
}

/// DTO агрегированного окна метрики.
///
/// Представляет статистические показатели (count, sum, min, max)
/// за фиксированный 60-секундный интервал (`window_start`).
///
/// Поле `source` указывает происхождение данных:
/// - `"redis"` — горячий агрегат, ещё не записанный в БД.
/// - `"postgres"` — исторический агрегат, записанный Worker'ом.
#[derive(Debug, Serialize)]
pub struct MetricWindow {

    /// Начало окна в формате RFC3339 (например, `2026-12-03T10:30:00Z`).
    pub window_start: String,

    /// Источник данных: `"redis"` или `"postgres"`.
    pub source: String,

    /// Количество событий в окне.
    pub count: i64,

    /// Сумма значений событий.
    pub sum: f64,

    /// Минимальное значение события.
    pub min: f64,

    /// Максимальное значение события.
    pub max: f64,
}

/// DTO ответа эндпоинта `GET /v1/metrics`.
///
/// Содержит все окна агрегации для заданных `service` и `metric`,
/// отсортированные по убыванию `window_start`.
#[derive(Debug, Serialize)]
pub struct MetricsResponse {
    pub service: String,
    pub metric: String,
    pub windows: Vec<MetricWindow>,
}

/// Чтение агрегированных метрик с объединением данных из Redis и PostgreSQL.
///
/// # Контракт
///
/// - **Request**: `GET /v1/metrics?service=...&metric=...&from=...&to=...`
/// - **Response**:
///   - `200 OK` с телом [`MetricsResponse`].
///   - При ошибке чтения из Redis или PostgreSQL — соответствующие окна
///     исключаются из ответа (возвращается пустой `Vec` для этого источника).
///     Ошибка логируется, но не возвращается клиенту.
///
/// # Поток обработки
///
/// 1. **Парсинг временных границ**: `from`/`to` парсятся из RFC3339 в `DateTime<Utc>`.
///    Невалидные значения игнорируются (фильтрация не применяется).
///
/// 2. **Чтение из Redis**: вызов `hot_aggregates.get_for(service, metric)`
///    возвращает `Vec<(DateTime<Utc>, AggregateState)>`. Результат фильтруется
///    по `[from, to]` и маппится в [`MetricWindow`] с `source = "redis"`.
///
/// 3. **Чтение из PostgreSQL**: вызов `event_repo.get_aggregates(service, metric)`
///    возвращает исторические записи. Результат фильтруется и маппится
///    с `source = "postgres"`.
///
/// 4. **Объединение с приоритетом Redis**:
///    - Сначала в `HashMap<window_start, MetricWindow>` записываются окна из PostgreSQL.
///    - Затем окна из Redis перезаписывают существующие записи с тем же ключом.
///    - Это гарантирует, что если Worker ещё не записал окно в БД, клиент
///      получит актуальные данные из Redis.
///
/// 5. **Сортировка**: итоговый вектор сортируется по убыванию `window_start`
///    (свежие окна первыми).
///
/// # Обработка ошибок
///
/// Ошибки чтения из Redis или PostgreSQL не прерывают запрос. Если один из
/// источников недоступен, возвращаются данные только из другого источника.
/// Ошибка логируется через `tracing::error!`.
///
/// # Производительность
///
/// - Два последовательных запроса к внешним системам (Redis, PostgreSQL).
///   Параллелизация через `tokio::join!` возможна, но не реализована,
///   так как `hot_aggregates` требует `Mutex::lock()`, что блокирует
///   другие запросы к Redis.
/// - Фильтрация по времени выполняется в памяти, а не на стороне БД.
///   Для больших объёмов исторических данных рекомендуется добавить
///   параметры `from`/`to` непосредственно в SQL-запрос.
pub async fn get_metrics(
    State(state): State<Arc<ApiState>>,
    Query(query): Query<MetricsQuery>,
) -> impl IntoResponse {
    // Парсинг временных границ из RFC3339 в DateTime<Utc>.
    // Невалидные строки игнорируются (возвращается None).
    let from_dt = query.from.as_ref().and_then(|s| {
        DateTime::parse_from_rfc3339(s)
            .ok()
            .map(|dt| dt.with_timezone(&Utc))
    });
    let to_dt = query.to.as_ref().and_then(|s| {
        DateTime::parse_from_rfc3339(s)
            .ok()
            .map(|dt| dt.with_timezone(&Utc))
    });

    // 1. Чтение горячих агрегатов из Redis
    let hot_result = state
        .hot_aggregates
        .lock()
        .await
        .get_for(&query.service, &query.metric)
        .await;
    let hot_windows: Vec<MetricWindow> = match hot_result {
        Ok(items) => items
            .into_iter()
            .filter(|(ts, _)| {
                if let Some(from) = from_dt {
                    if *ts < from {
                        return false;
                    }
                }
                if let Some(to) = to_dt {
                    if *ts > to {
                        return false;
                    }
                }
                true
            })
            .map(|(ts, agg)| MetricWindow {
                window_start: ts.to_rfc3339(),
                source: "redis".to_string(),
                count: agg.count,
                sum: agg.sum,
                min: agg.min,
                max: agg.max,
            })
            .collect(),
        Err(e) => {
            tracing::error!(error = %e, "Failed to read hot aggregates from Redis");
            Vec::new()
        }
    };

    // 2. Чтение исторических агрегатов из PostgreSQL
    let pg_result = state
        .event_repo
        .get_aggregates(&query.service, &query.metric)
        .await;
    let pg_windows: Vec<MetricWindow> = match pg_result {
        Ok(records) => records
            .into_iter()
            .filter(|r| {
                if let Some(from) = from_dt {
                    if r.window_start < from {
                        return false;
                    }
                }
                if let Some(to) = to_dt {
                    if r.window_start > to {
                        return false;
                    }
                }
                true
            })
            .map(|r| MetricWindow {
                window_start: r.window_start.to_rfc3339(),
                source: "postgres".to_string(),
                count: r.count,
                sum: r.sum,
                min: r.min,
                max: r.max,
            })
            .collect(),
        Err(e) => {
            tracing::error!(error = %e, "Failed to read aggregates from PostgreSQL");
            Vec::new()
        }
    };

    // 3. Объединение с приоритетом Redis
    // Сначала записываем PostgreSQL, затем Redis перезаписывает совпадающие ключи.

    let mut combined: std::collections::HashMap<String, MetricWindow> =
        std::collections::HashMap::new();

    for w in pg_windows {
        combined.insert(w.window_start.clone(), w);
    }

    for w in hot_windows {
        combined.insert(w.window_start.clone(), w);
    }
    // 4. Сортировка по убыванию времени (свежие первыми)
    let mut windows: Vec<MetricWindow> = combined.into_values().collect();
    windows.sort_by(|a, b| b.window_start.cmp(&a.window_start));

    (
        StatusCode::OK,
        Json(MetricsResponse {
            service: query.service,
            metric: query.metric,
            windows,
        }),
    )
        .into_response()
}
