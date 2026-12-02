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

#[derive(Debug, Deserialize)]
pub struct MetricsQuery {
    pub service: String,
    pub metric: String,
    pub from: Option<String>,
    pub to: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct MetricWindow {
    pub window_start: String,
    pub source: String,
    pub count: i64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
}

#[derive(Debug, Serialize)]
pub struct MetricsResponse {
    pub service: String,
    pub metric: String,
    pub windows: Vec<MetricWindow>,
}

pub async fn get_metrics(
    State(state): State<Arc<ApiState>>,
    Query(query): Query<MetricsQuery>,
) -> impl IntoResponse {
    // Валидация параметров from/to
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

    // Читаем горячие агрегаты из Redis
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

    // Читаем исторические агрегаты из PostgreSQL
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

    // Объединяем: Redis имеет приоритет
    let mut combined: std::collections::HashMap<String, MetricWindow> =
        std::collections::HashMap::new();

    for w in pg_windows {
        combined.insert(w.window_start.clone(), w);
    }

    for w in hot_windows {
        combined.insert(w.window_start.clone(), w);
    }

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
