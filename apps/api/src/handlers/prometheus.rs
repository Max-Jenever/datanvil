use axum::{
    extract::State,
    http::StatusCode,
    response::IntoResponse,
};
use std::sync::Arc;

use crate::state::ApiState;

pub async fn prometheus_metrics(
    State(state): State<Arc<ApiState>>,
) -> impl IntoResponse {
    let channel_size = state.event_tx.capacity();
    let metrics_text = state.metrics.to_prometheus(channel_size);

    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
        metrics_text,
    )
}
