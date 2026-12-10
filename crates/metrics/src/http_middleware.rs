//! Tower middleware для автоматического сбора HTTP-метрик

use axum::http::Request;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::{counter::Counter, histogram::Histogram};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;
use tower_layer::Layer;
use tower_service::Service;

use super::registry::HttpRequestLabels;

/// Middleware слой для инструментирования HTTP-запросов
#[derive(Clone)] // <-- ДОБАВЛЕНО
pub struct HttpMetricsLayer {
    requests_total: Family<HttpRequestLabels, Counter>,
    request_duration: Family<HttpRequestLabels, Histogram>,
}

impl HttpMetricsLayer {
    pub fn new(
        requests_total: Family<HttpRequestLabels, Counter>,
        request_duration: Family<HttpRequestLabels, Histogram>,
    ) -> Self {
        Self {
            requests_total,
            request_duration,
        }
    }
}

impl<S> Layer<S> for HttpMetricsLayer {
    type Service = HttpMetricsMiddleware<S>;

    fn layer(&self, inner: S) -> Self::Service {
        HttpMetricsMiddleware {
            inner,
            requests_total: self.requests_total.clone(),
            request_duration: self.request_duration.clone(),
        }
    }
}

#[derive(Clone)] // <-- ДОБАВЛЕНО
pub struct HttpMetricsMiddleware<S> {
    inner: S,
    requests_total: Family<HttpRequestLabels, Counter>,
    request_duration: Family<HttpRequestLabels, Histogram>,
}

// Явно указываем, что реализуем трейт Service из crate tower_service
impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for HttpMetricsMiddleware<S>
where
    S: Service<Request<ReqBody>, Response = axum::response::Response<ResBody>> + Clone,
    S::Future: Send + 'static,
    S::Error: std::fmt::Debug,
    ReqBody: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
        let path = req.uri().path().to_string();

        // Служебные эндпоинты не инструментировать
        if path == "/metrics" || path.starts_with("/health") {
            let future = self.inner.call(req);
            return Box::pin(async move { future.await });
        }

        let start = Instant::now();
        let method = req.method().to_string();

        let requests_total = self.requests_total.clone();
        let request_duration = self.request_duration.clone();

        let future = self.inner.call(req);

        Box::pin(async move {
            let response = future.await?;
            let status = response.status().as_u16().to_string();
            let duration = start.elapsed().as_secs_f64();

            let labels = HttpRequestLabels {
                method,
                path,
                status,
            };

            requests_total.get_or_create(&labels).inc();
            request_duration.get_or_create(&labels).observe(duration);

            Ok(response)
        })
    }
}
