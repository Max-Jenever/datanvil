//! Tower-middleware для автоматического сбора метрик HTTP-запросов.
//!
//! # Архитектурная роль
//!
//! Модуль реализует паттерн Tower Middleware для фреймворка Axum, обеспечивая
//! прозрачное и автоматизированное инструментирование входящих HTTP-запросов.
//! Он перехватывает запросы на уровне маршрутизации, измеряет время их обработки
//! и агрегирует результаты в реестр метрик Prometheus, не требуя модификации
//! кода бизнес-логики обработчиков.
//!
//! # Алгоритм обработки запроса
//!
//! 1. **Перехват**: Middleware получает объект `Request<ReqBody>`.
//! 2. **Фильтрация**: Извлекается URI-путь. Если путь равен `/metrics` или
//!    начинается с `/health`, запрос немедленно передается внутреннему сервису
//!    без инструментирования. Это предотвращает искусственный рост метрик за
//!    счет трафика систем мониторинга (scraping) и оркестраторов (liveness/readiness probes).
//! 3. **Замер времени**: Фиксируется время начала обработки (`Instant::now`).
//! 4. **Делегирование**: Запрос передается внутреннему сервису (`self.inner.call(req)`).
//! 5. **Пост-обработка**: После завершения `Future` внутреннего сервиса:
//!    - Извлекается HTTP-статус ответа (`status.as_u16()`).
//!    - Вычисляется общая длительность обработки.
//!    - Формируются метки (`HttpRequestLabels`): метод, путь, статус.
//!    - Инкрементируется счетчик `requests_total` для данных меток.
//!    - Наблюдается длительность в гистограмме `request_duration` для данных меток.
//! 6. **Возврат**: Оригинальный ответ возвращается клиенту.
//!
//! # Гарантии и особенности
//!
//! - **Асинхронная корректность**: Замер времени выполняется в асинхронном блоке
//!   `async move` после `.await` вызова внутреннего сервиса, что гарантирует
//!   измерение реальной длительности обработки, включая время ожидания I/O.
//! - **Потокобезопасность**: Структуры `HttpMetricsLayer` и `HttpMetricsMiddleware`
//!   реализуют трейт `Clone`, что является обязательным требованием Tower для
//!   безопасного использования middleware в многопоточной среде Axum.
//! - **Изоляция ошибок**: Middleware не перехватывает и не модифицирует ошибки
//!   (`S::Error`), делегируя их обработку вышестоящим слоям или фреймворку.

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

/// Tower-слой (Layer) для внедрения HTTP-метрик в стек сервисов.
///
/// Хранит ссылки на семейства метрик (Counter и Histogram), которые будут
/// клонированы и переданы каждому экземпляру создаваемого middleware.
#[derive(Clone)]
pub struct HttpMetricsLayer {
    /// Счетчик общего количества HTTP-запросов, сгруппированный по меткам.
    requests_total: Family<HttpRequestLabels, Counter>,
    /// Гистограмма длительности обработки HTTP-запросов, сгруппированная по меткам.
    request_duration: Family<HttpRequestLabels, Histogram>,
}

impl HttpMetricsLayer {
    /// Создает новый экземпляр слоя метрик.
    ///
    /// # Аргументы
    /// - `requests_total`: Семейство счетчиков из глобального реестра.
    /// - `request_duration`: Семейство гистограмм из глобального реестра.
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

    /// Внедряет middleware, оборачивая переданный внутренний сервис (`inner`).
    fn layer(&self, inner: S) -> Self::Service {
        HttpMetricsMiddleware {
            inner,
            requests_total: self.requests_total.clone(),
            request_duration: self.request_duration.clone(),
        }
    }
}

/// Собственно middleware, реализующий трейт `Service` из крейта `tower_service`.
///
/// Перехватывает запросы, измеряет время их обработки и обновляет метрики
/// перед возвратом ответа.
#[derive(Clone)]
pub struct HttpMetricsMiddleware<S> {
    /// Внутренний сервис, к которому делегируется обработка запроса.
    inner: S,
    /// Счетчик запросов (клонированная ссылка из Layer).
    requests_total: Family<HttpRequestLabels, Counter>,
    /// Гистограмма длительности (клонированная ссылка из Layer).
    request_duration: Family<HttpRequestLabels, Histogram>,
}

// Реализация трейта Service для обработки HTTP-запросов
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

    /// Проверяет готовность внутреннего сервиса к приему нового запроса.
    /// Делегирует вызов внутреннему сервису без добавления собственной логики.
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    /// Обрабатывает входящий запрос, измеряя время выполнения и обновляя метрики.
    ///
    /// Возвращает `Future`, который асинхронно ожидает завершения работы
    /// внутреннего сервиса и выполняет пост-обработку для записи метрик.
    fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
        let path = req.uri().path().to_string();

        // Служебные эндпоинты исключаются из инструментирования во избежание
        // искажения метрик трафиком систем мониторинга.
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

            // Получение или создание экземпляра метрики для конкретных лейблов
            // и обновление ее значения.
            requests_total.get_or_create(&labels).inc();
            request_duration.get_or_create(&labels).observe(duration);

            Ok(response)
        })
    }
}
