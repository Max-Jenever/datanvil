//! Централизованный реестр метрик Prometheus с типобезопасным API.
//!
//! # Архитектурная роль
//!
//! Модуль инкапсулирует инициализацию, регистрацию и экспорт метрик приложения.
//! Он разделяет метрики на две логические группы:
//! 1. [`MetricsRegistry`] — метрики уровня HTTP-API (запросы, латентность, соединения).
//! 2. [`WorkerMetrics`] — метрики уровня фонового воркера (Kafka, PostgreSQL, агрегация).
//!
//! Оба типа используют единый нижележащий `prometheus_client::registry::Registry`,
//! что гарантирует совместимость форматов при экспорте через единый эндпоинт `/metrics`.
//!
//! # Конфигурация гистограмм
//!
//! Для точного измерения латентности используются явно заданные распределения бакетов:
//! - **HTTP-запросы**: Стандартный набор от 1 мс до 10 секунд, покрывающий типичные
//!   сценарии от быстрых health-check'ов до тяжелых запросов с агрегацией.
//! - **Операции воркера (БД, обработка батчей)**: Экспоненциальное распределение
//!   от 1 мс до ~2.048 с (`0.001 * 2^(i-1)`), оптимальное для оценки длительности
//!   пакетных операций, где вероятны как субмиллисекундные, так и заметные задержки.
//!
//! # Гарантии
//!
//! - **Явная регистрация**: Все метрики регистрируются с человекочитаемыми описаниями
//!   (help strings) на этапе инициализации, что соответствует лучшим практикам Prometheus.
//! - **Контроль кардинальности**: Использование фиксированного набора лейблов
//!   (`HttpRequestLabels`) предотвращает неконтролируемый рост cardinality метрик
//!   из-за динамических параметров (например, ID пользователей в пути).
//! - **Потокобезопасность**: Все возвращаемые структуры могут быть безопасно обернуты
//!   в `Arc` и использованы из множества асинхронных задач.

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::{counter::Counter, gauge::Gauge, histogram::Histogram};
use prometheus_client::registry::Registry;
use std::sync::Arc;

/// Контейнер метрик уровня HTTP-API.
///
/// Хранит ссылки на зарегистрированные метрики и базовый реестр Prometheus
/// для последующего экспорта.
pub struct MetricsRegistry {
    /// Базовый реестр, хранящий все зарегистрированные метрики.
    pub registry: Registry,
    /// Счетчик общих HTTP-запросов, сегментированный по методу, пути и статусу.
    pub http_requests_total: Family<HttpRequestLabels, Counter>,
    /// Гистограмма длительности HTTP-запросов, сегментированная по методу, пути и статусу.
    pub http_request_duration_seconds: Family<HttpRequestLabels, Histogram>,
    /// Индикатор текущего количества активных HTTP-соединений.
    pub active_connections: Gauge,
}

/// Набор лейблов для HTTP-метрик.
///
/// Реализует трейт `EncodeLabelSet` для автоматической сериализации в формат
/// меток Prometheus. Имена полей напрямую транслируются в имена лейблов.
///
/// # Кардинальность
/// Комбинация `method`, `path` и `status` обеспечивает низкую и предсказуемую
/// кардинальность, что критично для производительности базы данных временных рядов Prometheus.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct HttpRequestLabels {
    /// HTTP-метод запроса (например, "GET", "POST").
    pub method: String,
    /// Нормализованный путь запроса (например, "/v1/events", без динамических параметров).
    pub path: String,
    /// HTTP-статус ответа в строковом формате (например, "200", "500").
    pub status: String,
}

impl MetricsRegistry {
    /// Инициализирует и регистрирует метрики уровня HTTP-API.
    ///
    /// # Алгоритм
    /// 1. Создает новый экземпляр `Registry`.
    /// 2. Инициализирует `Family` для счетчиков и гистограмм HTTP-запросов.
    /// 3. Настраивает гистограмму длительности с фиксированными бакетами:
    ///    `[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]` секунд.
    /// 4. Регистрирует все метрики в реестре с описательными строками (help).
    pub fn new() -> Self {
        let mut registry = Registry::default();

        let http_requests_total = Family::<HttpRequestLabels, Counter>::default();
        registry.register(
            "http_requests_total",
            "Total number of HTTP requests",
            http_requests_total.clone(),
        );

        // Используем стандартные бакеты для гистограммы длительности запросов
        let http_request_duration_seconds =
            Family::<HttpRequestLabels, Histogram>::new_with_constructor(|| {
                Histogram::new(
                    vec![
                        0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
                    ]
                    .into_iter(),
                )
            });
        registry.register(
            "http_request_duration_seconds",
            "HTTP request duration in seconds",
            http_request_duration_seconds.clone(),
        );

        let active_connections = Gauge::default();
        registry.register(
            "active_connections",
            "Number of active HTTP connections",
            active_connections.clone(),
        );

        Self {
            registry,
            http_requests_total,
            http_request_duration_seconds,
            active_connections,
        }
    }

    /// Сериализует содержимое реестра в текстовый формат exposition формата Prometheus.
    ///
    /// # Возвращаемое значение
    /// Строка, содержащая все зарегистрированные метрики в формате, готовом
    /// для отдачи HTTP-сервером (content-type: `text/plain; version=0.0.4`).
    ///
    /// # Panics
    /// Паникует при критической ошибке сериализации, что указывает на внутреннее
    /// нарушение инвариантов реестра метрик.
    pub fn encode(&self) -> String {
        let mut buffer = String::new();
        prometheus_client::encoding::text::encode(&mut buffer, &self.registry)
            .expect("Failed to encode metrics");
        buffer
    }

    /// Оборачивает экземпляр реестра в `Arc` для безопасного совместного использования.
    pub fn into_arc(self) -> Arc<Self> {
        Arc::new(self)
    }
}

/// Контейнер специфичных метрик фонового воркера агрегации.
///
/// В отличие от `MetricsRegistry`, не хранит собственный `Registry`, а принимает
/// mutable-ссылку на него при инициализации для регистрации своих метрик.
pub struct WorkerMetrics {
    /// Общее количество сообщений, полученных из Kafka.
    pub kafka_messages_received_total: Counter,
    /// Общее количество ошибок десериализации сообщений Kafka.
    pub kafka_deserialize_errors_total: Counter,
    /// Общее количество событий, успешно обработанных воркером.
    pub events_processed_total: Counter,
    /// Общее количество событий, обработка которых завершилась с ошибкой.
    pub events_failed_total: Counter,
    /// Общее количество успешных операций записи в базу данных.
    pub db_writes_total: Counter,
    /// Общее количество ошибок записи в базу данных.
    pub db_write_errors_total: Counter,
    /// Гистограмма длительности операций записи в базу данных (в секундах).
    pub db_write_duration_seconds: Histogram,
    /// Общее количество закрытых окон агрегации.
    pub windows_closed_total: Counter,
    /// Текущее количество открытых (незакрытых) окон агрегации в памяти.
    pub open_windows: Gauge,
    /// Гистограмма длительности обработки одного батча событий (в секундах).
    pub processing_duration_seconds: Histogram,
}

impl WorkerMetrics {
    /// Инициализирует и регистрирует метрики уровня воркера в переданном реестре.
    ///
    /// # Алгоритм
    /// 1. Создает экземпляры метрик (Counter, Gauge, Histogram).
    /// 2. Настраивает гистограммы (`db_write_duration_seconds`, `processing_duration_seconds`)
    ///    с экспоненциальным распределением бакетов: `0.001 * 2^(i-1)` для `i` от 1 до 12.
    ///    Это дает бакеты: ~1мс, 2мс, 4мс, 8мс, 16мс, 32мс, 64мс, 128мс, 256мс, 512мс, 1с, 2с.
    /// 3. Регистрирует каждую метрику в `registry` с уникальным именем и описанием.
    ///
    /// # Аргументы
    /// - `registry`: Mutable-ссылка на глобальный реестр Prometheus для регистрации.
    pub fn new(registry: &mut Registry) -> Self {
        let kafka_messages_received_total = Counter::default();
        registry.register(
            "kafka_messages_received_total",
            "Total Kafka messages received",
            kafka_messages_received_total.clone(),
        );

        let kafka_deserialize_errors_total = Counter::default();
        registry.register(
            "kafka_deserialize_errors_total",
            "Total Kafka deserialization errors",
            kafka_deserialize_errors_total.clone(),
        );

        let events_processed_total = Counter::default();
        registry.register(
            "events_processed_total",
            "Total events processed by worker",
            events_processed_total.clone(),
        );

        let events_failed_total = Counter::default();
        registry.register(
            "events_failed_total",
            "Total events failed during processing",
            events_failed_total.clone(),
        );

        let db_writes_total = Counter::default();
        registry.register(
            "db_writes_total",
            "Total successful DB writes",
            db_writes_total.clone(),
        );

        let db_write_errors_total = Counter::default();
        registry.register(
            "db_write_errors_total",
            "Total DB write errors",
            db_write_errors_total.clone(),
        );

        let db_write_duration_seconds =
            Histogram::new((1..=12).map(|i| 0.001 * 2.0_f64.powi(i - 1)));
        registry.register(
            "db_write_duration_seconds",
            "DB write duration in seconds",
            db_write_duration_seconds.clone(),
        );

        let windows_closed_total = Counter::default();
        registry.register(
            "windows_closed_total",
            "Total aggregation windows closed",
            windows_closed_total.clone(),
        );

        let open_windows = Gauge::default();
        registry.register(
            "open_windows",
            "Current number of open aggregation windows",
            open_windows.clone(),
        );
        let processing_duration_seconds =
            Histogram::new((1..=12).map(|i| 0.001 * 2.0_f64.powi(i - 1)));
        registry.register(
            "processing_duration_seconds",
            "Batch processing duration in seconds",
            processing_duration_seconds.clone(),
        );

        Self {
            kafka_messages_received_total,
            kafka_deserialize_errors_total,
            events_processed_total,
            events_failed_total,
            db_writes_total,
            db_write_errors_total,
            db_write_duration_seconds,
            windows_closed_total,
            open_windows,
            processing_duration_seconds,
        }
    }
}

impl Default for MetricsRegistry {
    /// Возвращает новый экземпляр реестра с зарегистрированными HTTP-метриками.
    fn default() -> Self {
        Self::new()
    }
}
