//! Контракты для проверки доступности внешних зависимостей.
//!
//! # Назначение
//!
//! Модуль определяет стандартизированный интерфейс для health-check компонентов
//! системы (PostgreSQL, Redis, Kafka). Реализации этих контрактов находятся в
//! слое `infrastructure` и используются HTTP-обработчиками для отдачи статусов
//! на эндпоинтах `/health/*`.
//!
//! # Архитектурные принципы
//!
//! - **Унификация ответов**: Все health-checkеры возвращают единый тип [`HealthStatus`],
//!   что позволяет HTTP-слою не зависеть от специфики каждой внешней системы.
//! - **Детализация статуса**: [`HealthStatus`] содержит не только бинарный статус
//!   (`Up`/`Down`), но и информацию о латентности и тексте ошибки, что критично
//!   для диагностики сбоев.
//! - **Таймауты**: Модуль определяет константу [`HEALTH_CHECK_TIMEOUT`] (3 секунды),
//!   которую реализации должны использовать для ограничения времени выполнения проверок.
//!
//! # Структура
//!
//! - [`HealthStatus`] — стандартизированный ответ health-check.
//! - [`Status`] — перечисление состояний (`Up`, `Down`).
//! - [`PostgresHealthChecker`], [`RedisHealthChecker`], [`KafkaHealthChecker`] —
//!   traits для проверки доступности конкретных зависимостей.
//! - [`HealthError`] — типизированные ошибки health-check.
//!
//! # Гарантии реализаций
//!
//! Конкретные реализации должны обеспечивать:
//! - **Неблокирующее выполнение**: Все проверки выполняются асинхронно.
//! - **Ограничение по времени**: Проверки не должны выполняться дольше
//!   [`HEALTH_CHECK_TIMEOUT`], чтобы не блокировать HTTP-обработчики.
//! - **Изоляцию сбоев**: Ошибка в одной проверке не должна влиять на другие.

use async_trait::async_trait;
use serde::Serialize;
use std::time::Duration;

/// Стандартизированный ответ health-check.
///
/// Содержит информацию о состоянии компонента, времени отклика и тексте ошибки
/// (если компонент недоступен). Сериализуется в JSON для отдачи через HTTP.
///
/// # Поля
/// - `status`: Бинарный статус (`Up` или `Down`).
/// - `latency_ms`: Время выполнения проверки в миллисекундах.
/// - `error`: Текст ошибки (присутствует только при `status == Down`).
#[derive(Debug, Clone, Serialize)]
pub struct HealthStatus {
    pub status: Status,
    pub latency_ms: u64,
    /// Текст ошибки (присутствует только при `status == Down`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Перечисление состояний компонента.
///
/// Сериализуется в нижнем регистре (`"up"`, `"down"`) для совместимости
/// с Kubernetes probes и другими системами оркестрации.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Up,
    Down,
}

/// Контракт для проверки доступности PostgreSQL.
///
/// Реализации должны выполнять легковесный запрос к БД (например, `SELECT 1`)
/// и возвращать [`HealthStatus`] с информацией о латентности.
///
/// # Требования
/// - Проверка не должна выполняться дольше [`HEALTH_CHECK_TIMEOUT`].
/// - При недоступности БД возвращается `status: Down` с текстом ошибки.
#[async_trait]
pub trait PostgresHealthChecker: Send + Sync {
    async fn check(&self) -> HealthStatus;
}

/// Контракт для проверки доступности Redis.
///
/// Реализации должны выполнять легковесную команду (например, `PING`) и возвращать
/// [`HealthStatus`] с информацией о латентности.
///
/// # Требования
/// - Проверка не должна выполняться дольше [`HEALTH_CHECK_TIMEOUT`].
/// - При недоступности Redis возвращается `status: Down` с текстом ошибки.
#[async_trait]
pub trait RedisHealthChecker: Send + Sync {
    async fn check(&self) -> HealthStatus;
}

#[async_trait]
pub trait KafkaHealthChecker: Send + Sync {
    async fn check(&self) -> HealthStatus;
}

#[derive(Debug, thiserror::Error)]
pub enum HealthError {
    #[error("service unavailable")]
    Unavailable,
}

pub const HEALTH_CHECK_TIMEOUT: Duration = Duration::from_secs(3);
