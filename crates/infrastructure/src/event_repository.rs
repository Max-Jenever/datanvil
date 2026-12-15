//! Конкретная реализация контракта репозитория событий для PostgreSQL.
//!
//! # Архитектурная роль
//!
//! Модуль предоставляет физическую реализацию трейта [`application::event_repository::EventRepository`],
//! используя библиотеку `sqlx` для взаимодействия с базой данных PostgreSQL.
//! Он выступает в качестве адаптера, преобразующего абстрактные доменные операции
//! в конкретные SQL-запросы к таблицам `events_raw` и `aggregates`.
//!
//! # Особенности реализации
//!
//! - **Compile-time валидация**: Методы чтения (`get_latest_events`) используют макрос `sqlx::query_as!`,
//!   обеспечивающий проверку соответствия типов Rust и схемы базы данных на этапе компиляции.
//! - **Runtime маппинг**: Метод `get_aggregates` использует динамический запрос `sqlx::query` с ручным
//!   извлечением полей через трейт `sqlx::Row`, что обеспечивает гибкость при работе со сложными структурами.
//! - **Последовательная обработка записи**: Метод `insert_events` выполняет итеративную вставку событий.
//!   Каждое событие обрабатывается отдельным SQL-запросом в рамках вызова метода.
//! - **Унификация ошибок**: Все нативные ошибки `sqlx::Error` перехватываются и преобразуются в
//!   доменный тип [`application::event_repository::EventRepositoryError::Database`] с сохранением
//!   текстового описания причины сбоя.

use application::event_repository::{EventRepository, EventRepositoryError};
use async_trait::async_trait;
use contracts::{AggregateRecord, EventDto};
use sqlx::PgPool;
use sqlx::Row;

/// Реализация репозитория событий на базе PostgreSQL.
///
/// Инкапсулирует пул соединений `sqlx::PgPool` и реализует методы
/// для сохранения сырых событий и извлечения исторических данных.
pub struct PostgresEventRepository {
    pool: PgPool,
}

impl PostgresEventRepository {
    /// Создает новый экземпляр репозитория.
    ///
    /// # Аргументы
    /// - `pool`: Инициализированный пул соединений `sqlx::PgPool`.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl EventRepository for PostgresEventRepository {
    /// Выполняет последовательную вставку сырых событий в таблицу `events_raw`.
    ///
    /// # Алгоритм
    /// Итерирует по переданному срезу `events` и выполняет отдельный `INSERT`-запрос
    /// для каждого элемента.
    ///
    /// *Примечание*: Данная реализация не использует механизмы пакетной вставки
    /// (bulk insert / `UNNEST`), что может влиять на производительность при обработке
    /// больших массивов данных.
    ///
    /// # Ошибки
    /// Возвращает [`EventRepositoryError::Database`] при нарушении ограничений целостности,
    /// недоступности базы данных или ошибках сетевого соединения.
    async fn insert_events(&self, events: &[EventDto]) -> Result<(), EventRepositoryError> {
        for event in events {
            sqlx::query!(
                r#"
                INSERT INTO events_raw (id, timestamp, service, metric, value, payload)
                VALUES ($1, $2, $3, $4, $5, $6)
                "#,
                event.id,
                event.timestamp,
                event.service,
                event.metric,
                event.value,
                event.payload
            )
            .execute(&self.pool)
            .await
            .map_err(|e| EventRepositoryError::Database(e.to_string()))?;
        }
        Ok(())
    }

    /// Извлекает последние N событий из таблицы `events_raw`.
    ///
    /// # Алгоритм
    /// Выполняет запрос с сортировкой по убыванию временной метки (`ORDER BY timestamp DESC`)
    /// и ограничением выборки (`LIMIT`). Использует макрос `sqlx::query_as!` для гарантированного
    /// соответствия возвращаемых полей структуре `EventDto` на этапе компиляции.
    ///
    /// # Аргументы
    /// - `limit`: Максимальное количество возвращаемых записей.
    ///
    /// # Ошибки
    /// Возвращает [`EventRepositoryError::Database`] при сбоях выполнения запроса.
    async fn get_latest_events(&self, limit: i64) -> Result<Vec<EventDto>, EventRepositoryError> {
        let rows = sqlx::query_as!(
            EventDto,
            r#"
            SELECT id, timestamp, service, metric, value, payload
            FROM events_raw
            ORDER BY timestamp DESC
            LIMIT $1
            "#,
            limit
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|e| EventRepositoryError::Database(e.to_string()))?;

        Ok(rows)
    }

    /// Извлекает исторические агрегаты для указанной пары сервис-метрика.
    ///
    /// # Алгоритм
    /// Выполняет запрос к таблице `aggregates` с фильтрацией по `service` и `metric`,
    /// сортируя результат по убыванию начала окна (`window_start DESC`).
    /// В отличие от `get_latest_events`, использует runtime-проверку запроса и ручное
    /// сопоставление полей через метод `.get()` трейта `sqlx::Row`.
    ///
    /// # Аргументы
    /// - `service`: Идентификатор сервиса для фильтрации.
    /// - `metric`: Имя метрики для фильтрации.
    ///
    /// # Ошибки
    /// Возвращает [`EventRepositoryError::Database`] при сбоях выполнения запроса
    /// или несоответствии типов данных при маппинге.
    async fn get_aggregates(
        &self,
        service: &str,
        metric: &str,
    ) -> Result<Vec<AggregateRecord>, EventRepositoryError> {
        let rows = sqlx::query(
            "SELECT window_start, service, metric, count, sum, min, max, p99 
             FROM aggregates 
             WHERE service = $1 AND metric = $2 
             ORDER BY window_start DESC",
        )
        .bind(service)
        .bind(metric)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| EventRepositoryError::Database(e.to_string()))?;

        let result = rows
            .into_iter()
            .map(|row| AggregateRecord {
                window_start: row.get("window_start"),
                service: row.get("service"),
                metric: row.get("metric"),
                count: row.get("count"),
                sum: row.get("sum"),
                min: row.get("min"),
                max: row.get("max"),
                p99: row.get("p99"),
            })
            .collect();

        Ok(result)
    }
}
