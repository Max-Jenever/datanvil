//! Управление "горячими" (актуальными) агрегатами в Redis.
//!
//! # Архитектурная роль
//!
//! Модуль предоставляет механизм для инкрементального обновления и чтения
//! агрегированных метрик в реальном времени с использованием Redis в качестве
//! быстрого хранилища состояния. Это позволяет системе отдавать актуальные
//! данные через API до момента их окончательной записи (flush) в PostgreSQL
//! воркером агрегации.
//!
//! # Формат хранения
//!
//! Состояние агрегата сериализуется в формат JSON и сохраняется в Redis как
//! строковое значение. Ключ формируется по шаблону:
//! `hot:{service}:{metric}:{timestamp}`.
//!
//! # Алгоритм обновления (Read-Modify-Write)
//!
//! Метод [`RedisHotAggregates::update`] реализует классический паттерн
//! Read-Modify-Write:
//! 1. Выполняется команда `GET` для получения текущего состояния.
//! 2. Данные десериализуются в структуру [`HotAggregate`]. При ошибке
//!    десериализации или отсутствии ключа создается новый экземпляр.
//! 3. Выполняется инкрементальное обновление метрик (`count`, `sum`, `min`, `max`).
//! 4. Обновленное состояние сериализуется обратно в JSON.
//! 5. Выполняется команда `SET` с флагом `EX` (expiration) для сохранения
//!    данных и установки времени жизни ключа.
//!
//! # Алгоритм чтения
//!
//! Метод [`RedisHotAggregates::get_for`] извлекает все активные окна для
//! заданных сервиса и метрики:
//! 1. Используется команда `KEYS` с паттерном `hot:{service}:{metric}:*`
//!    для получения списка всех релевантных ключей.
//! 2. Для каждого ключа выполняется `GET` и десериализация значения.
//! 3. Временная метка извлекается парсингом соответствующей части ключа
//!    (разделение по символу `:`).
//!
//! # Ограничения и особенности реализации
//!
//! - **Атомарность**: Текущая реализация обновления не является атомарной на
//!   стороне Redis (отсутствует использование Lua-скриптов или транзакций `WATCH`/`MULTI`).
//!   При высокой конкурентности обновлений одного и того же ключа возможны
//!   состояния гонки (race conditions), приводящие к потере части обновлений.
//! - **Производительность чтения**: Использование команды `KEYS` для поиска
//!   по паттерну может блокировать однопоточный цикл событий Redis при большом
//!   количестве ключей. В высоконагруженных продакшн-средах рекомендуется
//!   замена на итеративную команду `SCAN`.
//! - **Управление памятью**: Флаг `EX` при записи гарантирует автоматическое
//!   удаление устаревших окон агрегации сервером Redis, предотвращая утечки памяти.

use chrono::{DateTime, Utc};
use redis::aio::MultiplexedConnection;
use serde::{Deserialize, Serialize};
use tracing::debug;

/// Промежуточное состояние "горячего" агрегата для хранения в Redis.
///
/// Структура оптимизирована для сериализации в JSON и инкрементального
/// обновления статистических показателей.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotAggregate {
    pub count: i64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
}

impl HotAggregate {
    /// Создает новое состояние агрегата на основе первого полученного значения.
    pub fn new(value: f64) -> Self {
        Self {
            count: 1,
            sum: value,
            min: value,
            max: value,
        }
    }

    /// Инкрементально обновляет состояние агрегата новым значением.
    ///
    /// Пересчитывает счетчик, сумму и границы (min/max) за время O(1).
    pub fn update(&mut self, value: f64) {
        self.count += 1;
        self.sum += value;
        if value < self.min {
            self.min = value;
        }
        if value > self.max {
            self.max = value;
        }
    }
}

/// Менеджер "горячих" агрегатов в Redis.
///
/// Инкапсулирует логику взаимодействия с Redis для обновления и извлечения
/// агрегированных данных в реальном времени.
pub struct RedisHotAggregates {
    conn: MultiplexedConnection,
    ttl_seconds: usize,
}

impl RedisHotAggregates {
    /// Создает новый экземпляр менеджера горячих агрегатов.
    ///
    /// # Аргументы
    /// - `conn`: Инициализированное мультиплексированное соединение с Redis.
    /// - `ttl_seconds`: Время жизни записи в секундах. Должно превышать
    ///   размер окна агрегации с запасом на возможные задержки обработки.
    pub fn new(conn: MultiplexedConnection, ttl_seconds: usize) -> Self {
        Self { conn, ttl_seconds }
    }

    /// Инкрементально обновляет агрегат для заданных сервиса, метрики и окна времени.
    ///
    /// Реализует паттерн Read-Modify-Write: считывает текущее значение,
    /// обновляет его и записывает обратно с установленным TTL.
    ///
    /// # Аргументы
    /// - `service`: Идентификатор сервиса.
    /// - `metric`: Имя метрики.
    /// - `window_start`: Временная метка начала окна агрегации.
    /// - `value`: Новое значение для добавления в агрегат.
    ///
    /// # Ошибки
    /// Возвращает [`redis::RedisError`] при сетевых сбоях, таймаутах или
    /// критических ошибках сериализации/десериализации.
    pub async fn update(
        &mut self,
        service: &str,
        metric: &str,
        window_start: DateTime<Utc>,
        value: f64,
    ) -> Result<(), redis::RedisError> {
        let key = format!("hot:{}:{}:{}", service, metric, window_start.timestamp());

        let current: Option<String> = redis::cmd("GET")
            .arg(&key)
            .query_async(&mut self.conn)
            .await?;

        // При отсутствии данных или ошибке парсинга начинаем агрегацию заново
        let mut agg = if let Some(json) = current {
            serde_json::from_str::<HotAggregate>(&json).unwrap_or_else(|_| HotAggregate::new(value))
        } else {
            HotAggregate::new(value)
        };

        agg.update(value);

        let new_json = serde_json::to_string(&agg).map_err(|e| {
            redis::RedisError::from((
                redis::ErrorKind::IoError,
                "Serialization failed",
                e.to_string(),
            ))
        })?;

        // Явная типизация ::<()> для подавления предупреждения компилятора
        redis::cmd("SET")
            .arg(&key)
            .arg(&new_json)
            .arg("EX")
            .arg(self.ttl_seconds)
            .query_async::<()>(&mut self.conn)
            .await?;

        debug!(key = %key, count = agg.count, "Hot aggregate updated in Redis");
        Ok(())
    }

    /// Извлекает все активные окна агрегации для заданных сервиса и метрики.
    ///
    /// # Аргументы
    /// - `service`: Идентификатор сервиса для фильтрации.
    /// - `metric`: Имя метрики для фильтрации.
    ///
    /// # Возвращаемое значение
    /// Вектор кортежей `(DateTime<Utc>, HotAggregate)`, содержащий временную
    /// метку окна и его агрегированное состояние.
    ///
    /// # Ошибки
    /// Возвращает [`redis::RedisError`] при сбоях выполнения команд `KEYS` или `GET`.
    ///
    /// # Примечание
    /// Метод использует команду `KEYS`, выполнение которой может быть
    /// ресурсоемким при большом объеме данных в Redis.
    pub async fn get_for(
        &mut self,
        service: &str,
        metric: &str,
    ) -> Result<Vec<(DateTime<Utc>, HotAggregate)>, redis::RedisError> {
        let pattern = format!("hot:{}:{}:*", service, metric);
        let keys: Vec<String> = redis::cmd("KEYS")
            .arg(&pattern)
            .query_async(&mut self.conn)
            .await?;

        let mut result = Vec::new();
        for key in keys {
            let json: Option<String> = redis::cmd("GET")
                .arg(&key)
                .query_async(&mut self.conn)
                .await?;

            if let Some(j) = json {
                if let Ok(agg) = serde_json::from_str::<HotAggregate>(&j) {
                    let parts: Vec<&str> = key.split(':').collect();
                    if parts.len() >= 4 {
                        if let Ok(ts) = parts[3].parse::<i64>() {
                            if let Some(dt) = DateTime::from_timestamp(ts, 0) {
                                result.push((dt, agg));
                            }
                        }
                    }
                }
            }
        }

        Ok(result)
    }
}
