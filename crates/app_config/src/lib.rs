//! # Модуль конфигурации приложения
//!
//! Отвечает за загрузку и валидацию настроек из переменных окружения.
//! Использует крейт `config` для автоматического маппинга переменных на структуры.

use serde::Deserialize;

/// Корневая структура конфигурации приложения.
///
/// Содержит настройки всех внешних систем: PostgreSQL, Redis, Kafka.
#[derive(Debug, Deserialize, Clone)]
pub struct Settings {
    pub database: DatabaseSettings,
    pub redis: RedisSettings,
    pub kafka: KafkaSettings,
}


#[derive(Debug, Deserialize, Clone)]
pub struct DatabaseSettings {
    pub url: String,
    pub max_connections: u32,
}

#[derive(Debug, Deserialize, Clone)]
pub struct RedisSettings {
    pub url: String,
    pub pool_size: usize,
}

#[derive(Debug, Deserialize, Clone)]
pub struct KafkaSettings {
    pub brokers: String,
    pub consumer_group: String,
    pub topic_events: String,
}

/// Загрузка конфигурации из переменных окружения.
///
/// # Формат переменных
///
/// Используется префикс `DATANVIL_` и разделитель `__` (двойное подчеркивание).
/// Примеры:
/// - `DATANVIL__DATABASE__URL=postgres://...`
/// - `DATANVIL__DATABASE__MAX_CONNECTIONS=10`
/// - `DATANVIL__REDIS__URL=redis://localhost:6379`
/// - `DATANVIL__KAFKA__BROKERS=localhost:9092`
///
/// # Возвращаемое значение
///
/// Возвращает [`Settings`] при успешной загрузке или [`config::ConfigError`]
/// при отсутствии обязательных переменных или ошибках парсинга.
///
/// # Пример использования
///
/// ```rust
/// let settings = get_settings().expect("Failed to load settings");
/// println!("Database URL: {}", settings.database.url);
/// ```
pub fn get_settings() -> Result<Settings, config::ConfigError> {
    let builder = config::Config::builder().add_source(
        config::Environment::default()
            .separator("__")
            .try_parsing(true),
    );

    builder.build()?.try_deserialize()
}
