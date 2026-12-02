pub mod batch_writer;
pub mod event_repository;
pub mod health;
pub mod kafka_producer;
pub mod redis_dedup;
pub mod redis_hot_aggregates;
pub mod app_metrics;

use app_config::Settings;
use rdkafka::ClientConfig;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use anyhow::Context;

pub struct AppState {
    pub db_pool: sqlx::PgPool,
    pub redis_client: redis::Client,
    pub kafka_producer: Arc<rdkafka::producer::FutureProducer>,
}

impl AppState {
    pub async fn new(settings: &Settings) -> Result<Self, anyhow::Error> {
        // 1. PostgreSQL
        let db_pool = PgPoolOptions::new()
            .max_connections(settings.database.max_connections)
            .connect(&settings.database.url)
            .await
            .context("failed to establish connection pool to PostgreSQL")?;
        sqlx::query("SELECT 1")
            .execute(&db_pool)
            .await
            .context("PostgreSQL health check failed (SELECT 1 query)")?;

        // 2. Redis
        let redis_client = redis::Client::open(settings.redis.url.as_str())
            .context("Failed to initialize Redis client (invalid URL or configuration)")?;
        let mut conn = redis_client
            .get_multiplexed_async_connection()
            .await
            .context("Failed to establish multiplexed async connection to Redis")?;
        let _: String = redis::cmd("PING")
            .query_async(&mut conn)
            .await
            .context("Redis health check failed (PING command)")?;

        // 3. Kafka
        let kafka_producer: rdkafka::producer::FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &settings.kafka.brokers)
            .set("message.timeout.ms", "5000")
            .create()
            .context("Failed to create Kafka FutureProducer (check brokers config)")?;

        Ok(Self {
            db_pool,
            redis_client,
            kafka_producer: Arc::new(kafka_producer),
        })
    }
}
