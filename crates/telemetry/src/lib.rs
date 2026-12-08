use metrics_exporter_prometheus::PrometheusBuilder;
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

pub fn init() {
    // Инициализация логирования
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,sqlx=warn,rdkafka=warn"));

    tracing_subscriber::registry()
        .with(env_filter)
        .with(
            fmt::layer()
                .json()
                .with_target(true)
                .with_thread_ids(true)
                .with_thread_names(true)
                .with_file(true)
                .with_line_number(true),
        )
        .init();

    // Инициализация экспортера метрик Prometheus
    // По умолчанию слушает на 0.0.0.0:9000/metrics
    let builder = PrometheusBuilder::new();
    if let Err(e) = builder.install() {
        eprintln!("Failed to install Prometheus exporter: {}", e);
    }
}
