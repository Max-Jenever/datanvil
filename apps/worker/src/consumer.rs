//! Модуль низкоуровневого взаимодействия с Apache Kafka.
//!
//! Инкапсулирует логику потребления сообщений из Kafka, десериализации событий
//! и управления смещениями (offsets). Обеспечает ручное управление коммитом
//! для реализации семантики **at-least-once** доставки.
//!
//! # Архитектура и конфигурация
//!
//! Модуль использует библиотеку `rdkafka` (Rust-обертку над librdkafka) для
//! асинхронного потребления сообщений. Ключевые параметры конфигурации:
//!
//! - **`enable.auto.commit = false`**: Отключает автоматический коммит смещений.
//!   Коммит выполняется явно только после успешной обработки батча и записи
//!   агрегатов в базу данных. Это предотвращает потерю данных при сбоях.
//! - **`auto.offset.reset = earliest`**: При первом запуске новой consumer group
//!   или при отсутствии сохраненных смещений чтение начинается с самого начала
//!   топика, что гарантирует обработку всех исторических данных.
//! - **`fetch.min.bytes = 1024`** и **`fetch.wait.max.ms = 500`**: Оптимизация
//!   батчинга на стороне брокера. Брокер ожидает накопления минимум 1024 байт
//!   или истечения 500 мс перед отправкой ответа, что снижает нагрузку на сеть
//!   и улучшает пропускную способность.
//!
//! # Алгоритм работы
//!
//! 1. **Чтение батча** ([`KafkaConsumer::poll_batch`]):
//!    - Потребитель читает сообщения из Kafka до достижения лимита `max_messages`
//!      или истечения таймаута `timeout`.
//!    - Каждое сообщение десериализуется из JSON в структуру [`EventDto`].
//!    - При ошибках десериализации сообщение логируется и пропускается (dead letter
//!      handling), чтобы не блокировать обработку всего батча.
//!    - Для каждого успешно прочитанного сообщения в `TopicPartitionList` (TPL)
//!      записывается следующий ожидаемый оффсет (`offset + 1`) для соответствующей
//!      партиции.
//!
//! 2. **Коммит смещений** ([`KafkaConsumer::commit`]):
//!    - После успешной обработки батча (агрегация + запись в БД) вызывается метод
//!      `commit`, который выполняет **синхронный** коммит смещений в Kafka.
//!    - Синхронный режим (`CommitMode::Sync`) гарантирует, что смещения зафиксированы
//!      на брокере до возврата управления вызывающему коду.
//!    - При сбое коммита смещения не обновляются, и при следующем запуске потребителя
//!      сообщения будут доставлены повторно (at-least-once).
//!
//! # Гарантии
//!
//! - **At-least-once семантика**: Смещения коммитятся только после гарантированной
//!   записи агрегатов в БД. При любом сбое между чтением и коммитом сообщения будут
//!   повторно доставлены.
//! - **Устойчивость к битым сообщениям**: Ошибки десериализации не прерывают поток
//!   обработки. Битые сообщения логируются и пропускаются, что предотвращает
//!   бесконечные циклы повторной доставки (poison pill problem).
//! - **Контроль над партициями**: `TopicPartitionList` позволяет точно контролировать,
//!   какие смещения коммитятся для каждой партиции, что критично при работе с
//!   многопартиционными топиками.

use contracts::EventDto;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::{ClientConfig, TopicPartitionList};
use std::time::Duration;
use tracing::{debug, error, info};

/// Потребитель Kafka с ручным управлением смещениями.
///
/// Инкапсулирует низкоуровневый `StreamConsumer` и предоставляет высокоуровневый
/// интерфейс для чтения батчей сообщений и явного коммита смещений.
pub struct KafkaConsumer {
    /// Низкоуровневый асинхронный потребитель из библиотеки `rdkafka`.
    consumer: StreamConsumer,
    /// Имя топика, на который подписан потребитель.
    topic: String,
}

impl KafkaConsumer {
    /// Создает и настраивает новый экземпляр потребителя Kafka.
    ///
    /// # Аргументы
    /// - `brokers`: Список брокеров Kafka (через запятую), например, `"localhost:9092"`.
    /// - `topic`: Имя топика для подписки.
    /// - `group_id`: Идентификатор consumer group. Все потребители с одинаковым `group_id`
    ///   разделяют нагрузку по партициям топика.
    ///
    /// # Конфигурация
    /// Метод устанавливает следующие параметры:
    /// - `enable.auto.commit = false` — ручной коммит.
    /// - `auto.offset.reset = earliest` — чтение с начала при отсутствии смещений.
    /// - `fetch.min.bytes = 1024` — минимальный размер батча для оптимизации.
    /// - `fetch.wait.max.ms = 500` — максимальное время ожидания батча.
    ///
    /// # Panics
    /// Паникует при невозможности создать consumer или подписаться на топик
    /// (например, при недоступности брокеров).
    pub fn new(brokers: &str, topic: &str, group_id: &str) -> Self {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", group_id)
            // Ручной коммит — ключевое требование этапа
            .set("enable.auto.commit", "false")
            // Начинаем с earliest при первом запуске новой группы
            .set("auto.offset.reset", "earliest")
            // Небольшая задержка для формирования батчей на стороне брокера
            .set("fetch.min.bytes", "1024")
            .set("fetch.wait.max.ms", "500")
            .create()
            .expect("Failed to create Kafka consumer");

        consumer
            .subscribe(&[topic])
            .expect("Failed to subscribe to topic");

        info!(topic = topic, group = group_id, "Kafka consumer subscribed");

        Self {
            consumer,
            topic: topic.to_string(),
        }
    }

    /// Читает батч сообщений из Kafka.
    ///
    /// Выполняет чтение до `max_messages` сообщений или до истечения `timeout`,
    /// в зависимости от того, что произойдет раньше. Каждое сообщение десериализуется
    /// из JSON в [`EventDto`].
    ///
    /// # Аргументы
    /// - `max_messages`: Максимальное количество сообщений в батче.
    /// - `timeout`: Максимальное время ожидания сообщений.
    ///
    /// # Возвращаемое значение
    /// Кортеж `(Vec<EventDto>, TopicPartitionList)`:
    /// - `Vec<EventDto>`: Вектор успешно десериализованных событий.
    /// - `TopicPartitionList`: Список партиций и следующих ожидаемых оффсетов
    ///   для последующего коммита. Содержит только те партиции, из которых
    ///   были прочитаны сообщения.
    ///
    /// # Обработка ошибок
    /// - **Ошибки десериализации**: Сообщение логируется и пропускается. Батч
    ///   продолжается со следующим сообщением.
    /// - **Ошибки чтения**: Логируются и прерывают текущий батч (возвращается
    ///   то, что успело быть прочитано).
    /// - **Таймаут**: Возвращается накопленный батч (может быть пустым).
    pub async fn poll_batch(
        &self,
        max_messages: usize,
        timeout: Duration,
    ) -> (Vec<EventDto>, TopicPartitionList) {
        use futures::StreamExt;

        let mut stream = self.consumer.stream();
        let mut events = Vec::with_capacity(max_messages);
        let mut tpl = TopicPartitionList::new();

        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            if events.len() >= max_messages {
                break;
            }

            let remaining = deadline.duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }

            match tokio::time::timeout(remaining, stream.next()).await {
                Ok(Some(Ok(msg))) => {
                    let payload = msg.payload_view::<str>();
                    match payload {
                        Some(Ok(s)) => match serde_json::from_str::<EventDto>(s) {
                            Ok(event) => events.push(event),
                            Err(e) => {
                                error!(error = %e, "Failed to deserialize event, skipping");
                                // metrics.kafka_deserialize_errors_total.inc();  // раскомментируй, если передашь metrics
                            }
                        },
                        Some(Err(e)) => {
                            error!(error = %e, "Failed to read message payload");
                        }
                        None => {
                            error!("Message has no payload");
                        }
                    }

                    // Отмечаем последний обработанный оффсет на партицию.
                    // rdkafka::Offset::Offset принимает i64 (следующий ожидаемый оффсет)
                    tpl.add_partition_offset(
                        &self.topic,
                        msg.partition(),
                        rdkafka::Offset::Offset(msg.offset() + 1),
                    )
                    .expect("Failed to add partition offset to TPL");
                }
                Ok(Some(Err(e))) => {
                    error!(error = %e, "Kafka stream error");
                    break;
                }
                Ok(None) => {
                    debug!("Stream ended");
                    break;
                }
                Err(_) => {
                    // Таймаут — возвращаем то, что успели накопить
                    break;
                }
            }
        }

        (events, tpl)
    }

    /// Выполняет синхронный коммит смещений в Kafka.
    ///
    /// Фиксирует оффсеты, указанные в `TopicPartitionList`, на брокере Kafka.
    /// Использует синхронный режим (`CommitMode::Sync`), что гарантирует, что
    /// смещения зафиксированы до возврата управления вызывающему коду.
    ///
    /// # Аргументы
    /// - `tpl`: Список партиций и оффсетов для коммита. Обычно формируется
    ///   методом [`Self::poll_batch`].
    ///
    /// # Ошибки
    /// Возвращает [`rdkafka::error::KafkaError`] в случае недоступности брокеров,
    /// сетевых сбоев или ошибок валидации на стороне Kafka.
    pub async fn commit(&self, tpl: &TopicPartitionList) -> Result<(), rdkafka::error::KafkaError> {
        self.consumer
            .commit(tpl, rdkafka::consumer::CommitMode::Sync)?;
        debug!("Offsets committed");
        Ok(())
    }
}
