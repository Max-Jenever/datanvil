//! Модуль инкрементальной агрегации событий в памяти.
//!
//! Реализует логику накопления и агрегации потоковых данных с использованием
//! непересекающихся окон фиксированного размера (tumbling windows).
//! Предназначен для использования в рамках одной асинхронной задачи (не является `Send`/`Sync`),
//! что исключает необходимость в блокировках (mutex) и обеспечивает высокую производительность.
//!
//! # Архитектура и назначение
//!
//! Модуль выступает в качестве буфера состояния между потоковым потребителем (Kafka)
//! и персистентным хранилищем (PostgreSQL). Он преобразует поток дискретных событий
//! (`EventDto`) в агрегированные метрики (`AggregateState`), группируя их по
//! уникальному ключу (`AggregateKey`), состоящему из идентификатора сервиса,
//! имени метрики и выровненной временной метки начала окна.
//!
//! # Алгоритм агрегации
//!
//! 1. **Выравнивание времени**: При поступлении события его временная метка
//!    приводится к началу текущего окна с помощью целочисленного деления
//!    (`window_start_of`). Например, при размере окна 60 секунд событие с
//!    таймстампом `14:30:45` будет отнесено к окну, начинающемуся в `14:30:00`.
//! 2. **Инкрементальное обновление**: Состояние окна обновляется за время O(1)
//!    (амортизированное) при каждом вызове [`Aggregator::ingest`]. Поддерживаются
//!    метрики: `count` (количество), `sum` (сумма), `min` (минимум), `max` (максимум).
//! 3. **Закрытие окон**: Метод [`Aggregator::close_windows`] итерирует по всем
//!    открытым окнам и извлекает те, время окончания которых (`window_start + window_size`)
//!    меньше или равно переданному аргументу `now`. Извлеченные окна удаляются из памяти
//!    и возвращаются для последующей записи в БД.
//!
//! # Гарантии и особенности
//!
//! - **Детерминизм**: Выравнивание временных меток строго детерминировано и не зависит
//!   от порядка поступления событий внутри одного окна.
//! - **Управление памятью**: Объем потребляемой памяти прямо пропорционален количеству
//!   уникальных комбинаций `(service, metric)` в пределах активного окна. Закрытые окна
//!   немедленно удаляются из `HashMap`, предотвращая утечки памяти (memory leaks).
//! - **Отсутствие вычисления перцентилей в памяти**: Поле `p99` в структуре БД зарезервировано,
//!   но текущая реализация `AggregateState` не хранит сырые значения для точного расчета
//!   перцентилей в памяти (требует отдельного механизма, например, t-digest, если потребуется).

use chrono::{DateTime, Duration, Utc};
use contracts::EventDto;
use std::collections::HashMap;

/// Уникальный ключ агрегации для идентификации окна в памяти.
///
/// Соответствует составному первичному ключу (composite primary key)
/// в таблице `aggregates` базы данных PostgreSQL.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AggregateKey {
    /// Идентификатор сервиса-источника события.
    pub service: String,
    /// Имя агрегируемой метрики.
    pub metric: String,
    /// Выровненная временная метка начала окна (tumbling window start).
    pub window_start: DateTime<Utc>,
}

/// Промежуточное состояние агрегата в памяти.
///
/// Хранит инкрементально обновляемые статистические показатели
/// для конкретного ключа агрегации в пределах одного окна.
#[derive(Debug, Clone)]
pub struct AggregateState {
    /// Количество событий в окне.
    pub count: i64,
    /// Сумма всех значений метрики.
    pub sum: f64,
    /// Минимальное зафиксированное значение.
    pub min: f64,
    /// Максимальное зафиксированное значение.
    pub max: f64,
}

impl AggregateState {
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
    /// Выполняет обновление счетчика, суммы и границ (min/max) за время O(1).
    pub fn add(&mut self, value: f64) {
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

/// Агрегатор событий с tumbling-окнами фиксированного размера.
///
/// Управляет коллекцией открытых окон в памяти и предоставляет методы
/// для добавления событий и извлечения завершенных окон.
pub struct Aggregator {
    /// Длительность одного окна агрегации.
    window_size: Duration,
    /// Хранилище активных (незакрытых) окон.
    /// Ключ: [`AggregateKey`], Значение: [`AggregateState`].
    open_windows: HashMap<AggregateKey, AggregateState>,
}

impl Aggregator {
    /// Создает новый экземпляр агрегатора.
    ///
    /// # Аргументы
    /// - `window_size_seconds`: Размер окна агрегации в секундах (например, 10, 60, 300).
    pub fn new(window_size_seconds: i64) -> Self {
        Self {
            window_size: Duration::seconds(window_size_seconds),
            open_windows: HashMap::new(),
        }
    }

    /// Вычисляет начало tumbling-окна для заданной временной метки.
    ///
    /// Использует целочисленное деление с учетом знака (`rem_euclid`) для
    /// корректного выравнивания timestamp до кратного `window_size` значения.
    fn window_start_of(&self, ts: DateTime<Utc>) -> DateTime<Utc> {
        let secs = ts.timestamp();
        let window_secs = self.window_size.num_seconds();
        let aligned = secs - secs.rem_euclid(window_secs);
        DateTime::from_timestamp(aligned, 0).unwrap_or(ts)
    }

    /// Инкрементально добавляет событие в соответствующее окно агрегации.
    ///
    /// Если окно для данного ключа еще не существует, оно создается
    /// с начальным состоянием на основе значения события.
    pub fn ingest(&mut self, event: &EventDto) {
        let key = AggregateKey {
            service: event.service.clone(),
            metric: event.metric.clone(),
            window_start: self.window_start_of(event.timestamp),
        };
        self.open_windows
            .entry(key)
            .and_modify(|agg| agg.add(event.value))
            .or_insert_with(|| AggregateState::new(event.value));
    }

    /// Закрывает и извлекает все окна, время окончания которых `<= now`.
    ///
    /// # Возвращаемое значение
    /// Вектор кортежей `(AggregateKey, AggregateState)`, готовых для
    /// персистентной записи в базу данных. Извлеченные окна удаляются из памяти.
    pub fn close_windows(&mut self, now: DateTime<Utc>) -> Vec<(AggregateKey, AggregateState)> {
        let mut closed = Vec::new();
        let mut to_remove = Vec::new();

        // Этап 1: Идентификация ключей закрытых окон
        for key in self.open_windows.keys() {
            let window_end = key.window_start + self.window_size;
            if window_end <= now {
                to_remove.push(key.clone());
            }
        }

        // Этап 2: Извлечение состояний и удаление из HashMap
        for key in to_remove {
            if let Some(state) = self.open_windows.remove(&key) {
                closed.push((key, state));
            }
        }

        closed
    }

    /// Возвращает текущее количество открытых окон в памяти.
    ///
    /// Используется преимущественно для экспорта метрик (например, `open_windows`)
    /// и в модульных тестах для валидации состояния агрегатора.
    pub fn open_window_count(&self) -> usize {
        self.open_windows.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn make_event(service: &str, metric: &str, value: f64, ts: DateTime<Utc>) -> EventDto {
        EventDto {
            id: uuid::Uuid::new_v4(),
            timestamp: ts,
            service: service.to_string(),
            metric: metric.to_string(),
            value,
            payload: None,
        }
    }

    #[test]
    fn test_window_alignment() {
        let agg = Aggregator::new(60);
        let ts = Utc.with_ymd_and_hms(2026, 10, 28, 14, 30, 45).unwrap();
        let window = agg.window_start_of(ts);
        assert_eq!(
            window,
            Utc.with_ymd_and_hms(2026, 10, 28, 14, 30, 0).unwrap()
        );
    }

    #[test]
    fn test_aggregation_count_sum_min_max() {
        let mut agg = Aggregator::new(60);
        let base = Utc.with_ymd_and_hms(2026, 10, 28, 14, 30, 0).unwrap();

        agg.ingest(&make_event(
            "auth",
            "login",
            100.0,
            base + Duration::seconds(5),
        ));
        agg.ingest(&make_event(
            "auth",
            "login",
            50.0,
            base + Duration::seconds(10),
        ));
        agg.ingest(&make_event(
            "auth",
            "login",
            200.0,
            base + Duration::seconds(20),
        ));

        let key = AggregateKey {
            service: "auth".to_string(),
            metric: "login".to_string(),
            window_start: base,
        };
        let state = agg.open_windows.get(&key).unwrap();
        assert_eq!(state.count, 3);
        assert_eq!(state.sum, 350.0);
        assert_eq!(state.min, 50.0);
        assert_eq!(state.max, 200.0);
    }

    #[test]
    fn test_close_windows() {
        let mut agg = Aggregator::new(60);
        let base = Utc.with_ymd_and_hms(2026, 10, 28, 14, 30, 0).unwrap();
        agg.ingest(&make_event(
            "auth",
            "login",
            100.0,
            base + Duration::seconds(5),
        ));

        // Окно 14:30 закрывается только когда now >= 14:31
        let closed = agg.close_windows(base + Duration::seconds(30));
        assert!(closed.is_empty());
        assert_eq!(agg.open_window_count(), 1);

        let closed = agg.close_windows(base + Duration::seconds(61));
        assert_eq!(closed.len(), 1);
        assert_eq!(agg.open_window_count(), 0);
    }
}
