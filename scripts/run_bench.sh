#!/bin/bash
# run_bench.sh

# Целевой URL (порт балансировщика Nginx)
TARGET_URL="http://localhost:8081"
RESULTS_DIR="./bench_results"
LUA_SCRIPT="./scenario.lua"

# Создание директории для результатов
mkdir -p "$RESULTS_DIR"

echo "=== Начало нагрузочного тестирования ==="
echo "Цель: $TARGET_URL"
echo "Скрипт: $LUA_SCRIPT"
echo ""

# Функция запуска теста
run_test() {
  local name=$1
  local threads=$2
  local connections=$3
  local duration=$4
  local output_file="$RESULTS_DIR/${name}_$(date +%Y%m%d_%H%M%S).txt"

  echo ">>> Запуск теста: $name"
  echo "    Потоки: $threads, Соединения: $connections, Длительность: ${duration}s"

  wrk -t"$threads" -c"$connections" -d"${duration}s" -s"$LUA_SCRIPT" --latency "$TARGET_URL" >"$output_file"

  echo "    Результат сохранен в: $output_file"
  echo ""
}

# Профиль 1: Базовая нагрузка (имитация небольшого трафика)
run_test "baseline" 2 50 30

# Профиль 2: Средняя нагрузка (пиковое дневное потребление)
run_test "medium" 4 200 60

# Профиль 3: Стресс-тест (проверка пределов системы)
run_test "stress" 8 500 60

echo "=== Тестирование завершено ==="
echo "Все результаты находятся в директории: $RESULTS_DIR"
