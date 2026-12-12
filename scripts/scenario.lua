-- scenario.lua
-- Сценарий с гарантированной уникальностью payload для обхода dedup

local counter = 0
local thread_id = 0

-- Назначаем каждому потоку уникальный идентификатор
function setup(thread)
	thread_id = thread_id + 1
	thread:set("id", thread_id)
	-- Инициализируем counter для каждого потока отдельно
	thread:set("counter", 0)
end

-- Функция генерации запроса
function request()
	-- Получаем локальный счетчик текущего потока
	local t = wrk.thread
	local my_counter = t:get("counter")
	local my_id = t:get("id")

	-- Инкремент локального счетчика
	my_counter = my_counter + 1
	t:set("counter", my_counter)

	-- Формируем уникальный payload: id_потока * большой_множитель + счетчик
	-- Множитель 1_000_000 гарантирует отсутствие пересечений при разумном числе запросов
	local unique_value = my_id * 1000000 + my_counter

	-- Распределение: 70% GET, 30% POST
	if unique_value % 10 <= 6 then
		return wrk.format("GET", "/health")
	else
		local body = '{"type":"load_test","payload":' .. unique_value .. "}"
		local headers = {
			["Content-Type"] = "application/json",
			["Content-Length"] = string.len(body),
		}
		return wrk.format("POST", "/api/v1/events", headers, body)
	end
end

function response(status, headers, body)
	-- Пусто: wrk сам подсчитывает коды ответов
end

function done(summary, latency, requests)
	io.write("\n--- Тест завершен ---\n")
	io.write(string.format("Всего запросов: %d\n", summary.requests))
	io.write(string.format("Ошибки подключения: %d\n", summary.errors.connect))
	io.write(string.format("Ошибки чтения: %d\n", summary.errors.read))
	io.write(string.format("Ошибки записи: %d\n", summary.errors.write))
	io.write(string.format("Таймауты: %d\n", summary.errors.timeout))
end
