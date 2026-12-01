# Stage 3 — key-value поверх Raft

Python 3.10+; внешние библиотеки не нужны. Реализация находится в пакете
`raft_stage3`. Клиентский API соответствует приложенному `client_openapi.json`.
Stage 2 остаётся отдельной версией.

## Запуск

Остановите ноды stage 2: по умолчанию используются те же порты 8101–8103.
Откройте три терминала, в каждом перейдите в `C:\raft\stage3`.
В первом выполните:

```bash
python -m raft_stage3 --config raft_stage3/configs/node1.json
```

Во втором:

```bash
python -m raft_stage3 --config raft_stage3/configs/node2.json
```

В третьем:

```bash
python -m raft_stage3 --config raft_stage3/configs/node3.json
```

Остановка — Ctrl+C. Посмотрите статус нод и найдите `"role": "leader"`:

```bash
curl http://127.0.0.1:8101/status
curl http://127.0.0.1:8102/status
curl http://127.0.0.1:8103/status
```

## Запросы в Git Bash

В переменной LEADER_URL укажите адрес найденного лидера:

```bash
LEADER_URL="http://127.0.0.1:8101"

curl -X POST "$LEADER_URL/query" \
  -H "Content-Type: application/json" \
  -d '{"key":"name","value":"Artem"}'

curl "$LEADER_URL/query?key=name"

curl -X POST "$LEADER_URL/query" \
  -H "Content-Type: application/json" \
  -d '{"key":"name","value":"Alex"}'

curl "$LEADER_URL/query?key=name"

curl -X POST "$LEADER_URL/query" \
  -H "Content-Type: application/json" \
  -d '{"key":"profile","value":{"age":25,"tags":["python","raft"]}}'

curl "$LEADER_URL/query?key=profile"
curl "$LEADER_URL/log"
curl "$LEADER_URL/status"
```

POST и GET возвращают HTTP 200 и пару `{"key":"name","value":"Artem"}`.
Повторная запись того же ключа заменяет значение. Операция действительно
выполняется машиной состояний после commit; `recorded_only` из stage 2 больше нет.

## Ручки

| Метод и путь | Назначение |
|---|---|
| POST /query | Записать / заменить значение, дождаться подтверждения и применения |
| GET /query?key=name | Прочитать значение с подтверждением через большинство |
| GET /log | Массив пользовательских записей из локального Raft-журнала, без NoOp |
| GET /status | Диагностика Raft и локальный словарь в state_machine.data |
| GET /health | Доступность процесса |
| POST /raft/request-vote | Внутренний RPC выборов |
| POST /raft/append-entries | Внутренний RPC репликации |

Запись и чтение выполняются через лидера. Follower возвращает HTTP 409
с `leader_url`; клиент повторяет запрос по этому адресу самостоятельно.
Несуществующий ключ — HTTP 404. Ошибка входных данных — HTTP 422 с `detail`.
Отсутствие подтверждения за 5 секунд — HTTP 504. Тайм-аут записи не отменяет её:
она может подтвердиться позднее.

## Важные свойства

- Значение: строка, число, список, объект или null. Отдельное boolean-значение
  не разрешено предоставленной схемой; внутри списков и объектов boolean допустим.
- GET /log показывает все локальные пользовательские записи, включая ещё
  неподтверждённые. Он не является чтением актуального key-value состояния.
- GET /status также локальный диагностический снимок, а не гарантированно свежее чтение.
- Всё хранится в памяти. Перезапуск забывает журнал, term, голос и словарь.
  Это учебная модель: стандартная безопасность Raft при перезапусках без
  устойчивого хранения не гарантируется. Если остановить все ноды, данные потеряются.
- CAS, блокировки и удаление ключей не реализованы: приложенный API их не задаёт.

## Тесты

```bash
python -B -m unittest -v test_raft_stage3
```

Подробное объяснение алгоритма и цепочек функций: [STAGE3.md](STAGE3.md).
