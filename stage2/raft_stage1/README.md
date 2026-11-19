# Raft stage 2: in-memory репликация

Самостоятельный учебный проект на Python 3.10+, без внешних зависимостей.
Имя пакета `raft_stage1` сохранено для прежней команды запуска.

## Запуск

Откройте три терминала, в каждом перейдите в `C:\raft\stage2`:

```powershell
python -m raft_stage1 --config raft_stage1/configs/node1.json
python -m raft_stage1 --config raft_stage1/configs/node2.json
python -m raft_stage1 --config raft_stage1/configs/node3.json
```

Каждая команда запускается в своём терминале. Адреса нод:
`http://127.0.0.1:8101`, `:8102`, `:8103`.
Остановка — Ctrl+C.

## API

| Запрос | Что делает |
|---|---|
| GET /status | Роль, term, журнал, прогресс репликации, состояние машины команд |
| GET /health | Проверка доступности процесса (не проверка кворума) |
| GET /log | Журнал с индексами и флагами committed/applied |
| POST /log/entries | Добавляет одну команду или список команд лидеру |
| POST /raft/request-vote | Межузловой запрос голоса |
| POST /raft/append-entries | Межузловая репликация или heartbeat |

`GET /` — псевдоним статуса, `GET /log/entries` — псевдоним журнала.

Найдите лидера по `role` в `GET /status`. Подставьте его адрес:

```powershell
$leaderUrl = "http://127.0.0.1:8101"
Invoke-RestMethod "$leaderUrl/log/entries" -Method Post -ContentType "application/json" -Body '{"commands":["A","B","C"],"timeout_seconds":5}'
Invoke-RestMethod "$leaderUrl/status" | ConvertTo-Json -Depth 10
Invoke-RestMethod "$leaderUrl/log" | ConvertTo-Json -Depth 10
```

Одна команда: `{"command":{"value":"A"}}`.
Успех — HTTP 201 после commit и применения.
В ответе есть `results` — результат машины состояний для каждой команды запроса.
Сейчас это `status: "recorded_only"`, `result: null` и сообщение:
«Команда добавлена в список машины состояний. Прикладное действие не выполнялось».
Даже команда с `operation: "set"` пока только записывается в список.
Follower отвечает HTTP 409 с `leader_id` и `leader_url`; клиент повторяет запрос сам.
HTTP 504 означает, что ожидание commit истекло; запись могла остаться в журнале
и подтвердиться позднее. Автоматической защиты от повторных клиентских команд нет.

## Хранение и ограничения

Всё состояние ноды находится в памяти: term, голос, журнал, commit_index и
применённые команды. Новый процесс / новый RaftNode начинает с пустого состояния.
Файлы состояния не читаются и не создаются; параметр data_dir больше не нужен.

Это демонстрационная модель без устойчивости к потере памяти. Стандартный Raft
сохраняет term, голос и журнал на диск. Здесь перезапуск забывает даже уже отданный
голос, поэтому обычные гарантии Raft при сбоях и перезапусках не действуют.
Догон пустого follower от живого лидера демонстрируется тестом, но сам по себе
не восстанавливает эти гарантии. После остановки всех процессов данные потеряны.

Команды пока только складываются в список при применении. Объект
`{"op":"set", ...}` не меняет key-value хранилище: это будущий этап.

## Проверка

Из `C:\raft\stage2`:

```powershell
python -B -m unittest -v test_raft_stage1 test_raft_stage2 test_raft_stage2_memory
```

Подробности: [STAGE2.md](STAGE2.md).
Цепочки функций: [CALL_FLOWS.md](CALL_FLOWS.md).

