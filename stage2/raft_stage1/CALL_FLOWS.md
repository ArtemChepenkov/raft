# Цепочки вызовов: текущий stage 2

## Запуск

```text
main()
→ load_config()
→ RaftNode() — пустое состояние в памяти
→ RaftHTTPServer() — маршруты ClientAPI и RaftRPCAPI
→ node.start() — таймер и пул исходящих RPC
→ server.serve_forever() — входящие HTTP-соединения
```

Главный поток принимает соединения. HTTP-обработчики работают в отдельных потоках.
Таймер проверяет сроки выборов и рассылки. Рабочие потоки executor отправляют RPC.
Это потоки threading, а не asyncio event loop.

## Клиент добавляет команды

```text
HTTP do_POST()
→ _dispatch()
→ ClientAPI.append()
→ CommandService.append_commands()
→ node.propose_commands()
  → добавить записи в журнал
  → назначить ближайшую рассылку
→ node.wait_for_commit()
  → Condition.wait() отпускает lock и ждёт
```

## Рассылка и commit

```text
_timer_loop()
→ _broadcast_append_entries()
→ executor.submit(_replicate_to_peer)
→ [RPC worker] _replicate_to_peer()
  → выбрать до N записей начиная с next_index
  → _post_json("/raft/append-entries")
  → получить success / conflict_index
  → обновить next_index и match_index
  → _advance_commit_index_locked()
  → при большинстве и текущем term: _commit_to_locked()
  → CommandStateMachine.apply() по очереди
  → Condition.notify_all()
→ клиентский wait_for_commit() просыпается
→ HTTP 201
```

Если follower ещё отстаёт, рабочий поток повторяет цикл с очередным пакетом.
Если запрос не получил ответа, задача завершается; будущая рассылка попробует снова.

## Follower принимает AppendEntries

```text
HTTP do_POST()
→ _dispatch()
→ RaftRPCAPI.append_entries()
→ node.handle_append_entries()
  → проверить term и предыдущую запись
  → исправить конфликтующий неподтверждённый хвост
  → добавить записи пакета
  → _commit_to_locked(min(leader_commit, подтверждённый_этим_RPC_индекс))
  → CommandStateMachine.apply()
→ HTTP 200 с success и match_index
```

Heartbeat проходит тот же путь с entries=[].

## Просмотр

```text
GET /status
→ _dispatch()
→ ClientAPI.status()
→ node.status()
→ CommandStateMachine.snapshot()
→ JSON: Raft, прогресс журнала, состояние команд
```

```text
GET /log
→ _dispatch()
→ ClientAPI.log()
→ node.log_view()
→ _entry_views_locked()
→ JSON: записи с committed/applied
```

## Выборы

```text
_timer_loop()
→ _start_election()
→ кандидат увеличивает term и голосует за себя
→ executor.submit(_request_vote_from_peer)
→ _post_json("/raft/request-vote")
→ другая нода: RaftRPCAPI.request_vote()
→ handle_request_vote()
→ ответ
→ кандидат учитывает голос
→ при большинстве: _become_leader_locked()
→ таймер начинает AppendEntries
```

## Ошибки клиентского запроса

```text
propose_commands() на follower
→ NotLeaderError
→ ClientAPI.append()
→ HTTP 409 + известный адрес лидера
```

```text
wait_for_commit() не дождался большинства
→ CommitTimeoutError
→ ClientAPI.append()
→ HTTP 504 + индексы добавленных записей
```

Потеря роли или смена term во время ожидания также приводит к NotLeaderError.
Клиентский тайм-аут не удаляет уже добавленные записи.

## Единственная нода

```text
propose_commands()
→ cluster_size == 1
→ _commit_to_locked()
→ CommandStateMachine.apply()
→ wait_for_commit() сразу возвращает результат
```

Собственная копия уже образует кворум; межузлового ответа не будет.

## Остановка

```text
Ctrl+C
→ request_stop()
→ отдельный поток server.shutdown()
→ serve_forever() заканчивается
→ server_close()
→ node.stop()
  → уведомить ожидающие потоки
  → завершить таймер и executor
```

При завершении процесса всё состояние в памяти теряется.

