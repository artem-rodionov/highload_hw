# HW3. Kafka

Учебная работа: кластер Kafka в KRaft, продюсеры, консьюмеры, идемпотентный sink,
dead letter topic и проверка корректности.

Переменные окружения:

| Переменная | Где используется | Значение по умолчанию |
|---|---|---|
| `KAFKA_BROKERS_INTERNAL` | producer/consumer/verify в compose | `kafka-1:9092,kafka-2:9092,kafka-3:9092` |
| `KAFKA_BROKERS` | `verify --local` с хоста | `localhost:19092,localhost:29092,localhost:39092` |
| `KEY_MODE` | продюсеры | `user_id` |
| `RATE` | продюсеры, событий/с на под | `50` |
| `PROCESSING_DELAY_MS` | консьюмеры | `50` |
| `GITHUB_LOGIN` | первая строка `verify` | `unknown` |

## Архитектура

```mermaid
flowchart LR
    P1[producer-1] --> E[(events<br/>3 partitions<br/>RF=3)]
    P2[producer-2] --> E
    P3[producer-3] --> E
    E --> C1[consumer-1]
    E --> C2[consumer-2]
    E --> C3[consumer-3]
    C1 --> PG[(Postgres sink)]
    C2 --> PG
    C3 --> PG
    C1 -. poison .-> DLT[(events.dlt<br/>3 partitions<br/>RF=3)]
    C2 -. poison .-> DLT
    C3 -. poison .-> DLT
    PG --> V[verify]
    DLT --> V
    P1 & P2 & P3 & C1 & C2 & C3 --> PR[VictoriaMetrics]
    PR --> G[Grafana]
```

## Модель события

`common/src/main/java/ru/itmo/highload/common/Event.java`:

```json
{
  "event_id": "6f1c2f0e-8b8a-4f7e-9f8e-1c2d3e4f5a6b",
  "user_id": "u-<run_id>-p1-42",
  "type": "purchase",
  "seq": 7,
  "produced_at": "2026-11-27T12:00:00Z",
  "payload": {"amount": 123, "poison": false}
}
```

Поля:

| Поле | Тип | Смысл |
|---|---|---|
| `event_id` | UUID | уникальный идентификатор события |
| `user_id` | string | пользователь; генерируется ровно одним подом-продюсером |
| `type` | `page_view` / `add_to_cart` / `purchase` | тип события |
| `seq` | long | порядковый номер события пользователя, с 1, без пропусков |
| `produced_at` | ISO-8601 instant | время генерации |
| `payload` | JSON object | произвольные данные; `poison: true` — ядовитое событие |

### Контракт DLT

Значение сообщения — исходный JSON события. Заголовки:

| Заголовок | Содержимое |
|---|---|
| `error` | текст причины ошибки |
| `original-topic` | исходный топик |
| `original-partition` | исходная партиция |
| `original-offset` | исходный оффсет |
| `user-id` | `user_id` события |
| `seq` | `seq` события |

### Что проверяет verify

1. По каждому `user_id` `seq` идёт от 1 без пропусков. Пропуск допустим, только если
   `(user_id, seq)` есть в `events.dlt`.
2. Сумма `consumer_stats.duplicates` — сколько повторных доставок отброшено.
3. Нарушения порядка: для каждого пользователя записи просматриваются в порядке
   `insert_id`; если встречается `seq` меньше уже виденного максимума — это нарушение.
4. События в DLT, которые одновременно есть в sink, и нераспарсенные сообщения DLT
   считаются ошибкой.

Код возврата `1` — есть потерянные события, пересечение sink/DLT или нераспарсенный
DLT. Нарушения порядка сами по себе не являются ошибкой (они ожидаемы при
`KEY_MODE=none`), но печатаются в отчёте.

## Эксперименты

### 4.1. `kill -9` консьюмера

Команда:

```bash
./scripts/exp1-kill-consumer.sh
```

Базовый `verify` снят в `23:33:36 +03:00`, финальный — в `23:50:28 +03:00`.

Что смотреть: ребаланс, партиции, с какого оффсета продолжилась обработка, дубли,
отсутствие потерь.

Гипотеза:

> `SIGKILL` не даёт `consumer-2` вызвать `commitSync()` в
> `onPartitionsRevokedBeforeCommit()`, поэтому партиция `events-1` перейдёт к
> другому поду, а чтение продолжится с последнего закоммиченного оффсета. При
> `MANUAL_IMMEDIATE` и синхронном коммите окно между вставкой в sink и коммитом
> минимально, поэтому дубли могут не появиться. Ожидаемо сохраняются
> `lost_events=0` и отсутствие пересечения sink/DLT.

Результат `verify`:

До:

```text
artem-rodionov 2026-11-28 23:33:36 +03:00
{
  "login": "artem-rodionov",
  "time": "2026-11-28 23:33:36 +03:00",
  "sink_events": 125233,
  "users": 24,
  "dlt_records": 2564,
  "dlt_unique": 2564,
  "dlt_unparsed": 0,
  "duplicates_dropped": 0,
  "order_violations": 0,
  "poisoned_in_dlt": 2564,
  "lost_events": 0,
  "sink_dlt_overlap": 0,
  "status": "OK"
}
```

После:

```text
artem-rodionov 2026-11-28 23:50:28 +03:00
{
  "login": "artem-rodionov",
  "time": "2026-11-28 23:50:28 +03:00",
  "sink_events": 162134,
  "users": 24,
  "dlt_records": 3295,
  "dlt_unique": 3295,
  "dlt_unparsed": 0,
  "duplicates_dropped": 0,
  "order_violations": 0,
  "poisoned_in_dlt": 3295,
  "lost_events": 0,
  "sink_dlt_overlap": 0,
  "status": "OK"
}
```

Объяснение:

> После `docker compose kill consumer-2` группа `events-processor` перебалансировалась:
> партиция `events-1` перешла от `consumer-2` к `consumer-1`, обработка
> продолжилась с последнего закоммиченного значения. В консьюмере включены
> `MANUAL_IMMEDIATE` и `syncCommits=true`: оффсет коммитится сразу после
> успешной вставки в sink. Между `INSERT ... ON CONFLICT DO NOTHING` и
> `commitSync()` проходят микросекунды, поэтому `SIGKILL` почти всегда попадает
> либо в задержку обработки до вставки, либо после коммита. В первом случае
> событие ещё не записано и новый владелец обрабатывает его как обычное, а не
> как дубль; во втором — повторной доставки нет. Поэтому
> `consumer_duplicates_total` и `consumer_stats.duplicates` остались нулевыми.
>
> Если бы коммит был асинхронным или пакетным, часть уже вставленных событий
> осталась бы незакоммиченной и после rebalance пришла бы повторно — тогда
> счётчик дублей вырос бы, а `ON CONFLICT DO NOTHING` всё равно удержал sink от
> дублирования строк. В этом прогоне дубли не возникли, но механизм дедупликации
> остаётся рабочим. Итог: потерь нет, порядок `seq` не нарушен, `status=OK`.

Скриншоты и выводы:

- `docs/exp1/exp1-1.png`
- `docs/exp1/img.png`
- `docs/exp1/img_1.png`
- `docs/exp1/img_2.png`
- `docs/exp1/img_3.png`
- `docs/exp1/img_4.png`
- `docs/exp1/exp1-baseline.txt`
- `docs/exp1/exp1-result.txt`

### 4.2. Остановка двух брокеров

Команда:

```bash
./scripts/exp2-stop-brokers.sh
```

Что смотреть: выбор нового лидера, поведение продюсеров при `acks=all` и
`min.insync.replicas=2`, консьюмеров, восстановление после возврата брокеров.


   ```bash
   ./scripts/verify.sh --json | tee docs/exp2/exp2-result.txt
   ```

   Ожидаемо: `status=OK`, `lost_events=0`, `sink_dlt_overlap=0`,
   `order_violations=0`.

Гипотеза:

> _заполнить_

Результат `verify`:
![До](docs/exp2/exp2-verify-baseline.png)
![После](docs/exp2/exp2-result.png)

```text
_вставить_
```

Объяснение:

> _заполнить_

Скриншоты:

- `docs/exp2/exp2-1.png`
- `docs/exp2/exp2-2.png`
- `docs/exp2/exp2-baseline.txt`
- `docs/exp2/exp2-result.txt`

### 4.3. `KEY_MODE=none`

Команда:

```bash
./scripts/exp3-key-none.sh
```

Скрипт делает чистый прогон (`docker compose down -v`) и запускает продюсеров без
ключа. Сравните `Order violations` с прогоном `KEY_MODE=user_id`.

Гипотеза:


Результат `verify`:

```text
_вставить_
```

Объяснение:

> _заполнить_

Скриншоты:

- `docs/exp3-1.png`
- `docs/exp3-2.png`

## Принятые решения

Ниже — рабочая версия; перед сдачей перепишите её своими словами и добавьте
конкретные цифры из своих прогонов.

- **Ключ и партиции.** По умолчанию ключ — `user_id`, топик `events` имеет 3
  партиции. Все события одного пользователя попадают в одну партицию и
  обрабатываются одним консьюмером, поэтому порядок `seq` сохраняется.
  `KEY_MODE=none` убирает ключ и используется в эксперименте 4.3, чтобы показать
  нарушения порядка.
- **Коммит оффсетов.** `enable.auto-commit=false`, режим `MANUAL_IMMEDIATE`.
  Оффсет коммитится после успешной вставки в sink или после записи в DLT.
  Включены синхронные коммиты; при ребалансе дополнительно вызывается
  `commitSync()` в `onPartitionsRevokedBeforeCommit`. Это at-least-once, а
  идемпотентная вставка делает результат в sink эквивалентным exactly-once.
- **`auto.offset.reset=earliest`.** При чистом прогоне консьюмеры могут подняться
  позже продюсеров. `earliest` гарантирует, что события с `seq=1` не будут
  пропущены. С `latest` первые события потерялись бы и `verify` показал бы
  пропуски в последовательностях.
- **Ретраи и DLT.** Три попытки в том же потоке слушателя, между попытками
  `PROCESSING_DELAY_MS`. Ядовитое событие вызывает исключение в `EventSink` до
  вставки в базу. После трёх провалов исходный JSON уходит в `events.dlt` с
  заголовками `error`, `original-topic`, `original-partition`, `original-offset`,
  `user-id`, `seq`, и только после этого коммитится оффсет.
- **Дедупликация.** Первичный ключ `event_id` плюс `ON CONFLICT DO NOTHING`.
  Если вставки не произошло, увеличиваем `consumer_stats.duplicates` для своего
  `consumer_id`. Это позволяет честно посчитать повторные доставки.
- **Схема `user_id`/`seq`.** `u-<run_id>-p<pod_id>-<n>`, где `run_id` генерируется
  при старте пода. Каждое событие хранится в `EventGenerator.pending` до успешной
  отправки; `seq` инкрементируется только в `ack()`, поэтому forwarding-повторы
  не создают дыр в нумерации.
- **SIGTERM.** Продюсер останавливает планировщик через `SmartLifecycle.stop()`,
  ждёт текущую отправку до 30 с и затем досылает события из
  `EventGenerator.pending` через `ProducerService.flushPending()`. `seq`
  инкрементируется только в `ack()`, поэтому досылка не создаёт дыр в нумерации.
  Консьюмер завершается graceful и коммитит оффсеты при ребалансе;
  незакоммиченные записи будут прочитаны заново и подавлены дедупликацией.

## Полезные команды

```bash
docker compose ps
docker compose logs -f consumer-1

# Топики и живой поток событий
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092 --describe --topic events
docker compose exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 --topic events --from-beginning

# Sink и дубли
docker compose exec postgres psql -U hw3 -d hw3 -c 'select count(*) from events_sink;'
docker compose exec postgres psql -U hw3 -d hw3 -c 'select * from consumer_stats;'

# Метрики и финальная проверка
curl -s http://localhost:18084/actuator/prometheus | grep consumer_
docker compose run --rm verify --json
```
