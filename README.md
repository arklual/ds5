# Sharding — Distributed In-Memory KV Store

Учебный прототип распределённого in-memory key-value хранилища с тремя стратегиями
шардирования: **range-based**, **hash-mod-N**, **consistent hashing с виртуальными
узлами**. Все процессы общаются по TCP в формате JSON Lines.

## Содержание

- [Архитектура](#архитектура)
- [Сборка](#сборка)
- [Запуск](#запуск)
  - [ShardNode](#shardnode)
  - [Router](#router)
  - [CLI](#cli)
- [Стратегии шардирования](#стратегии-шардирования)
- [Спецификация протокола](#спецификация-протокола)
- [Бенчмарки](#бенчмарки)
- [Демонстрационные сценарии](#демонстрационные-сценарии)

---

## Архитектура

В системе три типа процессов:

1. **ShardNode** — узел хранилища (in-memory `Map<String, String>`). TCP-сервер,
   принимает запросы только от Router. Узлы не знают друг о друге.
2. **Router** — прокси-маршрутизатор. Принимает CLI-команды по TCP, выбирает
   шард по активной стратегии и переадресует запрос. Ведёт реестр узлов,
   делает периодический health-check (5 с) и автоматическую миграцию при
   изменении топологии.
3. **CLI** — интерактивная Spring Shell, подключается к Router и предоставляет
   команды для управления кластером, ввода данных, отладки и бенчмарков.

```
┌────┐  TCP/JSON Lines   ┌────────┐  TCP/JSON Lines   ┌──────────┐
│ CLI│ ────────────────► │ Router │ ────────────────► │ShardNode │
└────┘                    └────────┘ ◄──── health ────┴──────────┘
```

Декомпозиция на пакеты:

```
ru.arklual.sharding
├── protocol/        — модели сообщений, JSON-кодек, SHA-256 хэш
├── node/            — ShardNode: TCP-сервер + InMemoryStore
├── router/
│   ├── strategy/    — интерфейс ShardingStrategy + три реализации
│   ├── ClusterState
│   ├── NodeConnection
│   ├── MigrationService
│   ├── RouterHandler
│   ├── RouterServer
│   └── HealthChecker
├── cli/             — RouterClient, ResponseFormatter, BenchmarkRunner
└── commands/        — Spring Shell команды
```

Стратегия шардирования выделена за интерфейс `ShardingStrategy`; Router
хранит активную стратегию и переключается командой `setStrategy`.

---

## Сборка

Требования: **Java 21**, **Maven 3.9+** (используем `mvnw`).

```bash
./mvnw -DskipTests package
```

После сборки появится `target/sharding-0.0.1-SNAPSHOT.jar`. Один JAR — три режима:
выбираются первым позиционным аргументом.

---

## Запуск

### ShardNode

```bash
java -jar target/sharding-0.0.1-SNAPSHOT.jar node <nodeId> <port>
```

Пример: `java -jar target/sharding-0.0.1-SNAPSHOT.jar node A 9001`

### Router

```bash
java -jar target/sharding-0.0.1-SNAPSHOT.jar router <port>
```

Пример: `java -jar target/sharding-0.0.1-SNAPSHOT.jar router 8080`

Router сразу запускает health-check (интервал 5 секунд) и слушает CLI на указанном порту.

### CLI

```bash
java -jar target/sharding-0.0.1-SNAPSHOT.jar
```

В CLI набираем `connect --host localhost --port 8080`, затем команды управления.

#### Доступные CLI-команды

| Команда                                     | Назначение                                        |
|---------------------------------------------|---------------------------------------------------|
| `connect --host H --port P`                 | Подключение к Router                              |
| `disconnect`                                | Закрыть соединение                                |
| `addNode --id A --host H --port P`          | Добавить узел в кластер                           |
| `removeNode --id A`                         | Удалить узел (с автоматической миграцией)         |
| `listNodes`                                 | Список узлов и их статус                          |
| `setStrategy --name NAME [--force]`         | Сменить стратегию (`range`, `hash_mod_n`, `consistent_hashing`) |
| `setRanges --boundaries "f n"`              | Задать границы для range                          |
| `setVnodes --count 150`                     | Число vnodes для consistent_hashing               |
| `migrateData`                               | Запустить миграцию вручную                        |
| `put --key K --value V`                     | Записать                                          |
| `get --key K`                               | Прочитать                                         |
| `delete --key K`                            | Удалить                                           |
| `dump --target NodeId`                      | Дамп одного узла                                  |
| `clusterDump`                               | Дамп всех узлов                                   |
| `stats`                                     | Распределение ключей, stddev/mean, max/avg        |
| `ringInfo`                                  | Позиции на хэш-кольце (только consistent_hashing) |
| `clusterInfo`                               | Сводка: стратегия + узлы + параметры              |
| `loadKeys --count N --prefix P`             | Массовая загрузка                                 |
| `benchmark --ops N --threads T --putRatio R --csv path` | PUT/GET бенчмарк              |

---

## Стратегии шардирования

### Range-based

Ключевое пространство разбито на лексикографические диапазоны.
Границы задаются вручную (`setRanges`); число границ = N − 1.

При изменении состава узлов границы **не пересчитываются автоматически** —
надо переустановить через `setRanges` и вызвать `migrateData`.

### Hash-mod-N

`shardIndex = SHA256(key)[0..7] mod N`, где N — количество узлов в кластере.

При добавлении/удалении узла Router автоматически запускает **полную
ребалансировку**: ≈(N−1)/N ключей меняют принадлежность.

### Consistent hashing с vnodes

* Кольцо: `TreeMap<Long, PhysicalNodeId>`.
* Каждый физический узел получает V виртуальных позиций
  (`hash(nodeId + "#" + i)`).
* Поиск шарда: `hash(key)` → `ceilingEntry` (первый узел по часовой стрелке),
  с зацикливанием в начало при необходимости.
* При добавлении/удалении узла мигрирует ≈1/N данных.
* `setVnodes <count>` пересчитывает кольцо и переносит данные.

Обратная мапа `Map<PhysicalNodeId, List<Long>>` хранится отдельно для
эффективного удаления.

---

## Спецификация протокола

Все сообщения — **JSON Lines** (один объект на строку, оканчивается `\n`).

### Клиентские (CLI → Router)

```json
{"requestId":"uuid","type":"CLIENT_PUT","key":"user:1","value":"Alice"}
{"requestId":"uuid","type":"CLIENT_GET","key":"user:1"}
{"requestId":"uuid","type":"CLIENT_DELETE","key":"user:1"}
```

### Управляющие (CLI → Router)

```json
{"type":"ADD_NODE","nodeId":"A","host":"localhost","port":9001}
{"type":"REMOVE_NODE","nodeId":"A"}
{"type":"LIST_NODES"}
{"type":"SET_STRATEGY","strategy":"consistent_hashing","force":false}
{"type":"SET_VNODES","count":150}
{"type":"SET_RANGES","boundaries":["f","n"]}
{"type":"MIGRATE_DATA"}
{"type":"CLUSTER_INFO"}
{"type":"CLUSTER_DUMP"}
{"type":"DUMP_NODE","nodeId":"A"}
{"type":"STATS"}
{"type":"RING_INFO"}
```

### Router → ShardNode

```json
{"requestId":"uuid","type":"SHARD_PUT","key":"user:1","value":"Alice"}
{"requestId":"uuid","type":"SHARD_GET","key":"user:1"}
{"requestId":"uuid","type":"SHARD_DELETE","key":"user:1"}
{"requestId":"uuid","type":"SHARD_GET_KEYS"}
{"requestId":"uuid","type":"SHARD_DUMP"}
{"requestId":"uuid","type":"HEALTH_CHECK"}
```

### Ответы

```json
{"requestId":"uuid","status":"OK","value":"Alice"}
{"requestId":"uuid","status":"ERROR","errorCode":"KEY_NOT_FOUND","message":"…"}
```

Коды ошибок: `KEY_NOT_FOUND`, `NO_AVAILABLE_NODES`, `INVALID_CONFIG`,
`BAD_REQUEST`, `NODE_UNAVAILABLE`.

---

## Бенчмарки

```bash
# 1. Запуск 5 узлов в фоне
for nid_port in "A 9011" "B 9012" "C 9013" "D 9014" "E 9015"; do
    set -- $nid_port
    java -jar target/sharding-0.0.1-SNAPSHOT.jar node $1 $2 &
done

# 2. Запуск Router
java -jar target/sharding-0.0.1-SNAPSHOT.jar router 8081 &

# 3. Запуск всех 13 прогонов + дополнительных миграций
python3 benchmarks/run_all.py

# 4. Live throughput во время добавления узла (chart_live_migration.png)
python3 benchmarks/run_live_migration.py

# 5. Построение графиков (matplotlib)
python3 benchmarks/plot.py
```

Результаты:

* `benchmarks/part_a_throughput.csv` — 6 прогонов throughput.
* `benchmarks/part_b_rebalance.csv` — 3 прогона rebalance cost.
* `benchmarks/part_c_vnodes.csv` — 4 прогона vnodes vs uniformity.
* `benchmarks/migration_trials.csv` — 5 трейлов add+remove для каждой стратегии (разные ключи).
* `benchmarks/live_migration.csv` / `.json` — throughput во время добавления узла.
* `benchmarks/results.json` — комбинированный JSON.
* `benchmarks/chart_throughput.png`, `chart_latency_p95.png`, `chart_migration.png`,
  `chart_vnodes.png`, `chart_live_migration.png` — графики.

Подробный анализ — в [`report.md`](./report.md).

---

## Демонстрационные сценарии

Пять обязательных сценариев — в [`demo-scenario.md`](./demo-scenario.md).

---

## Что НЕ реализовано (по постановке задачи)

* Репликация данных между шардами.
* Хранение на диске.
* Бонусы (range-запросы, weighted hashing).
