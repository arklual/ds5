# Отчёт по бенчмаркам

| Метрика                              | hash_mod_n | consistent_hashing (V=150) |
|--------------------------------------|-----------:|---------------------------:|
| Steady-state throughput              | ~844 ops/s | ~840 ops/s                 |
| Steady-state max/avg                 | 1.04       | 1.09                       |
| **Migration % при add 4→5**          | **79.91%** | **20.04%**                 |
| **Migration time**                   | ~630 ms    | ~163 ms                    |
| **Throughput-просадка во время migration** | −40% / 2 c | **−21% / 1.4 c**     |

Consistent hashing **не быстрее** в steady-state (разницу съедает сеть), но
в **4× дешевле** при изменении топологии — это и есть практический win.

## A. Throughput по стратегиям

10000 ключей `user:000000..user:009999` равномерно по 2000 на узел во всех
трёх стратегиях. Для range взяты границы `["user:002000", "user:004000",
"user:006000", "user:008000"]` — это даёт честное сравнение без перекоса.

| Стратегия            | putRatio | ops/sec | p50  | p95   | p99   |
|----------------------|---------:|--------:|-----:|------:|------:|
| range                | 0.8      | 841     | 18.8 | 23.1  | 25.1  |
| range                | 0.2      | 763     | 20.8 | 24.4  | 25.8  |
| hash_mod_n           | 0.8      | 844     | 18.7 | 22.9  | 24.7  |
| hash_mod_n           | 0.2      | 765     | 20.7 | 24.4  | 25.9  |
| consistent_hashing   | 0.8      | 840     | 18.8 | 23.1  | 25.1  |
| consistent_hashing   | 0.2      | 766     | 20.7 | 24.4  | 25.7  |

Все три стратегии в рамках ±1% друг от друга. Routing — наносекунды;
bottleneck — JSON+TCP, поэтому стратегии статистически не отличимы.

![Throughput](benchmarks/chart_throughput.png)
![p95 latency](benchmarks/chart_latency_p95.png)

## B. Стоимость ребаланса

| Операция     | Стратегия            | Mean ± σ           | Mean time |
|--------------|----------------------|-------------------:|----------:|
| add 4→5      | hash_mod_n           | **79.91% ± 0.34%** | 631 ms    |
| add 4→5      | consistent_hashing   | **20.04% ± 0.59%** | 163 ms    |
| remove 5→4   | hash_mod_n           | **79.87% ± 0.73%** | 549 ms    |
| remove 5→4   | consistent_hashing   | **20.29% ± 0.26%** |  82 ms    |

Совпадение с теорией: hash_mod_n → (N−1)/N = **80%**, CH V=150 → 1/N = **20%**.
Отклонение < 0.3 п.п. от теории, σ < 1 п.п.

![Migration](benchmarks/chart_migration.png)

### Throughput во время live-миграции

Read-heavy под нагрузкой 16 потоков; на 3-й секунде добавляем 5-ю ноду:

| Стратегия            | Просадка vs baseline | Длительность |
|----------------------|---------------------:|-------------:|
| hash_mod_n           | −40% (650 → 400)     | ~2.0 c       |
| consistent_hashing   | −21% (650 → 510)     | ~1.4 c       |

![Live migration](benchmarks/chart_live_migration.png)

## C. Vnodes vs равномерность (5 узлов, 10000 ключей)

| V   | max/avg | stddev/mean |
|----:|--------:|------------:|
|   1 | 1.69    | 0.49        |
|   3 | 2.11    | 0.70        |
|  50 | 1.33    | 0.21        |
| 150 | 1.09    | 0.06        |

![Vnodes](benchmarks/chart_vnodes.png)

Размер шарда = сумма V случайных дуг кольца -> дисперсия ∝ 1/V (ЦПТ).
V=150 — стандарт продакшна (Cassandra, DynamoDB).

## Объяснения trade-off'ов

**hash-mod-N → дорого ребаланс.** `hash(key) mod N` меняется с вероятностью (N−1)/N = 80%

**consistent hashing → ≈1/N миграции.** Новый узел занимает свои дуги на
кольце, отбирая куски только у непосредственных соседей. Доля затронутых
ключей = площадь его дуг ≈ 1/(N+1).

**Vnodes более равномерным делают (стд уменьшается).** По ЗБЧ

**Range-based выигрывает там, где нужны range-запросы / data locality:**
`GET_RANGE [a, b)` маршрутизируется на нужные узлы, а не на все. Цена --- ручная
балансировка границ (см. Сценарий 1: при `setRanges m z` все `user:…` ушли
на одну ноду).

## Артефакты

`benchmarks/`:
* CSV: `part_a_throughput`, `part_b_rebalance`, `part_c_vnodes`,
  `migration_trials`, `live_migration` + `results.json`
* Графики: `chart_throughput`, `chart_latency_p95`, `chart_migration`,
  `chart_live_migration`, `chart_vnodes`
* Скрипты: `run_all.py` (13 прогонов + 5 трейлов), `run_live_migration.py`, `plot.py`
