# Демонстрационные сценарии

Все сценарии исполняются в Spring Shell (CLI) после подключения к Router.

## Подготовка

В пяти отдельных терминалах:

```bash
java -jar target/sharding-0.0.1-SNAPSHOT.jar node A 9011
java -jar target/sharding-0.0.1-SNAPSHOT.jar node B 9012
java -jar target/sharding-0.0.1-SNAPSHOT.jar node C 9013
java -jar target/sharding-0.0.1-SNAPSHOT.jar node D 9014
java -jar target/sharding-0.0.1-SNAPSHOT.jar node E 9015
java -jar target/sharding-0.0.1-SNAPSHOT.jar router 8081
java -jar target/sharding-0.0.1-SNAPSHOT.jar          # CLI
```

В CLI:

```
connect --host localhost --port 8081
addNode --id A --host localhost --port 9011
addNode --id B --host localhost --port 9012
addNode --id C --host localhost --port 9013
```

---

## Сценарий 1 — Range-based: неравномерность при плохих границах

```
setStrategy --name range --force true
setRanges --boundaries "m z"
loadKeys --count 100 --prefix user
stats
```

С границами `[m, z]` и ключами `user:000000..user:000099` (все начинаются с `u`)
все 100 ключей попадают на средний узел. `stats` покажет распределение
вроде `{A: 0, B: 100, C: 0}` с `max/avg = 3.0`.

Перевыставляем границы и мигрируем:

```
setRanges --boundaries "f s"
migrateData
stats
```

Распределение выровняется (все `u…` теперь >= `s` → попадают на третий узел).
Для реалистичной демонстрации можно загружать ключи `a* l* z*` или ввести их
вручную через `put`.

---

## Сценарий 2 — Hash-mod-N: катастрофическая ребалансировка

```
setStrategy --name hash_mod_n --force true
loadKeys --count 1000 --prefix user
stats
```

Распределение равномерное, ≈333 на узел.

```
addNode --id D --host localhost --port 9014
stats
```

В ответе `addNode` будет
```
{ "totalKeys": 1000, "migrated": ~750, "timeMs": ... }
```

≈75% ключей переехали (фактически измерили **73.8%** для 3→4 и **79.4%** для 4→5).
GET по любому ключу всё ещё возвращает корректное значение:

```
get --key user:000042
```

---

## Сценарий 3 — Consistent hashing: минимальная миграция

```
removeNode --id D
setStrategy --name consistent_hashing --force true
setVnodes --count 150
loadKeys --count 1000 --prefix user
stats

addNode --id D --host localhost --port 9014
```

В ответе:
```
{ "totalKeys": 1000, "migrated": ~250, "timeMs": ... }
```

≈25% (1/N=1/4) переехали (фактически **24.0%** для 3→4 и **19.5%** для 4→5).

```
stats
get --key user:000007
```

GET по ключам — корректно.

---

## Сценарий 4 — Влияние числа vnodes на равномерность

```
setStrategy --name consistent_hashing --force true
addNode --id D --host localhost --port 9014
addNode --id E --host localhost --port 9015

setVnodes --count 1
loadKeys --count 10000 --prefix user
stats     # max/avg ≈ 1.69

setVnodes --count 5
stats     # лучше, но всё ещё неравномерно

setVnodes --count 150
stats     # max/avg ≈ 1.09
```

`setVnodes` пересчитывает кольцо и автоматически мигрирует данные.

**Закономерность.** Каждый vnode имеет случайную длину дуги на кольце
(распределение длин — экспоненциальное). При V=1 каждый физический узел
владеет одной случайной дугой → высокая дисперсия. С ростом V дуги одного
физического узла усредняются (закон больших чисел) → стандартное отклонение
размеров шардов падает как 1/√V. Эмпирически:

| V   | max/avg | stddev/mean |
|-----|---------|-------------|
| 1   | 1.69    | 0.49        |
| 3   | 2.11    | 0.70        |
| 50  | 1.33    | 0.21        |
| 150 | 1.09    | 0.06        |

---

## Сценарий 5 — Отказоустойчивость: падение узла

```
setStrategy --name consistent_hashing --force true
setVnodes --count 150
loadKeys --count 1000 --prefix user
stats
```

В терминале с Node B нажимаем `Ctrl+C`. Через ≤5 с health-check заметит:

```
listNodes
# B alive=false

get --key <ключ-на-B>
# {"errorCode":"NODE_UNAVAILABLE", ...}

get --key <ключ-на-A>
# работает нормально
```

Поднимаем Node B обратно (`java -jar … node B 9012`). Через ≤5 с:

```
listNodes
# B alive=true
```

Однако данные потеряны (in-memory): GET к "ключам B" вернёт `KEY_NOT_FOUND`.

В нашем тесте при 100 ключах и стратегии CH V=150 после падения B:
* `OK = 60` (живые A и C)
* `NODE_UNAVAILABLE = 40` (бывшие на B)

---

## Полезные команды для отладки

```
clusterInfo            # стратегия + узлы + параметры
clusterDump            # содержимое всех узлов
dump --target A        # содержимое одного узла
ringInfo               # позиции на кольце (consistent_hashing)
```
