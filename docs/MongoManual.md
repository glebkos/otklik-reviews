# MongoDB · ручная проверка в терминале

[К автоматическому сценарию](MongoDB.md) · [К результатам](../results/README.md)

В отчёте приведён автоматический опыт. Ниже — самостоятельная проверка тех же отказов на товаре `p1`. Она добавит отзывы на тестовую витрину. Выполняйте блоки по очереди в одном окне zsh из корня проекта. Дождитесь успешного завершения каждого блока. При ошибке остановитесь и проверьте текущие роли. Не запускайте `demo` или `test` одновременно с ручной проверкой.

## 1. Покажите, что три узла входят в один набор

Откройте Docker Desktop. Если работает обычный проект, выполните `docker compose stop`. Если стенд с тремя узлами уже запущен через `python3 scripts/replica.py up`, пропустите первую строку. Функция `a5compose` сокращает команду Compose с именем проекта и обоими файлами конфигурации.

```sh
python3 scripts/replica.py up
a5compose() { docker compose -p a5replica -f compose.yaml -f compose.replica.yaml "$@"; }
a5compose exec -T mongo mongosh --quiet --eval 'printjson(rs.conf().members.map(m => [m.host, m.votes]))'
a5compose exec -T mongo mongosh --quiet --eval 'const s = rs.status(); print(s.set); printjson(s.members.map(m => [m.name, m.stateStr]))'
```

Первая проверка показывает адреса трёх участников и их голоса. Вторая показывает имя набора `rs0` и текущие роли. Дождитесь одного `PRIMARY` и двух `SECONDARY`. Роль каждого контейнера может измениться.

## 2. Подготовьте запросы

`a5role` спрашивает у MongoDB имя работающего участника с указанной ролью. `a5check` отправляет отзыв с оценкой 5 и читает сводку без кэша. На каждый этап отведён свой ключ операции. Повтор успешной публикации с тем же номером в этом сеансе не добавит дубликат. Команду `a5check 4` выполняйте только при потере большинства. При повторе после восстановления она создаст новый отзыв.

```sh
a5role() {
  a5compose exec -T api1 python -c '
import sys
from app.db import client
members = client.admin.command("replSetGetStatus")["members"]
print(next(m["name"].split(":")[0] for m in members
           if m["health"] == 1 and m["stateStr"] == sys.argv[1]))' "$1"
}
base="http://$(a5compose port gateway 80)/api/products/p1"
run_id=$(python3 -c 'import uuid; print(uuid.uuid4().hex)')
a5check() {
  curl -siS "$base/reviews" -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $run_id-$1" \
    -d '{"user_id":"u1","rating":5,"title":"Проверка MongoDB","text":"Ручной опыт"}'
  echo
  curl -siS "$base/summary?cache=false"
  echo
}
a5check 1
```

Запишите `id` первого отзыва и `review_count` из сводки. Ожидаются HTTP 201, HTTP 200 и заголовок `X-Cache: BYPASS`.

## 3. Остановите вторичный узел, затем верните его

Начиная с этого шага, выполняйте **по одной строке**. Если команда `status` завершается ошибкой, часть после `&&` не выполняется. Прежде чем переходить к следующей строке, повторите строку `status && a5check …` и проверьте ответы. Если один из узлов неожиданно выключен, остановите эксперимент.

```sh
secondary=$(a5role SECONDARY) && a5compose stop -t 20 "$secondary"
python3 scripts/replica.py status && a5check 2
a5compose start "$secondary"
python3 scripts/replica.py status
```

При двух узлах ожидаются 201 и 200. После запуска дождитесь трёх участников. Если выборы или синхронизация ещё идут, повторите только `python3 scripts/replica.py status` до появления ожидаемых ролей.

## 4. Остановите ведущий узел

```sh
old=$(a5role PRIMARY) && a5compose stop -t 20 "$old"
python3 scripts/replica.py status && a5check 3
```

Сравните имя остановленного контейнера с новым `PRIMARY`. Оставшаяся пара выбирает ведущего. После выборов оба запроса снова должны пройти.

## 5. Оставьте один узел

```sh
other=$(a5role SECONDARY) && a5compose stop -t 20 "$other"
python3 scripts/replica.py status && a5check 4
```

Дождитесь единственного `SECONDARY`. Ожидаются два ответа 503. Если `status` завершился ошибкой, дождитесь устойчивого состояния и повторите проверку ролей до отправки запросов. Один голос из трёх не даёт большинства. Приложению нужен ведущий для чтения сводки и проверки автора перед записью.

## 6. Верните оба узла и проверьте данные

```sh
a5compose start "$other"
python3 scripts/replica.py status && a5check 5
a5compose start "$old"
python3 scripts/replica.py status && a5check 6
```

Убедитесь, что уже на двух узлах снова получены 201 и 200. При отсутствии других публикаций счётчик после шестой проверки должен быть на четыре больше значения после первой. Прочитайте отзывы этого опыта с каждой реплики напрямую.

```sh
a5compose exec -T api1 python - "$run_id" <<'PY'
import sys
from pymongo import MongoClient, ReadPreference
from app.db import db
keys = [f"{sys.argv[1]}-{i}" for i in range(1, 7)]
for host in ("mongo", "mongo2", "mongo3"):
    with MongoClient(host, directConnection=True, serverSelectionTimeoutMS=5000) as node:
        local = node.get_database(db.name, read_preference=ReadPreference.SECONDARY_PREFERRED)
        rows = local.reviews.find({"user_id": "u1", "request_key": {"$in": keys}})
        print(host, sorted((r["request_key"][-1], r["_id"], r["rating"]) for r in rows))
PY
```

На всех трёх узлах должны совпасть ID и оценки для шагов 1, 2, 3, 5 и 6. Первый ID должен совпасть с ответом API. Убедитесь, что записи шага 4 нет. Если реплика ещё догоняет ведущий узел, повторите только чтение.

Завершите работу командой `python3 scripts/replica.py stop`. Если показ прервался, эта команда также остановит весь тестовый стенд и сохранит тома.
