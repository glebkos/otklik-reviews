"""Повторяемая инициализация. Существующие товары и отзывы сохраняются."""
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from time import monotonic, sleep
from random import Random
import os

from pymongo import MongoClient, UpdateOne
from pymongo.errors import AutoReconnect, OperationFailure
from pymongo.uri_parser import parse_uri

from app.db import URI, client, db, init_db
from app.worker import ensure_index, process_batch
from app.search import client as search, INDEX

TYPES = ["Беспроводные наушники", "Компактная колонка", "Портативная акустика",
         "Игровая гарнитура", "Спортивные наушники", "Умная колонка"]
NAMES = ["Nord", "Flux", "Luna", "Solo", "Grid", "Flow", "Echo", "Lite"]
NOTES = {
    5: [("Чёткий звук", "Слышу даже тихие партии гитары. Ничего не шипит на паузах."),
        ("Хватает на дорогу", "Батарея выдержала перелёт и ещё два часа в поезде."),
        ("Можно брать в поездку", "Легко помещаются в сумку и быстро подключаются к телефону."),
        ("Быстрое подключение", "Достал из коробки и сразу подключил к ноутбуку. Звук объёмный.")],
    4: [("Приятный бас", "На средней громкости звук отличный. Кнопки поначалу показались тугими."),
        ("На каждый день", "Соединение стабильное даже в метро. Хотелось бы кабель подлиннее."),
        ("Хорошее качество", "Аккуратная сборка и понятная инструкция. Заряжается чуть дольше, чем ожидал.")],
    3: [("Нужно настроить", "Вокал звучал глухо, но после настройки эквалайзера стало лучше."),
        ("Есть вопросы", "Звук нормальный, а батарея садится заметно быстрее обещанного.")],
    2: [("Обрывается связь", "Иногда пропадает звук, если отойти в соседнюю комнату."),
        ("Быстро разряжается", "Батарея не держит заряд. Приходится носить с собой кабель.")],
    1: [("Проблема с зарядкой", "Через неделю батарея перестала заряжаться. Оформил возврат."),
        ("Появился треск", "На высокой громкости слышен треск, звук иногда пропадает.")],
}


def initialize(nodes, hosts):
    # Потеря тома первого узла не означает, что весь набор новый.
    existing = False
    for node in nodes:
        try:
            node.admin.command("replSetGetStatus")
        except OperationFailure as exc:
            if exc.code == 94:  # NotYetInitialized
                continue
            raise
        existing = True
        config = node.admin.command("replSetGetConfig")["config"]
        members = config["members"]
        if (config["_id"] != "rs0" or {m["host"] for m in members} != set(hosts)
                or any(m.get("arbiterOnly") or m.get("votes", 1) != 1 for m in members)):
            raise RuntimeError("Состав MongoDB отличается от ожидаемого. Конфигурация сохранена.")
    if not existing:
        print("replSetInitiate rs0, участники:", ", ".join(hosts), flush=True)
        nodes[0].admin.command("replSetInitiate", {
            "_id": "rs0", "members": [{"_id": i, "host": host} for i, host in enumerate(hosts)]
        })
    else:
        print("Проверен существующий rs0, участники:", ", ".join(hosts), flush=True)


def ready():
    hosts = [f"{host}:{port}" for host, port in parse_uri(URI)["nodelist"]]
    with ExitStack() as stack:
        if len(hosts) == 1:
            hosts = [os.getenv("MONGO_MEMBER", "mongo:27017")]
            targets = [os.getenv("MONGO_BOOTSTRAP", "mongodb://mongo:27017/?directConnection=true")]
        else:
            targets = [f"mongodb://{host}/?directConnection=true" for host in hosts]
        nodes = [stack.enter_context(MongoClient(url, serverSelectionTimeoutMS=5000)) for url in targets]
        initialize(nodes, hosts)

    deadline = monotonic() + 120
    expected = ["PRIMARY"] + ["SECONDARY"] * (len(hosts) - 1)
    while monotonic() < deadline:
        try:
            status = client.admin.command("replSetGetStatus")
            if sorted(m["stateStr"] for m in status["members"]) == expected:
                print("replSetGetStatus:", {m["name"]: m["stateStr"] for m in status["members"]})
                return
        except AutoReconnect:
            pass
        sleep(.5)
    raise RuntimeError(f"За 120 с MongoDB не достигла состояния {expected}")


def batch(start, now, count=20):
    products, reviews = [], []
    for i in range(start, start + count):
        pid = f"p{i}"
        if db.products.find_one({"_id": pid}, {"_id": 1}):
            continue
        rng = Random(i)
        name = f"{TYPES[(i-1) % 6]} {NAMES[(i-1) % 8]} {i:02d}"
        values = rng.choices([1, 2, 3, 4, 5], weights=[3, 6, 12, 31, 48], k=50)
        if i == 1:
            values[:6] = [5, 4, 2, 5, 3, 4]
        products.append({"_id": pid, "position": i, "name": name,
                         "review_count": len(values), "rating_sum": sum(values)})
        for j, r in enumerate(values):
            title, text = NOTES[r][(j // 2) % len(NOTES[r])] if i == 1 else rng.choice(NOTES[r])
            reviews.append({
                "_id": f"seed-{i}-{j}", "product_id": pid, "user_id": f"u{(i*53+j)%5000+1}",
                "rating": r, "title": title, "text": text, "status": "published",
                "created_at": now - timedelta(hours=13*j+1, minutes=rng.randint(0, 59)),
                "helpful": 0, "unhelpful": 0, "version": 1,
            })
    if not products:
        return

    def create(s):
        db.products.insert_many(products, session=s)
        db.reviews.insert_many(reviews, session=s)
        db.outbox.insert_many([{"_id": r["_id"], "version": 1} for r in reviews], session=s)

    with client.start_session() as session:
        session.with_transaction(create)


def main():
    ready()
    init_db()
    db.products.create_index("position")
    db.users.bulk_write([UpdateOne({"_id": f"u{i}"}, {"$setOnInsert": {"name": f"Автор {i}"}},
                                   upsert=True) for i in range(1, 5001)], ordered=False)
    now = datetime.now(timezone.utc)
    total = int(os.getenv("SEED_PRODUCTS", "1000"))
    for i in range(1, total + 1, 20):
        batch(i, now, min(20, total + 1 - i))
    print("Содержимое MongoDB:", db.products.count_documents({}), "товаров,",
          db.users.count_documents({}), "авторов,", db.reviews.count_documents({}), "отзывов")
    ensure_index()
    while process_batch(1000):
        pass
    search.post(f"/{INDEX}/_refresh", timeout=30).raise_for_status()
    if search.get(f"/{INDEX}/_count").json()["count"] != db.reviews.count_documents({}):
        # Пересоздание потерянного индекса из MongoDB, в том числе после потери тома.
        jobs = []
        for row in db.reviews.find({}, {"version": 1}):
            jobs.append(UpdateOne({"_id": row["_id"]}, {"$max": {"version": row["version"]}}, upsert=True))
            if len(jobs) == 1000:
                db.outbox.bulk_write(jobs, ordered=False)
                jobs.clear()
        if jobs:
            db.outbox.bulk_write(jobs, ordered=False)
        while process_batch(1000):
            pass
        search.post(f"/{INDEX}/_refresh", timeout=30).raise_for_status()
    print("В OpenSearch", search.get(f"/{INDEX}/_count").json()["count"], "отзывов")


if __name__ == "__main__":
    main()
