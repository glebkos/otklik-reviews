"""Проверки внутри api1. Доступ к Docker из приложения не нужен."""
from contextlib import ExitStack
import json
import sys
from time import monotonic, sleep

from pymongo import MongoClient, ReadPreference
from pymongo.errors import PyMongoError
from pymongo.uri_parser import parse_uri

from app.db import URI, db

MEMBERS = ("mongo", "mongo2", "mongo3")
HOSTS = {f"{name}:27017" for name in MEMBERS}


def configuration(node):
    config = node.admin.command("replSetGetConfig")["config"]
    members = config["members"]
    votes = {item["host"]: item.get("votes", 1) for item in members}
    if (config["_id"] != "rs0" or set(votes) != HOSTS or any(v != 1 for v in votes.values())
            or any(item.get("arbiterOnly") for item in members)):
        raise RuntimeError("Ожидались три голосующих узла rs0 с данными")
    return {"name": config["_id"], "votes": votes}


def roles(nodes):
    result = {}
    for name, node in nodes.items():
        hello = node.admin.command("hello")
        if not all(hello.get(key) for key in ("me", "setName", "hosts")):
            result[name] = "STARTING"
            continue
        if (hello.get("setName") != "rs0" or hello.get("me") != name + ":27017"
                or set(hello.get("hosts", [])) != HOSTS):
            raise RuntimeError(f"Неожиданная конфигурация rs0 у {name}")
        result[name] = ("PRIMARY" if hello.get("isWritablePrimary") else
                        "SECONDARY" if hello.get("secondary") else "STARTING")
    return result


def compare(node, pid, expected):
    # Прямое чтение локальной копии, включая отстающие secondary.
    store = node.get_database(db.name, read_preference=ReadPreference.SECONDARY_PREFERRED)
    product = store.products.find_one({"_id": pid})
    docs = list(store.reviews.find({"product_id": pid}, {"rating": 1}))
    actual = {doc["_id"]: doc["rating"] for doc in docs}
    if not product or actual != expected or product["review_count"] != len(expected):
        return False
    return product["rating_sum"] == sum(expected.values())


def inspect(request):
    if set(parse_uri(URI)["nodelist"]) != {(name, 27017) for name in MEMBERS}:
        raise RuntimeError("Нужен изолированный стенд a5replica")
    live = request["live"]
    if not live or not set(live) <= set(MEMBERS):
        raise ValueError("Недопустимый состав узлов")
    pid = request.get("product")
    if request.get("create"):
        db.products.insert_one({"_id": pid, "name": "Проверка отказа MongoDB",
                                "review_count": 0, "rating_sum": 0})
    with ExitStack() as stack:
        nodes = {name: stack.enter_context(MongoClient(
            name, directConnection=True, serverSelectionTimeoutMS=1200,
            connectTimeoutMS=1000, socketTimeoutMS=2500)) for name in live}
        deadline = monotonic() + request.get("timeout", 65)
        last = None
        while monotonic() < deadline:
            try:
                states = roles(nodes)
                last = states
                # При потере большинства ждём, пока бывший primary откажется от роли.
                target = int(len(live) >= 2)
                if (list(states.values()).count("PRIMARY") == target
                        and "STARTING" not in states.values()):
                    result = {"roles": states}
                    if request.get("config"):
                        result["config"] = configuration(nodes[live[0]])
                    if pid is None:
                        return result
                    checked = [name for name, node in nodes.items()
                               if compare(node, pid, request["expected"])]
                    if len(checked) == len(live):
                        return {**result, "verified": checked}
                    last = f"Сверены только {checked} из {live}"
            except PyMongoError as exc:
                last = str(exc)
            sleep(.25)
        raise TimeoutError(f"Не достигнуто требуемое состояние MongoDB. {last}")


if __name__ == "__main__":
    print(json.dumps(inspect(json.load(sys.stdin))))
