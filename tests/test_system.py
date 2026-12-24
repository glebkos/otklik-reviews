"""Приёмочные проверки A5 на настоящем стенде. Запуск из сети Compose.

Каждая проверка создаёт собственный товар. Существующие записи не меняются.
Для запуска вне Compose передайте BASE_URL, NODE_URLS (через запятую)
и настройки подключения к той же MongoDB, с которой работают узлы API.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from os import getenv
from threading import Barrier
from time import monotonic, sleep
from uuid import uuid4

import httpx
import pytest

from app.db import db, init_db

GATEWAY = getenv("BASE_URL", "http://gateway").rstrip("/")
NODES = [s.strip().rstrip("/") for s in getenv(
    "NODE_URLS", ",".join(f"http://api{i}:8000" for i in range(1, 5))
).split(",")]


@pytest.fixture(scope="session")
def client():
    init_db()
    with httpx.Client(base_url=GATEWAY, timeout=40, trust_env=False,
                      limits=httpx.Limits(max_connections=120)) as session:
        yield session


@pytest.fixture(scope="session")
def users(client):
    prefix = uuid4().hex[:10]
    ids = [f"u{prefix}{i}" for i in range(100)]
    db.users.insert_many([{"_id": uid, "name": f"Тестовый автор {i}"}
                          for i, uid in enumerate(ids)])
    return ids


def new_product():
    pid = "p" + uuid4().hex[:16]
    db.products.insert_one({"_id": pid, "name": f"Тест {pid}",
                            "review_count": 0, "rating_sum": 0})
    return pid


@pytest.fixture
def product(client):
    return new_product()


def ok(response):
    assert response.is_success, (response.request.url, response.status_code, response.text[:500])
    return response.json()


def review(uid, rating=5, title="Проверка", text="Нравится"):
    return {"user_id": uid, "rating": rating, "title": title, "text": text}


def path(pid):
    return f"/api/products/{pid}/reviews"


def summary(client, pid):
    return ok(client.get(f"/api/products/{pid}/summary"))


def wait_for(fetch, ready, seconds=5):
    """Учитываем задержку индексации, но не скрываем ошибки HTTP."""
    deadline = monotonic() + seconds
    while True:
        data = fetch()
        if monotonic() > deadline:
            pytest.fail(f"Превышен срок {seconds} с. Последний результат: {str(data)[:500]}")
        if ready(data):
            return data
        sleep(0.075)


def test_f1_create_and_validate(client, users, product):
    url = path(product)
    body = review(users[0])
    saved = ok(client.post(url, json=body))
    assert saved["id"] and saved["status"] == "published"
    assert datetime.fromisoformat(saved["created_at"])
    assert all(saved[k] == v for k, v in body.items())
    assert saved["product_id"] == product
    for change in ({"rating": 0}, {"rating": 6}, {"text": ""}, {"title": ""},
                   {"text": "я" * 4001}, {"title": "я" * 151}):
        assert client.post(url, json=body | change).status_code == 422
    assert client.post(url, json=review("u" + uuid4().hex[:16])).status_code == 404
    assert client.post(path("p" + uuid4().hex[:16]), json=body).status_code == 404
    assert db.reviews.count_documents({"product_id": product}) == 1
    result = summary(client, product)
    assert (result["review_count"], result["average_rating"]) == (1, 5)


def test_f2_pagination_filter_and_order(client, product, users):
    url = path(product)
    rows = [ok(client.post(url, json=review(users[i], 3 + i % 2))) for i in range(12)]
    first = wait_for(lambda: ok(client.get(url, params={"page": 1, "size": 10})),
                     lambda r: r["total"] == 12)
    second = ok(client.get(url, params={"page": 2, "size": 10}))
    assert (len(first["items"]), len(second["items"])) == (10, 2)
    all_items = first["items"] + second["items"]
    assert {r["id"] for r in all_items} == {r["id"] for r in rows}
    dates = [datetime.fromisoformat(r["created_at"]) for r in all_items]
    assert dates == sorted(dates, reverse=True)
    filtered = ok(client.get(url, params={"rating": 4}))
    assert filtered["total"] == 6 and all(r["rating"] == 4 for r in filtered["items"])


def test_f3_summary_and_visibility(client, product, users):
    empty = summary(client, product)
    assert empty["review_count"] == 0 and empty["average_rating"] is None
    # Скрытый отзыв не проходит через публичный API и не участвует в сводке.
    rid = uuid4().hex
    db.reviews.insert_one({"_id": rid, "product_id": product, **review(users[3], 1),
                           "status": "hidden", "created_at": datetime.now(timezone.utc),
                           "helpful": 0, "unhelpful": 0, "version": 1})
    db.outbox.insert_one({"_id": rid, "version": 1})
    for i, score in enumerate((5, 4, 3)):
        ok(client.post(path(product), json=review(users[i], score)))
    result = summary(client, product)
    assert (result["review_count"], result["rating_sum"], result["average_rating"]) == (3, 12, 4)
    page = wait_for(lambda: ok(client.get(path(product))),
                    lambda r: r["total"] == 3 and db.outbox.find_one({"_id": rid}) is None)
    assert all(row["id"] != rid for row in page["items"])


def test_f4_n5_full_text_and_index_delay(client, product, users):
    url = path(product)
    samples = [(1, "Батарея", "Разряжается"), (2, "Питание", "Слабая батарея"),
               (5, "Батарея", "Отличная"), (1, "Звук", "Тихий")]
    ok(client.post(path(new_product()), json=review(users[0], 1, "Батарея")))
    entries = [ok(client.post(url, json=review(users[i], *row))) for i, row in enumerate(samples)]
    wait_for(lambda: ok(client.get(url)), lambda r: r["total"] == 4, seconds=5)
    found = ok(client.get(url, params={"min_rating": 1, "max_rating": 2, "q": "батарея"}))
    assert {r["id"] for r in found["items"]} == {r["id"] for r in entries[:2]}


def test_f5_feedback_changes_and_sorting(client, product, users):
    url = path(product)
    rid = ok(client.post(url, json=review(users[0])))["id"]
    ok(client.post(url, json=review(users[1])))
    for vote, expected in [(True, (1, 0)), (True, (1, 0)), (False, (0, 1)), (True, (1, 0))]:
        r = ok(client.post(f"/api/reviews/{rid}/feedback",
                           json={"user_id": users[2], "helpful": vote}))
        assert (r["helpful"], r["unhelpful"]) == expected
    page = wait_for(lambda: ok(client.get(url, params={"sort": "helpful"})),
                    lambda r: r["total"] == 2 and r["items"][0]["helpful"] == 1)
    assert page["items"][0]["id"] == rid


def test_f6_analytics(client, users, product):
    samples = [(1, "Экран"), (2, "Экран"), (1, "Звук"), (4, "Звук")]
    rows = [ok(client.post(path(product), json=review(users[i], score, text=text)))
            for i, (score, text) in enumerate(samples)]
    dates = [row["created_at"][:10] for row in rows]
    url = f"/api/products/{product}/analytics"
    params = {"start": min(dates), "end": max(dates)}
    res = wait_for(lambda: ok(client.get(url, params=params)),
                   lambda r: sum(day["count"] for day in r["days"]) == len(rows))
    for day in res["days"]:
        ratings = [row["rating"] for row in rows if row["created_at"][:10] == day["date"]]
        assert day["count"] == len(ratings)
        assert day["average_rating"] == pytest.approx(sum(ratings) / len(ratings), abs=.01)
    counts = {item["word"]: item["count"] for item in res["words"]}
    assert counts["экран"] == 2 and counts["звук"] == 1
    old = ok(client.get(url, params={"start": "2000-01-01", "end": "2000-01-01"}))
    assert all(day["count"] == 0 for day in old["days"]) and not old["words"]


def test_n2_concurrent_updates(client, product, users):
    assert len(NODES) == 4
    barrier = Barrier(100, timeout=20)

    def write(i):
        body = review(users[i], 1 + i % 5)
        barrier.wait()
        r = client.post(NODES[i % 4] + path(product), json=body)
        return ok(r)["id"], r.headers["X-Node-ID"]

    with ThreadPoolExecutor(max_workers=100) as pool:
        results = list(pool.map(write, range(100)))
    assert len({node for _, node in results}) == 4
    stored = list(db.reviews.find({"product_id": product}, {"rating": 1}))
    assert len(stored) == 100 and sum(r["rating"] for r in stored) == 300
    assert {r["_id"] for r in stored} == {rid for rid, _ in results}
    result = summary(client, product)
    assert (result["review_count"], result["rating_sum"], result["average_rating"]) == (100, 300, 3)


def test_n3_idempotency(client, product, users):
    headers = {"Idempotency-Key": uuid4().hex}
    ids = {ok(client.post(NODES[i % 4] + path(product), headers=headers,
                          json=review(users[0])))["id"] for i in range(10)}
    assert len(ids) == 1
    assert client.post(path(product), headers=headers, json=review(users[0], 2)).status_code == 409
    assert summary(client, product)["review_count"] == 1
    assert db.reviews.count_documents({"product_id": product}) == 1


def test_n4_cross_node_cache(client, product, users):
    url = f"/api/products/{product}/summary"
    first = client.get(NODES[0] + url)
    assert ok(first)["review_count"] == 0 and first.headers["X-Cache"] == "MISS"
    assert all(client.get(node + url).headers["X-Cache"] == "HIT" for node in NODES)
    ok(client.post(NODES[1] + path(product), json=review(users[0], 4)))
    expected = db.products.find_one({"_id": product})
    wait_for(lambda: [ok(client.get(node + url)) for node in NODES],
             lambda rows: all(row["review_count"] == expected["review_count"] == 1
                              and row["rating_sum"] == expected["rating_sum"] == 4
                              and row["average_rating"] == 4 for row in rows), seconds=2)
    direct = client.get(url, params={"cache": "false"})
    assert ok(direct)["average_rating"] == 4 and direct.headers["X-Cache"] == "BYPASS"


def test_product_cache_across_nodes(client, product, users):
    url = f"/api/products/{product}"
    first = client.get(NODES[0] + url)
    card = ok(first)
    assert first.headers["X-Cache"] == "MISS"
    assert card == {"id": product, "name": f"Тест {product}", "review_count": 0, "rating_sum": 0}
    hit = client.get(NODES[1] + url)
    assert ok(hit) == card and hit.headers["X-Cache"] == "HIT"
    assert summary(client, product)["review_count"] == 0
    ok(client.post(NODES[2] + path(product), json=review(users[0], 3)))
    fresh = client.get(NODES[3] + url)
    assert fresh.headers["X-Cache"] == "MISS"
    assert ok(fresh) == card | {"review_count": 1, "rating_sum": 3}
    updated = client.get(NODES[0] + url + "/summary")
    assert updated.headers["X-Cache"] == "MISS" and ok(updated)["average_rating"] == 3


def test_product_and_summary_bypass(client, product):
    url = f"/api/products/{product}"
    # Прямое изменение в MongoDB имитирует пропущенную инвалидацию.
    initial = ok(client.get(url))
    db.products.update_one({"_id": product}, {"$set": {"name": "Новое название"}})
    for endpoint in (url + "/summary", url):
        direct = client.get(endpoint, params={"cache": "false"})
        assert direct.headers["X-Cache"] == "BYPASS" and ok(direct)["name"] == "Новое название"
    # Чтение в обход кэша не меняет ни документ, ни сводку.
    derived = client.get(url + "/summary")
    assert derived.headers["X-Cache"] == "MISS" and ok(derived)["name"] == initial["name"]
    assert ok(client.get(url)) == initial


def test_product_cache_shared_with_search_and_analytics(client, product):
    url = f"/api/products/{product}"
    ok(client.get(NODES[0] + url + "/reviews"))
    assert client.get(NODES[1] + url).headers["X-Cache"] == "HIT"
    other = f"/api/products/{new_product()}"
    ok(client.get(NODES[2] + other + "/analytics"))
    assert client.get(NODES[3] + other).headers["X-Cache"] == "HIT"


def test_catalog_cache_and_limits(client):
    url = "/api/products"
    direct = client.get(url, params={"cache": "false", "limit": 1000})
    expected = ok(direct)["items"]
    assert direct.headers["X-Cache"] == "BYPASS"
    assert expected and all(set(item) == {"id", "name"} for item in expected)
    small = client.get(NODES[0] + url, params={"limit": 3})
    assert ok(small)["items"] == expected[:3]
    full = client.get(NODES[1] + url, params={"limit": 1000})
    assert full.headers["X-Cache"] == "HIT" and ok(full)["items"] == expected
    assert client.get(url, params={"limit": 1001}).status_code == 422
