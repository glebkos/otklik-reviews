"""Производная сводка не продлевает срок жизни данных из MongoDB."""
from contextlib import nullcontext
from unittest.mock import Mock

from fastapi import Response

from app import main


def test_summary_expires_with_original_product(monkeypatch):
    # Таблицы намеренно не удаляют ключи, моделируем запаздывание очистки TTL.
    class Map(dict):
        def set(self, key, value, ttl):
            assert 0 < ttl <= main.PRODUCT_TTL
            self[key] = value

    for table in ("products", "summaries"):
        monkeypatch.setattr(main.app.state, table, Map(), raising=False)
    monkeypatch.setattr(main, "lock", lambda key: nullcontext())
    clock = 100.0
    monkeypatch.setattr(main, "time", lambda: clock)
    store = Mock()
    monkeypatch.setattr(main, "db", store)
    store.products.find_one.side_effect = [
        {"_id": "p1", "name": "Товар", "review_count": 1, "rating_sum": 3},
        {"_id": "p1", "name": "Товар", "review_count": 2, "rating_sum": 8},
    ]

    assert main.product_card("p1", Response())["review_count"] == 1
    clock += 1.7
    assert main.summary("p1", Response())["average_rating"] == 3
    assert store.products.find_one.call_count == 1
    clock += .31
    response = Response()
    assert main.summary("p1", response)["average_rating"] == 4
    assert response.headers["X-Cache"] == "MISS"
    assert store.products.find_one.call_count == 2
