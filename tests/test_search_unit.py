"""Проверки контракта OpenSearch без подключений к базе и поисковому серверу."""

import json
from datetime import date, datetime, timezone
from unittest.mock import Mock

import httpx
import pytest
from pymongo import DeleteOne

from app import search, worker


def review(rid="r1"):
    return {
        "_id": rid, "product_id": "p1", "user_id": "u1", "rating": 2,
        "title": "Дисплей", "text": "Экран, экран. Это звук!",
        "created_at": datetime(2026, 12, 20, 15, 45, tzinfo=timezone.utc),
        "status": "published", "version": 2, "helpful": 1, "unhelpful": 0,
    }


def test_document_hides_internal_fields():
    doc = worker.document(dict(review(), private_key="secret"))
    assert doc["words"] == ["звук", "экран"]
    assert doc["created_at"] == "2026-12-20T15:45:00.000+00:00"
    assert "private_key" not in doc and "version" not in doc
    assert "words" not in worker.document(dict(review(), rating=4))


def test_stable_order_and_visibility(monkeypatch):
    send = Mock(return_value={"hits": {"hits": [], "total": {"value": 0}}})
    monkeypatch.setattr(search, "_search", send)
    search.search_reviews("p1", q="экран", max_rating=2, sort="helpful", page=3, size=5)
    req = send.call_args.args[0]
    filters = req["query"]["bool"]["filter"]
    assert {"term": {"status": "published"}} in filters
    assert {"term": {"product_id": "p1"}} in filters
    assert {"range": {"rating": {"gte": 1, "lte": 2}}} in filters
    assert req["from"] == 10
    assert req["sort"] == [{"helpful": "desc"}, {"created_at": "desc"}, {"id": "asc"}]


def test_invalid_ranges():
    with pytest.raises(ValueError):
        search.search_reviews("p1", min_rating=5, max_rating=3)
    with pytest.raises(ValueError):
        search.analytics("p1", date(2026, 12, 2), date(2026, 12, 1))


def test_inclusive_utc_dates(monkeypatch):
    fake = {"days": {"buckets": []}, "negative": {"words": {"buckets": []}}}
    send = Mock(return_value={"aggregations": fake})
    monkeypatch.setattr(search, "_search", send)
    day = date(2026, 12, 20)
    assert search.analytics("p1", day, day) == {"days": [], "words": []}
    period = send.call_args.args[0]["query"]["bool"]["filter"][-1]["range"]["created_at"]
    assert period == {"gte": "2026-12-20T00:00:00.000Z", "lte": "2026-12-20T23:59:59.999Z"}


def test_only_confirmed_versions_leave_outbox(monkeypatch):
    db = Mock()
    db.outbox.find.return_value.limit.return_value = [
        {"_id": "r1", "version": 2}, {"_id": "r2", "version": 2},
    ]
    db.reviews.find.return_value = [review("r1"), review("r2")]
    monkeypatch.setattr(worker, "db", db)

    def handle(request):
        lines = [json.loads(line) for line in request.content.splitlines()]
        assert lines[0]["index"] == {"_id": "r1", "version": 2, "version_type": "external_gte"}
        return httpx.Response(200, json={"items": [
            {"index": {"_id": "r1", "status": 201}},
            {"index": {"_id": "r2", "status": 429}},
        ]})

    with httpx.Client(transport=httpx.MockTransport(handle), base_url="http://test") as client:
        monkeypatch.setattr(worker, "client", client)
        with pytest.raises(search.SearchUnavailable):
            worker.process_batch()
    db.outbox.bulk_write.assert_called_once_with([DeleteOne({"_id": "r1", "version": 2})], ordered=False)
