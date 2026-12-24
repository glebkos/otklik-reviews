"""Чтение отзывов и аналитики. MongoDB остаётся источником исходных данных."""

import os
from datetime import date

import httpx

INDEX = "reviews-v1"
client = httpx.Client(
    base_url=os.getenv("SEARCH_URL", "http://opensearch:9200"),
    timeout=httpx.Timeout(5, connect=2),
    trust_env=False,
)


class SearchUnavailable(RuntimeError):
    """Результат отсутствует или неполон из-за сбоя OpenSearch."""


def _search(body: dict) -> dict:
    try:
        response = client.post(f"/{INDEX}/_search", json=body)
        response.raise_for_status()
        result = response.json()
    except (httpx.HTTPError, ValueError) as exc:
        raise SearchUnavailable("Поиск временно недоступен") from exc
    if result.get("timed_out") or result.get("_shards", {}).get("failed"):
        raise SearchUnavailable("OpenSearch вернул неполные результаты")
    return result


def _filters(product_id: str) -> list[dict]:
    return [
        {"term": {"product_id": product_id}},
        {"term": {"status": "published"}},
    ]


def search_reviews(product_id: str, q: str | None = None, rating: int | None = None,
                   min_rating: int | None = None, max_rating: int | None = None,
                   page: int = 1, size: int = 10, sort: str = "newest") -> dict:
    low = 1 if min_rating is None else min_rating
    high = 5 if max_rating is None else max_rating
    if not 1 <= low <= high <= 5 or (rating is not None and not low <= rating <= high):
        raise ValueError("Оценка должна быть от 1 до 5 и попадать в заданный диапазон")
    if page < 1 or size < 1 or page * size > 10_000:
        raise ValueError("Нужна положительная страница в пределах первых 10 000 отзывов")
    if sort not in ("newest", "helpful"):
        raise ValueError("Сортировка должна быть newest или helpful")

    filters = _filters(product_id)
    if rating is not None:
        filters.append({"term": {"rating": rating}})
    elif low > 1 or high < 5:
        filters.append({"range": {"rating": {"gte": low, "lte": high}}})
    if q and q.strip():
        filters.append({"multi_match": {
            "query": q.strip(), "fields": ["title", "text"],
            "type": "cross_fields", "operator": "and",
        }})

    # ID однозначно определяет порядок даже при равенстве дат и числа голосов.
    order = [{"created_at": "desc"}, {"id": "asc"}]
    if sort == "helpful":
        order.insert(0, {"helpful": "desc"})
    hits = _search({
        "query": {"bool": {"filter": filters}}, "sort": order,
        "from": (page - 1) * size, "size": size, "track_total_hits": True,
        "_source": {"excludes": ["words"]},
    })["hits"]
    return {
        "items": [hit["_source"] for hit in hits["hits"]],
        "total": hits["total"]["value"], "page": page, "size": size,
    }


def analytics(product_id: str, start: date | None = None, end: date | None = None) -> dict:
    if start and end and start > end:
        raise ValueError("Начало периода должно быть не позднее его конца")
    filters = _filters(product_id)
    period = {}
    if start:
        period["gte"] = start.isoformat() + "T00:00:00.000Z"
    if end:
        period["lte"] = end.isoformat() + "T23:59:59.999Z"
    if period:
        filters.append({"range": {"created_at": period}})
    result = _search({
        "size": 0, "query": {"bool": {"filter": filters}},
        "aggs": {
            "days": {
                "date_histogram": {
                    "field": "created_at", "calendar_interval": "day",
                    "time_zone": "UTC", "format": "yyyy-MM-dd", "min_doc_count": 1,
                },
                "aggs": {"mean": {"avg": {"field": "rating"}}},
            },
            "negative": {
                "filter": {"range": {"rating": {"lte": 2}}},
                "aggs": {"words": {"terms": {"field": "words", "size": 10}}},
            },
        },
    })["aggregations"]
    return {
        "days": [
            {"date": row["key_as_string"], "count": row["doc_count"],
             "average_rating": round(row["mean"]["value"], 2)}
            for row in result["days"]["buckets"]
        ],
        "words": [
            {"word": row["key"], "count": row["doc_count"]}
            for row in result["negative"]["words"]["buckets"]
        ],
    }
