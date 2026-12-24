"""Индексатор. Для запуска из корня проекта — python -m app.worker."""

import json
import logging
import re
import time
from datetime import timezone

import httpx
from pymongo import DeleteOne
from pymongo.errors import PyMongoError

from app.db import db
from app.search import INDEX, SearchUnavailable, client

log = logging.getLogger("indexer")
STOP_WORDS = set((
    "для что это как нет при без был была было были так или его она они мне там "
    "все всё уже еще ещё очень только этот эта эти вот есть тоже даже после "
    "чтобы если чем когда меня мой нам тут from with the and"
).split())
INDEX_BODY = {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "1s"},
    "mappings": {
        "dynamic": "strict",
        "properties": {
            "id": {"type": "keyword"},
            "product_id": {"type": "keyword"},
            "user_id": {"type": "keyword"},
            "rating": {"type": "byte"},
            "status": {"type": "keyword"},
            "title": {"type": "text", "analyzer": "russian"},
            "text": {"type": "text", "analyzer": "russian"},
            "created_at": {"type": "date"},
            "helpful": {"type": "integer"},
            "unhelpful": {"type": "integer"},
            "words": {"type": "keyword"},
        },
    },
}


def ensure_index() -> None:
    check = client.head(f"/{INDEX}")
    if check.status_code != 404:
        check.raise_for_status()
        return
    result = client.put(f"/{INDEX}", json=INDEX_BODY, timeout=30)
    # Второй индексатор мог создать индекс между HEAD и PUT.
    if result.status_code == 400 and result.json()["error"]["type"] == "resource_already_exists_exception":
        return
    result.raise_for_status()


def document(review: dict) -> dict:
    # В индекс попадают только публичные поля. MongoDB по умолчанию отдаёт UTC без tzinfo.
    created = review["created_at"]
    if created.tzinfo is None:
        created = created.replace(tzinfo=timezone.utc)
    public = {key: review[key] for key in (
        "product_id", "user_id", "rating", "title", "text", "status", "helpful", "unhelpful",
    )}
    public["id"] = review["_id"]
    public["created_at"] = created.astimezone(timezone.utc).isoformat(timespec="milliseconds")
    # В частотах одно слово учитывается не более одного раза на отзыв.
    if review["rating"] <= 2:
        tokens = re.findall(r"[^\W\d_]{3,}", review["text"].lower())
        public["words"] = sorted(set(tokens) - STOP_WORDS)
    return public


def process_batch(batch_size: int = 500) -> int:
    jobs = {j["_id"]: j["version"] for j in db.outbox.find({}).limit(batch_size)}
    if not jobs:
        return 0
    lines, sent = [], []
    for review in db.reviews.find({"_id": {"$in": list(jobs)}}):
        rid, version = review["_id"], review["version"]
        if version != jobs[rid]:
            continue  # До чтения отзыва уже пришёл новый голос.
        # Повтор той же версии безвреден, а более старая не затрёт новую.
        lines.append(json.dumps({"index": {
            "_id": rid, "version": version, "version_type": "external_gte",
        }}))
        lines.append(json.dumps(document(review), ensure_ascii=False))
        sent.append((rid, version))
    if not sent:
        return 0
    result = client.post(
        f"/{INDEX}/_bulk", content=("\n".join(lines) + "\n").encode(),
        headers={"Content-Type": "application/x-ndjson"}, timeout=20,
    )
    result.raise_for_status()
    replies = result.json()["items"]
    done, failures = [], []
    for (rid, version), item in zip(sent, replies, strict=True):
        result = item["index"]
        if 200 <= result["status"] < 300 and result["_id"] == rid:
            # Удаляем только подтверждённую версию. Если запись изменилась во
            # время запроса, фильтр не затронет новое задание.
            done.append(DeleteOne({"_id": rid, "version": version}))
        else:
            failures.append(result.get("error", result["status"]))
    count = db.outbox.bulk_write(done, ordered=False).deleted_count if done else 0
    if failures:
        raise SearchUnavailable(f"Осталось ошибок в пакете: {len(failures)}. {failures[0]}")
    return count


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    delay = 0.5
    while True:
        try:
            ensure_index()
            log.info("Индекс %s доступен", INDEX)
            while True:
                if not process_batch():
                    time.sleep(0.2)
                delay = 0.5
        except (httpx.HTTPError, SearchUnavailable, PyMongoError, ValueError) as error:
            log.warning("Индексация приостановлена на %.1f с. %s", delay, error)
            time.sleep(delay)
            delay = min(4, delay * 2)


if __name__ == "__main__":
    main()
