"""Сервис отзывов. Все экземпляры используют общие MongoDB и Hazelcast."""
import json
import os
import logging
from contextlib import asynccontextmanager, contextmanager, nullcontext
from datetime import date, datetime, timezone
from math import ceil
from time import time
from typing import Literal
from uuid import uuid4

import hazelcast
from hazelcast.errors import HazelcastError
import httpx
from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, StrictBool
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError, PyMongoError

from app.db import client, db
from app.search import analytics, search_reviews, SearchUnavailable

PRODUCT_TTL = 2
CATALOG_TTL = 30
CATALOG_LIMIT = 1000
NODE = os.getenv("NODE_ID", "local")
log = logging.getLogger("uvicorn.error")


@asynccontextmanager
async def lifespan(api):
    hz = hazelcast.HazelcastClient(
        cluster_name="a5", cluster_members=[os.getenv("HAZELCAST_ADDRESS", "hazelcast:5701")],
        smart_routing=False, cluster_connect_timeout=45, invocation_timeout=15)
    api.state.products = hz.get_map("products").blocking()
    api.state.catalog = hz.get_map("catalog").blocking()
    api.state.summaries = hz.get_map("summaries").blocking()
    api.state.locks = hz.get_map("write-locks").blocking()
    try:
        yield
    finally:
        hz.shutdown()
        client.close()


app = FastAPI(title="Отзывы и рейтинги • A5", version="1.0", lifespan=lifespan)
app.mount("/static", StaticFiles(directory="app/static"), name="static")


@app.middleware("http")
async def node_header(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Node-ID"] = NODE
    response.headers["Cache-Control"] = "no-store"
    return response


@app.exception_handler(HazelcastError)
@app.exception_handler(PyMongoError)
@app.exception_handler(httpx.HTTPError)
@app.exception_handler(SearchUnavailable)
async def unavailable(request: Request, exc):
    log.warning("Зависимость недоступна: %s", type(exc).__name__)
    return JSONResponse({"detail": "Сервис временно недоступен. Повторите запрос."}, 503)


@app.get("/", include_in_schema=False)
def index():
    return FileResponse("app/static/index.html")


@app.get("/health")
def health():
    return {"node": NODE, "ok": True}


class ReviewIn(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    user_id: str = Field(min_length=1, max_length=100)
    rating: int = Field(strict=True, ge=1, le=5)
    title: str = Field(min_length=1, max_length=150)
    text: str = Field(min_length=1, max_length=4000)


class Vote(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    user_id: str = Field(min_length=1, max_length=100)
    helpful: StrictBool


@contextmanager
def lock(key):
    # Захват и снятие выполняются одним потоком. Аренда ограничивает время
    # ожидания в случае аварии процесса. Целостность записи защищает транзакция.
    locks = app.state.locks
    if not locks.try_lock(key, lease_time=25, timeout=12):
        raise HTTPException(503, "Не удалось получить блокировку. Повторите запрос.")
    try:
        yield
    finally:
        try:
            locks.unlock(key)
        except HazelcastError:
            # Состояние MongoDB уже определено. Освобождение по аренде — запасной путь.
            log.warning("Не удалось снять блокировку, ожидаем окончания аренды")


def cached(bucket, key, lock_key, load, cache, response=None):
    """Загрузчик возвращает данные и общий для производных значений срок годности."""
    def result(entry, status):
        if response is not None:
            response.headers["X-Cache"] = status
        return entry

    def lookup():
        raw = bucket.get(key)
        if raw is not None:
            entry = json.loads(raw)
            if isinstance(entry, list) and entry[1] > time():
                return entry

    if not cache:
        return result(load(), "BYPASS")
    if entry := lookup():
        return result(entry, "HIT")

    # При построении сводки блокировка товара уже удерживается вызывающим кодом.
    with lock(lock_key) if lock_key else nullcontext():
        if lock_key and (entry := lookup()):
            return result(entry, "HIT")
        entry = load()
        remaining = entry[1] - time()
        if remaining > 0:
            bucket.set(key, json.dumps(entry, ensure_ascii=False), ttl=ceil(remaining))
        return result(entry, "MISS")


def product(pid, cache=True, response=None, *, locked=False):
    def load():
        expires = time() + PRODUCT_TTL
        doc = db.products.find_one({"_id": pid})
        if not doc:
            raise HTTPException(404, "Товар не найден")
        return doc, expires

    return cached(app.state.products, pid, None if locked else "product:" + pid,
                  load, cache, response)


def check_author(uid):
    if not db.users.find_one({"_id": uid}, {"_id": 1}):
        raise HTTPException(404, "Автор не найден")


def public(r):
    return {"id": r["_id"], **{k: r[k] for k in (
        "product_id", "user_id", "rating", "title", "text", "created_at",
        "status", "helpful", "unhelpful")}}


@app.get("/api/products")
def products(response: Response, limit: int = Query(default=30, ge=1, le=CATALOG_LIMIT),
             cache: bool = True):
    def load():
        # Рейтинг не входит в каталог. Один запрос обслуживает все значения limit.
        expires = time() + CATALOG_TTL
        cursor = db.products.find({"position": {"$exists": True}}, {"name": 1})
        rows = cursor.sort("position").limit(CATALOG_LIMIT if cache else limit)
        return [{"id": p["_id"], "name": p["name"]} for p in rows], expires

    items, _ = cached(app.state.catalog, "items", "catalog", load, cache, response)
    return {"items": items[:limit]}


@app.get("/api/products/{pid}")
def product_card(pid: str, response: Response, cache: bool = True):
    doc, _ = product(pid, cache, response)
    return {"id": pid, "name": doc["name"], "review_count": doc["review_count"],
            "rating_sum": doc["rating_sum"]}


@app.get("/api/products/{pid}/summary")
def summary(pid: str, response: Response, cache: bool = True):
    def load():
        # Сводка истекает одновременно с исходным документом, даже на попадании.
        doc, expires = product(pid, cache, locked=True)
        count, total = doc["review_count"], doc["rating_sum"]
        return {"product_id": pid, "name": doc["name"], "review_count": count,
                "rating_sum": total, "average_rating": round(total / count, 2) if count else None}, expires

    data, _ = cached(app.state.summaries, pid, "product:" + pid, load, cache, response)
    return data


def enqueue(review, session):
    db.outbox.update_one({"_id": review["_id"]}, {"$set": {"version": review["version"]}},
                         upsert=True, session=session)


@app.post("/api/products/{pid}/reviews", status_code=201)
def submit(pid: str, data: ReviewIn, idempotency_key: str | None = Header(None, min_length=1, max_length=128)):
    check_author(data.user_id)
    content = {"product_id": pid, **data.model_dump()}
    now = datetime.now(timezone.utc)
    record = {"_id": uuid4().hex, **content, "status": "published", "helpful": 0,
              "unhelpful": 0, "version": 1, "created_at": now.replace(microsecond=now.microsecond // 1000 * 1000)}
    if idempotency_key:
        record["request_key"] = idempotency_key

    def save(session):
        if not db.products.update_one(
                {"_id": pid}, {"$inc": {"review_count": 1, "rating_sum": data.rating}},
                session=session).matched_count:
            raise HTTPException(404, "Товар не найден")
        db.reviews.insert_one(record.copy(), session=session)
        enqueue(record, session)

    with lock("product:" + pid):
        try:
            with client.start_session() as s:
                s.with_transaction(save)
        except DuplicateKeyError:
            # Откат включает счётчики. Тот же ключ с другим телом — конфликт.
            old = db.reviews.find_one({"user_id": data.user_id, "request_key": idempotency_key})
            if not old or any(old[k] != v for k, v in content.items()):
                raise HTTPException(409, "Этот ключ уже использован для другого отзыва")
            return public(old)
        for bucket in (app.state.products, app.state.summaries):
            try:
                bucket.delete(pid)
            except HazelcastError:
                log.warning("Не удалось сбросить кэш товара %s, срок жизни ключа %s с",
                            pid, PRODUCT_TTL)
        return public(record)


@app.post("/api/reviews/{rid}/feedback")
def feedback(rid: str, data: Vote):
    check_author(data.user_id)

    def save(session):
        query = {"review_id": rid, "user_id": data.user_id}
        prev = db.votes.find_one(query, session=session)
        filt = {"_id": rid, "status": "published"}
        if prev and prev["helpful"] == data.helpful:
            r = db.reviews.find_one(filt, session=session)
        else:
            inc = {"version": 1, "helpful" if data.helpful else "unhelpful": 1}
            if prev:
                inc["unhelpful" if data.helpful else "helpful"] = -1
            r = db.reviews.find_one_and_update(filt, {"$inc": inc}, session=session,
                                              return_document=ReturnDocument.AFTER)
            if r:
                db.votes.update_one(query, {"$set": {"helpful": data.helpful}},
                                    upsert=True, session=session)
                enqueue(r, session)
        if not r:
            raise HTTPException(404, "Отзыв не найден")
        return {"id": rid, "helpful": r["helpful"], "unhelpful": r["unhelpful"]}

    with lock("review:" + rid), client.start_session() as s:
        return s.with_transaction(save)


@app.get("/api/products/{pid}/reviews")
def reviews(pid: str, q: str | None = Query(None, max_length=160), rating: int | None = None,
            min_rating: int | None = None, max_rating: int | None = None,
            page: int = Query(1, ge=1), size: int = Query(10, ge=1, le=100),
            sort: Literal["newest", "helpful"] = "newest"):
    product(pid)
    try:
        return search_reviews(pid, q, rating, min_rating, max_rating, page, size, sort)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc


@app.get("/api/products/{pid}/analytics")
def stats(pid: str, start: date | None = None, end: date | None = None):
    product(pid)
    try:
        return analytics(pid, start, end)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
