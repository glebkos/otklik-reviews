"""Локальное испытание A5. Запускается после генерации товаров и авторов.

python -m scripts.load --url http://gateway --duration 180 --warmup 30 --rate 50
Для N6 передайте --failure-at 15 и остановите один API через 15 с после
начала измерений. Сам генератор не управляет контейнерами.
"""
import argparse
import asyncio
from collections import Counter
from itertools import accumulate
from datetime import datetime, timezone
import json
from math import ceil
import multiprocessing as mp
import os
from pathlib import Path
import random
import sys
from time import perf_counter, time
from uuid import uuid4

import httpx

# Каждые десять запросов образуют один цикл нагрузки 60/20/10/10.
PROFILE = ("summary", "search", "summary", "list", "summary",
           "summary", "search", "summary", "write", "summary")
LIMITS = {"summary": 200, "search": 500, "write": 500}


def valid(op, data, product, score):
    if op == "summary":
        n, total, avg = data["review_count"], data["rating_sum"], data["average_rating"]
        return (data["product_id"] == product and n >= 0 and
                ((n == total == 0 and avg is None) or
                 (n and n <= total <= n * 5 and abs(avg - total / n) <= .01)))
    if op == "write":
        return (data["id"] and data["product_id"] == product and
                data["rating"] == score and data["status"] == "published")
    return (len(data["items"]) == min(10, data["total"]) and
            all(row["product_id"] == product and row["status"] == "published"
                for row in data["items"]))


async def send(client, op, product, uid, score, token, cache, started, second):
    url = f"/api/products/{product}"
    node = hit = error = written = None
    try:
        if op == "summary":
            r = await client.get(url + "/summary", params={"cache": cache})
        elif op == "write":
            body = {"rating": score, "user_id": uid, "title": "Тест нагрузки",
                    "text": "Проверяю, как работает батарея при ежедневном использовании."}
            r = await client.post(url + "/reviews", json=body, headers={"Idempotency-Key": token})
        else:
            r = await client.get(url + "/reviews", params={"q": "батарея"} if op == "search" else {})
        node = r.headers.get("X-Node-ID")
        hit = r.headers.get("X-Cache")
        data = r.json() if r.is_success else None
        if not r.is_success:
            error = f"HTTP {r.status_code}"
        elif not node or not valid(op, data, product, score):
            error = "bad_response"
        elif op == "summary" and hit not in (("HIT", "MISS") if cache else ("BYPASS",)):
            error = "bad_cache_mode"
        elif op == "write":
            written = data["id"]
    except (KeyError, ValueError, TypeError, AttributeError):
        error = "bad_response"
    except httpx.HTTPError as exc:
        error = type(exc).__name__
    # Учитываем также очередь на клиенте относительно запланированного времени.
    return second, op, node, hit, error, (perf_counter() - started) * 1000, written


def p95(samples):
    return sorted(samples)[ceil(.95 * len(samples)) - 1] if samples else None


async def phase(client, args, duration, start, worker, clients):
    rng = random.Random(args.seed + 1000 * worker)
    run_id = uuid4().hex
    active, rows, intervals = set(), [], []

    async def dispatch(op, product, uid, score, token, planned, sec):
        # Задержка до старта HTTP-запроса входит и в полное время ответа.
        begin = perf_counter()
        try:
            return await send(client, op, product, uid, score, token,
                              not args.no_cache, planned, sec)
        finally:
            intervals.append((begin, perf_counter(), 1000 * (begin - planned)))

    # Делим единое расписание, включая остаток при неделимом числе запросов.
    slots = range(worker, duration * args.rate, args.processes)
    for i in slots:
        planned = start + i / args.rate
        await asyncio.sleep(max(0, planned - perf_counter()))
        sec, op = i // args.rate, PROFILE[i % len(PROFILE)]
        # Большая доля запросов приходится на популярные карточки.
        top = min(args.products, 10) if rng.random() < .8 else max(1, args.products - 30)
        product = f"p{args.products - rng.randint(0, top-1)}"
        uid = f"u{rng.randint(1, args.users)}"
        score = rng.randint(1, 5)
        if len(active) >= clients:
            rows.append((sec, op, None, None, "client_saturated", None, None))
            continue
        task = asyncio.create_task(dispatch(op, product, uid, score, f"{run_id}-{i}", planned, sec))
        active.add(task)
        task.add_done_callback(active.discard)
        task.add_done_callback(lambda completed: rows.append(completed.result()))
    await asyncio.sleep(max(0, start + duration - perf_counter()))
    if active:
        await asyncio.gather(*active)
    assert len(rows) == len(slots)
    return rows, max(duration, perf_counter() - start), intervals


def metrics(rows):
    times = [ms for _, _, _, _, err, ms, _ in rows if not err]
    errors = len(rows) - len(times)
    return {
        "requests": len(rows), "errors": errors,
        "error_rate": errors / len(rows) if rows else None,
        "p95_ms": round(p95(times), 2) if times else None,
    }


def report(rows, elapsed, args, started):
    by_second = [[] for _ in range(args.duration)]
    for row in rows:
        by_second[row[0]].append(row)
    ops = {op: metrics([r for r in rows if r[1] == op]) for op in sorted(set(PROFILE))}
    success_rps = sum(not r[4] for r in rows) / elapsed
    result = {
        "started_utc": started, "duration_s": args.duration, "warmup_s": args.warmup,
        "target_rps": args.rate, "cache_enabled": not args.no_cache,
        "seed": args.seed, "products": args.products, "users": args.users,
        "elapsed_s": round(elapsed, 3), **metrics(rows),
        "success_rps": round(success_rps, 2), "success_ratio": success_rps / args.rate,
        "operations": ops, "nodes": Counter(r[2] for r in rows if r[2]),
        "cache": Counter(r[3] for r in rows if r[3]),
        "error_types": Counter(r[4] for r in rows if r[4]),
        "seconds": [{"second": i, **metrics(batch), "nodes": Counter(r[2] for r in batch if r[2])}
                    for i, batch in enumerate(by_second)],
    }
    result["node_count"] = len(result["nodes"])
    result["thresholds_met"] = result["error_rate"] < .01 and all(
        ops[k]["p95_ms"] is not None and ops[k]["p95_ms"] <= limit for k, limit in LIMITS.items()
    )
    if args.failure_at is not None:
        # После 10 с на переключение контролируем следующую полную минуту.
        result["confirmed_write_ids"] = [r[6] for r in rows if r[6] is not None]
        start = args.failure_at + 10
        window = [r for r in rows if start <= r[0] < start + 60]
        result["after_failure"] = {"failure_second": args.failure_at,
                                   "window_start": start, "window_end_exclusive": start + 60,
                                   **metrics(window),
                                   "nodes": Counter(r[2] for r in window if r[2])}
    return result


def setup_clock(barrier, clock):
    global ready, shared_start
    ready, shared_start = barrier, clock


def start_time(processes):
    if processes == 1:
        return perf_counter()
    if ready.wait(timeout=120) == 0:
        shared_start.value = perf_counter() + .02
    ready.wait(timeout=120)
    return shared_start.value


async def run(args, worker):
    clients = len(range(worker, args.clients, args.processes))
    limits = httpx.Limits(max_connections=clients, max_keepalive_connections=clients)
    async with httpx.AsyncClient(base_url=args.url.rstrip("/"), timeout=args.timeout,
                                 limits=limits, trust_env=False) as client:
        if args.warmup:
            await phase(client, args, args.warmup, start_time(args.processes), worker, clients)
        start = start_time(args.processes)
        started = datetime.fromtimestamp(time() + start - perf_counter(), timezone.utc).isoformat()
        if worker == 0:
            print("Начало измерений", started, file=sys.stderr, flush=True)
        return (*await phase(client, args, args.duration, start, worker, clients), started)


def generate(args, worker):
    return asyncio.run(run(args, worker))


def combine(args, parts):
    rows = [row for batch, _, _, _ in parts for row in batch]
    assert len(rows) == args.duration * args.rate
    elapsed = max(part[1] for part in parts)
    result = report(rows, elapsed, args, parts[0][3])
    # Пик одновременности по пересечению интервалов всех процессов.
    events, lags = [], []
    for _, _, intervals, _ in parts:
        for begin, end, lag in intervals:
            events.extend(((begin, 1), (end, -1)))
            lags.append(lag)
    peak = max(accumulate(delta for _, delta in sorted(events)), default=0)
    result.update(processes=args.processes, client_limit=args.clients, max_in_flight=peak,
                  generator_lag_p95_ms=round(p95(lags), 2) if lags else None)
    return result


def benchmark(args):
    if args.processes == 1:
        return combine(args, [generate(args, 0)])
    barrier = mp.Barrier(args.processes)
    clock = mp.RawValue("d")
    with mp.Pool(args.processes, initializer=setup_clock, initargs=(barrier, clock)) as pool:
        parts = pool.starmap(generate, [(args, i) for i in range(args.processes)])
    return combine(args, parts)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--url", default=os.environ.get("BASE_URL", "http://gateway"))
    p.add_argument("--duration", type=int, default=180, help="Длительность измерений в секундах")
    p.add_argument("--warmup", type=int, default=30, help="Прогрев в секундах")
    p.add_argument("--rate", type=int, default=50, help="Планируемые запросы в секунду")
    p.add_argument("--no-cache", action="store_true", help="Читать сводки в обход кэша")
    p.add_argument("--output", type=Path, help="Путь для JSON, по умолчанию stdout")
    p.add_argument("--products", type=int, default=1000, help="Число товаров p1, p2, …")
    p.add_argument("--users", type=int, default=5000, help="Число авторов u1, u2, …")
    p.add_argument("--clients", type=int, default=100, help="Предел одновременных запросов")
    p.add_argument("--processes", type=int, default=1, choices=range(1, 5))
    p.add_argument("--timeout", type=float, default=5, help="Тайм-аут запроса в секундах")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--failure-at", type=int, help="Секунда остановки узла после прогрева")
    args = p.parse_args()
    if min(args.duration, args.rate, args.clients, args.products, args.users, args.timeout) <= 0 or args.warmup < 0:
        p.error("Параметры нагрузки должны быть положительными. Допустим прогрев 0 с.")
    if args.failure_at is not None and not 0 <= args.failure_at <= args.duration - 70:
        p.error("После остановки узла требуется минимум 70 секунд измерений.")
    if args.clients < args.processes:
        p.error("Число клиентов должно быть не меньше числа процессов.")
    data = benchmark(args)
    text = json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text + "\n", encoding="utf-8")
        print(json.dumps({k: v for k, v in data.items() if k not in ("seconds", "confirmed_write_ids")},
                         ensure_ascii=False))
    else:
        print(text)


if __name__ == "__main__":
    main()
