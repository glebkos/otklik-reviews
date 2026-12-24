"""Однократные серии GET к сводке p1 через внутренний Nginx стенда A5.

docker compose exec -T api1 python -m scripts.burst
docker compose exec -T api1 python -m scripts.burst 100 500

Пик на клиенте — число полностью отправленных в TCP запросов до получения
полных ответов (HTTP/1.1 с закрытием соединения). Это не число одновременных
обработчиков API. Время успешных ответов отсчитывается от общего старта.
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from datetime import datetime, timezone
from http.client import HTTPConnection, HTTPException, HTTPResponse
from io import BytesIO
from ipaddress import ip_address
import json
from math import ceil
import os
from selectors import DefaultSelector, EVENT_READ
import socket
from time import perf_counter

STEPS = (100, 500, 1000, 2000)
PATH = "/api/products/p1/summary"
REQUEST = f"GET {PATH} HTTP/1.1\r\nHost: gateway\r\nConnection: close\r\n\r\n".encode()
TIMEOUT = 15


class BufferedReply(BytesIO):
    """Адаптер для разбора HTTP после завершения замера."""
    def makefile(self, *args):
        return self


def warmup(host):
    with closing(HTTPConnection(host, timeout=5)) as conn:
        conn.request("GET", PATH, headers={"Host": "gateway"})
        response = conn.getresponse()
        data = json.loads(response.read())
        if response.status != 200 or data.get("product_id") != "p1":
            raise ValueError("warmup")
        return data


def summarize(replies, expected, errors):
    codes, nodes, cache = Counter(), Counter(), Counter()
    times = []
    for ms, raw in replies:
        try:
            response = HTTPResponse(BufferedReply(raw))
            response.begin()
            body = response.read()
            codes[str(response.status)] += 1
            node, mode = response.getheader("X-Node-ID"), response.getheader("X-Cache")
            if node:
                nodes[node] += 1
            if mode:
                cache[mode] += 1
            if response.status != 200:
                errors[f"HTTP {response.status}"] += 1
            elif not node or mode not in ("HIT", "MISS") or json.loads(body) != expected:
                errors["bad_response"] += 1
            else:
                times.append(ms)
        except (HTTPException, ValueError, OSError):
            errors["bad_response"] += 1
    times.sort()
    return {
        "responses": codes.total(), "success": len(times), "codes": codes,
        "nodes": nodes, "cache": cache, "errors": errors.total(), "error_types": errors,
        "p95_ms": round(times[ceil(.95 * len(times)) - 1], 2) if times else None,
        "first_success_ms": round(times[0], 2) if times else None,
        "last_success_ms": round(times[-1], 2) if times else None,
    }


def measure(sockets, expected, errors):
    replies = []
    sent = peak = 0
    with DefaultSelector() as poll:
        def receive(wait):
            for key, _ in poll.select(wait):
                conn, buf = key.fileobj, key.data
                try:
                    while chunk := conn.recv(8192):
                        buf.extend(chunk)
                    replies.append(((perf_counter() - start) * 1000, buf))
                except BlockingIOError:
                    continue
                except OSError as exc:
                    errors[f"read:{type(exc).__name__}"] += 1
                poll.unregister(conn)

        start = last_send = perf_counter()
        for conn in sockets:
            try:
                # Один короткий GET на уже открытом неблокирующем соединении.
                if conn.send(REQUEST) == len(REQUEST):
                    last_send = perf_counter()
                    sent += 1
                    poll.register(conn, EVENT_READ, bytearray())
                    peak = max(peak, len(poll.get_map()))
                else:
                    errors["partial_send"] += 1
            except OSError as exc:
                errors[f"send:{type(exc).__name__}"] += 1
            # Забираем готовые ответы после каждой отправки, в том числе
            # когда часть соединений ещё ждёт своей очереди на запись.
            receive(0)
        while poll.get_map():
            remaining = start + TIMEOUT - perf_counter()
            if remaining <= 0:
                errors["timeout"] += len(poll.get_map())
                break
            receive(remaining)
        elapsed = perf_counter() - start
    return {
        "sent": sent, "max_in_flight": peak,
        "send_window_ms": round((last_send - start) * 1000, 2),
        "elapsed_ms": round(elapsed * 1000, 2), **summarize(replies, expected, errors),
    }


def burst(host, size):
    errors = Counter()

    def connect(_):
        try:
            return socket.create_connection((host, 80), timeout=3)
        except OSError as exc:
            return f"connect:{type(exc).__name__}"

    with ExitStack() as stack:
        sockets = []
        with ThreadPoolExecutor(max_workers=32) as pool:
            for item in pool.map(connect, range(size)):
                if isinstance(item, str):
                    errors[item] += 1
                else:
                    stack.enter_context(item)
                    item.setblocking(False)
                    sockets.append(item)
        # TTL сводки — 2 с. Обновляем после подготовки соединений.
        expected = warmup(host)
        result = measure(sockets, expected, errors)
    return {"requests": size, "connected": len(sockets),
            "error_rate": result["errors"] / size, **result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sizes", nargs="*", type=int, default=list(STEPS))
    sizes = parser.parse_args().sizes
    if sizes != sorted(set(sizes)) or not set(sizes).issubset(STEPS):
        parser.error(f"Выберите возрастающие ступени из {STEPS}")
    if os.getenv("NODE_ID") != "api1":
        parser.error("Запустите внутри api1 через docker compose exec -T")
    host = socket.gethostbyname("gateway")
    if not ip_address(host).is_private:
        parser.error("Ожидается внутренний адрес gateway")
    report = {"started_utc": datetime.now(timezone.utc).isoformat(),
              "url": "http://gateway" + PATH, "timeout_s": TIMEOUT, "steps": []}
    try:
        warmup(host)
        for size in sizes:
            row = burst(host, size)
            report["steps"].append(row)
            if row["error_rate"] >= .01:
                report["stopped"] = "error_rate >= 1%"
                break
    except (OSError, HTTPException, ValueError) as exc:
        report["stopped"] = f"{type(exc).__name__}: {exc}"
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return int("stopped" in report)


if __name__ == "__main__":
    raise SystemExit(main())
