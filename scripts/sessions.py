"""2 000 виртуальных посетителей за одну минуту с интервалами на чтение.

Каждый пользователь выполняет 3 запроса за 60 секунд. Начало сессий распределено
по первым 20 секундам. Число одновременно отправленных запросов ограничено.
"""
import asyncio
from collections import Counter
from datetime import datetime, timezone
import json
from time import perf_counter
from uuid import uuid4

import httpx

from scripts.load import metrics, send


async def visit():
    visitors, spacing = 2000, 20
    rows = []
    slots = asyncio.Semaphore(80)
    peak = active = 0
    token = uuid4().hex

    async def visitor(n):
        nonlocal active, peak
        pid = "p" + str(31 + n % 970)
        action = ("write", "search", "summary", "list")[n % 4]
        for k, op in enumerate(("summary", "list", action)):
            scheduled = start + (n / visitors + k) * spacing
            await asyncio.sleep(max(0, scheduled - perf_counter()))
            async with slots:
                active += 1
                peak = max(peak, active)
                row = await send(client, op, pid, f"u{n+1}", (n % 5)+1, f"{token}-{n}",
                                 True, scheduled, int(scheduled - start))
                rows.append(row)
                active -= 1

    async with httpx.AsyncClient(base_url="http://gateway", timeout=5, trust_env=False) as client:
        mark = datetime.now(timezone.utc).isoformat()
        start = perf_counter()
        await asyncio.gather(*(visitor(i) for i in range(visitors)))
        elapsed = perf_counter() - start
    print(json.dumps({
        "started_utc": mark, "virtual_visitors": visitors, "max_in_flight": peak,
        "spacing_s": spacing, "duration_s": round(elapsed, 3),
        "success_rps": round(sum(not r[4] for r in rows) / elapsed, 2),
        "nodes": Counter(r[2] for r in rows if r[2]), **metrics(rows),
        "operations": {op: metrics([row for row in rows if row[1] == op])
                       for op in ("summary", "list", "search", "write")},
        "errors_by_type": Counter(r[4] for r in rows if r[4]),
    }, indent=2))


if __name__ == "__main__":
    asyncio.run(visit())
