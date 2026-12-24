"""Испытания локального Compose-проекта. Запускаются с компьютера, где работает Docker."""
import argparse
import json
from pathlib import Path
import subprocess as sp
from time import monotonic, sleep

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "local"
DOCKER = ["docker", "compose", "-f", str(ROOT / "compose.yaml")]
EXEC = ["exec", "-T", "api1", "python"]


def run(*args, data=None):
    return sp.check_output([*DOCKER, *args], text=True, cwd=ROOT, input=data)


def save(name, data):
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / name).write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(name, {k: data[k] for k in ["errors", "success_rps", "p95_ms", "thresholds_met", "passed"] if k in data}, flush=True)


def tests():
    result = run(*EXEC, "-m", "pytest", "-q", "-p", "no:cacheprovider", "tests")
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / "tests.txt").write_text(result, encoding="utf-8")
    print(result)


def outage_search():
    """Не затрагиваем витрину. ID контрольного товара генерируется заново."""
    run("stop", "-t", "10", "opensearch")
    down = monotonic()
    try:
        result = json.loads(run(*EXEC, "-", data="""
from uuid import uuid4
import httpx, json
from app.db import db
pid = 'check-' + uuid4().hex
db.products.insert_one(dict(_id=pid, name='Проверка N5', rating_sum=0, review_count=0))
url = 'http://gateway/api/products/' + pid + '/reviews'
ids = []
with httpx.Client(timeout=10) as c:
    for i in range(10):
        r = c.post(url,json=dict(user_id='u1',rating=5,title='Проверка N5',text='Отзыв при отказе поиска'))
        r.raise_for_status()
        ids.append(r.json()['id'])
    status = c.get(url).status_code
print(json.dumps(dict(pid=pid, accepted=len(ids), ids=ids, http_during=status,
                      pending=db.outbox.count_documents({'_id':{'$in':ids}}))))
"""))
        sleep(max(0, 30 - (monotonic() - down)))
    finally:
        run("start", "opensearch")
    started = monotonic()
    result["outage_s"] = round(started-down, 2)
    result.update(json.loads(run(*EXEC, "-", data=f"""
import httpx, json, time
t = time.monotonic()
ids = {result["ids"]!r}
url = 'http://gateway/api/products/{result["pid"]}/reviews'
found = []
with httpx.Client(timeout=8) as client:
    while time.monotonic() - t < 60:
        r = client.get(url)
        if r.status_code == 200:
            found = [v['id'] for v in r.json()['items']]
            if sorted(found) == sorted(ids) and r.json()['total'] == 10:
                break
        time.sleep(.3)
print(json.dumps(dict(indexed=len(found), identical=sorted(ids)==sorted(found))))
""")))
    result["recovery_s"] = round(monotonic()-started, 2)
    result["passed"] = (result["http_during"] == 503 and result["pending"] == 10
                        and result["identical"] and result["recovery_s"] <= 60)
    save("search-failure.json", result)
    assert result["passed"], result


def outage_api():
    # Время остановки привязано к сигналу измерительной фазы после прогрева.
    args = ["-m","scripts.load","--rate","50","--warmup","5","--duration","90","--failure-at","15"]
    p = sp.Popen([*DOCKER, *EXEC, *args], stdout=sp.PIPE, stderr=sp.PIPE, text=True, cwd=ROOT)
    for line in p.stderr:
        print(line.rstrip(), flush=True)
        if "Начало измерений" in line:
            break
    else:
        raise RuntimeError("Генератор нагрузки не запустился")
    t = monotonic()
    sleep(15)
    try:
        run("stop", "-t", "5", "api4")
        stopped = round(monotonic()-t, 2)
        stdout, err = p.communicate(timeout=110)
        if p.returncode:
            raise RuntimeError(err)
    finally:
        run("start", "api4")
    result = json.loads(stdout)
    result["stopped_s"] = stopped
    ids = result["confirmed_write_ids"]
    result["persisted"] = int(run(*EXEC, "-", data=f"""
from app.db import db
print(db.reviews.count_documents({{'_id':{{'$in':{ids!r}}}}}))
"""))
    window = result["after_failure"]
    result["passed"] = (stopped <= 25 and len(ids) == result["persisted"] > 0
                        and "api4" in result["nodes"] and window["error_rate"] < .01
                        and set(window["nodes"]) == {"api1","api2","api3"})
    save("api-failure.json", result)
    assert result["passed"], window


def load_test():
    for title, flags in [("cache", []), ("bypass", ["--no-cache"])]:
        data = json.loads(run(*EXEC, "-m", "scripts.load", *flags))
        save(title + ".json", data)


def scaling():
    # Ограниченный диапазон для 8 ГиБ. Если предел не найден, фиксируем нижнюю границу.
    targets = {"one": "http://gateway:81", "four": "http://gateway"}
    for rate in (25, 50, 75, 100):
        stop = set()
        for n in range(3):
            for name, url in targets.items():
                d = json.loads(run(*EXEC, "-m", "scripts.load", "--rate", str(rate),
                                   "--url", url, "--duration", "6", "--warmup", "2"))
                save(f"scale-{name}-{rate}-{n+1}.json", d)
                if not d["thresholds_met"]:
                    stop.add(name)
        targets = {k: v for k, v in targets.items() if k not in stop}
        if not targets:
            break


if __name__ == "__main__":
    modes = {"tests":tests, "load":load_test, "scale":scaling,
             "search-failure":outage_search, "api-failure":outage_api}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=[*modes, "all"])
    mode = parser.parse_args().mode
    for name, function in modes.items():
        if mode in (name, "all"):
            try:
                function()
            except sp.CalledProcessError as exc:
                print(exc.output)
                raise
