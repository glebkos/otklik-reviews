"""Демонстрация отказоустойчивости MongoDB. Нужны Docker Compose и Python 3.10+.

python3 scripts/replica.py demo
python3 scripts/replica.py test --step  # для уже запущенного стенда
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.client import HTTPConnection
import json
from pathlib import Path
import shlex
import subprocess as sp
from threading import Event
from time import monotonic, sleep
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "results/local/mongo-failure.json"
COMPOSE = ["docker", "compose", "-p", "a5replica",
           "-f", "compose.yaml", "-f", "compose.replica.yaml"]
MEMBERS = ("mongo", "mongo2", "mongo3")
APIS = {"api1", "api2", "api3", "api4"}
PHASES = {"baseline": "Все узлы доступны", "secondary_off": "Вторичный узел отключён",
          "primary_off": "Прежний ведущий отключён", "no_majority": "Потеря большинства",
          "majority_restored": "Большинство восстановлено", "all_restored": "Все узлы восстановлены"}


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def compose(*args, capture=False, data=None, timeout=180):
    if args[0] in {"build", "up", "stop", "start"}:
        print("$", shlex.join([*COMPOSE, *args]), flush=True)
    result = sp.run([*COMPOSE, *args], cwd=ROOT, input=data, text=True, check=True,
                    stdout=sp.PIPE if capture else None, timeout=timeout)
    return result.stdout.strip() if capture else None


def running():
    return set(compose("ps", "--status", "running", "--services", capture=True).splitlines())


def inspect(live, **kwargs):
    payload = json.dumps({"live": list(live), **kwargs})
    return json.loads(compose("exec", "-T", "api1", "python", "-m", "scripts.replica_probe",
                              capture=True, data=payload, timeout=90))


def leader(roles):
    return next((k for k, v in roles.items() if v == "PRIMARY"), None)


def describe(snapshot):
    config = snapshot["config"]
    print(f"Набор реплик {config['name']}. Состав по replSetGetConfig:")
    for host, votes in config["votes"].items():
        name = host.split(":")[0]
        print(f"  {host}   голосов {votes}   {snapshot['roles'].get(name, 'выключен')}")


def http(port, path, body=None, key=None):
    conn = HTTPConnection("127.0.0.1", port, timeout=18)
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    start = monotonic()
    try:
        conn.request("GET" if body is None else "POST", path,
                     None if body is None else json.dumps(body), headers)
        res = conn.getresponse()
        data = json.loads(res.read())
        meta = {"http": res.status, "node": res.getheader("X-Node-ID"),
                "cache": res.getheader("X-Cache"), "ms": round(1000 * (monotonic()-start), 1)}
        return meta, data
    finally:
        conn.close()


def verify_summary(data, pid, expected):
    n, total = len(expected), sum(expected.values())
    require(data["product_id"] == pid and data["review_count"] == n
            and data["rating_sum"] == total and data["average_rating"] == round(total/n, 2),
            f"Счётчики не совпали с подтверждёнными отзывами: {data}")


def watch(port, path, start, done):
    """Отдельный ряд проб. Задержка включает ожидание сервера самим драйвером."""
    rows = []
    while not done.is_set():
        t = round(monotonic()-start, 3)
        try:
            meta, _ = http(port, path)
        except (OSError, ValueError) as exc:
            meta = {"error": type(exc).__name__}
        rows.append({"start_s": t, **meta})
        done.wait(.35)
    return rows


class Experiment:
    def __init__(self, port, step=False):
        self.port, self.step = port, step
        self.pid = "failover-" + uuid4().hex
        self.path = f"/api/products/{self.pid}"
        self.stopped = set()
        self.expected = {}
        self.log = {"started_utc": datetime.now(timezone.utc).isoformat(),
                    "product": self.pid, "stages": [], "actions": [], "passed": False}

    def members(self, timeout=5):
        # Сразу после stop Docker может ещё показывать предыдущее состояние.
        live = [name for name in MEMBERS if name not in self.stopped]
        deadline = monotonic() + timeout
        while True:
            actual = sorted(running().intersection(MEMBERS))
            if actual == live:
                return live
            if monotonic() >= deadline:
                self.log["container_mismatch"] = {
                    "expected": live, "running": actual, "stopped_by_script": sorted(self.stopped)}
                raise RuntimeError(
                    f"Изменился состав MongoDB. Ожидались {live}, работают {actual}. "
                    "Проверьте python3 scripts/replica.py status. "
                    "Не останавливайте узлы вручную во время автоматической проверки.")
            sleep(.4)

    def state(self, **kwargs):
        return inspect(self.members(), **kwargs)

    def action(self, *args):
        self.log["actions"].append({"utc": datetime.now(timezone.utc).isoformat(),
                                    "command": shlex.join([*COMPOSE, *args])})
        compose(*args, timeout=40)

    def stop(self, name):
        require(name in MEMBERS and name not in self.stopped, "Неверное имя реплики")
        print(f"Останавливаю {name}", flush=True)
        self.stopped.add(name)
        self.action("stop", "-t", "20", name)

    def start(self, name):
        require(name in self.stopped, "Реплика уже работает")
        print(f"Возвращаю {name}", flush=True)
        self.action("start", name)
        live = [member for member in MEMBERS if member == name or member not in self.stopped]
        inspect(live)
        self.stopped.remove(name)

    def check(self, phase, roles, rating=None):
        unavailable = rating is None
        require(unavailable == (leader(roles) is None), f"Неожиданные роли: {roles}")
        body = {"user_id": "u1", "rating": rating or 5, "title": "Проверка репликации",
                "text": f"Контрольный отзыв {phase}"}
        post, receipt = http(self.port, self.path+"/reviews", body, self.pid+"-"+phase)
        read, data = http(self.port, self.path+"/summary?cache=false")
        row = {"phase": phase, "roles": roles, "write": post, "read": read}
        self.log["stages"].append(row)
        require(post["node"] in APIS and read["node"] in APIS, "Ответ получен не от API")
        if unavailable:
            require((post["http"], read["http"]) == (503, 503),
                    f"Ожидался контролируемый отказ обеих операций: {row}")
        else:
            require(post["http"] == 201 and receipt["product_id"] == self.pid
                    and receipt["rating"] == rating and receipt["id"] not in self.expected,
                    f"Ошибка публикации: {post}, {receipt}")
            self.expected[receipt["id"]] = rating
            row.update(review_id=receipt["id"], rating=rating)
            require(read["http"] == 200 and read["cache"] == "BYPASS", f"Ошибка чтения: {read}")
            verify_summary(data, self.pid, self.expected)
        # На оставшейся secondary проверяем локальную копию напрямую даже без primary.
        checked = self.state(product=self.pid, expected=self.expected)
        row.update(verified_members=checked["verified"], count=len(self.expected),
                   rating_sum=sum(self.expected.values()))
        print(f"\n{len(self.log['stages'])}/6. {PHASES[phase]}")
        print("  " + "   ".join(f"{n} {roles.get(n, 'выключен')}" for n in MEMBERS))
        print(f"  Запись POST {post['http']} ({post['ms']} мс), "
              f"сводка GET без кэша {read['http']} ({read['ms']} мс).")
        print(f"  Отзывов {len(self.expected)}, сумма оценок {sum(self.expected.values())}. "
              f"Проверены копии на {', '.join(checked['verified'])}.", flush=True)
        if self.step:
            if phase == "all_restored":
                input("Enter — сверить с OpenSearch и завершить проверку ")
            else:
                input("Enter — следующий этап. Контейнерами управляет скрипт ")
                # При ручном вмешательстве не выключаем следующий узел.
                self.members()

    def find_reviews(self):
        deadline = monotonic() + 45
        while monotonic() < deadline:
            meta, result = http(self.port, self.path + "/reviews")
            if meta["http"] == 200:
                seen = {r["id"]: r["rating"] for r in result["items"]}
                if result["total"] == len(self.expected) and seen == self.expected:
                    return seen
            sleep(.5)
        raise TimeoutError("Не все подтверждённые отзывы появились в OpenSearch")

    def scenario(self):
        initial = self.state(product=self.pid, expected={}, create=True, config=True)
        describe(initial)
        self.log["config"] = initial["config"]
        print(f"Контрольный товар {self.pid}. POST {self.path}/reviews, "
              f"GET {self.path}/summary?cache=false", flush=True)
        first = initial["roles"]
        self.check("baseline", first, 5)
        secondary = next(k for k, role in first.items() if role == "SECONDARY")
        self.stop(secondary)
        pair = self.state()["roles"]
        require(leader(pair) == leader(first), "При потере secondary сменился primary")
        self.check("secondary_off", pair, 4)
        self.start(secondary)
        full = self.state(product=self.pid, expected=self.expected)
        self.log["secondary_restored"] = full
        old = leader(full["roles"])
        done = Event()
        with ThreadPoolExecutor(max_workers=1) as pool:
            start = monotonic()
            probes = pool.submit(watch, self.port, self.path+"/summary?cache=false", start, done)
            try:
                self.stop(old)
                pair = self.state()["roles"]
                self.log["primary_change"] = {
                    "old": old, "new": leader(pair),
                    "stop_to_detection_s": round(monotonic()-start, 3)}
            finally:
                done.set()
            self.log["transition_reads"] = probes.result()
        require(leader(pair) and leader(pair) != old, "Новый primary не обнаружен")
        print(f"Смена ведущего {old} → {leader(pair)}. От команды остановки до проверки ролей "
              f"прошло {self.log['primary_change']['stop_to_detection_s']} с.", flush=True)
        self.check("primary_off", pair, 3)
        last_secondary = next(k for k, role in pair.items() if role == "SECONDARY")
        self.stop(last_secondary)
        self.check("no_majority", self.state()["roles"])
        self.start(last_secondary)
        self.check("majority_restored", self.state()["roles"], 2)
        self.start(old)
        self.check("all_restored", self.state()["roles"], 1)
        self.log["indexed"] = self.find_reviews()
        self.log["confirmed"] = self.expected
        self.log["passed"] = True

    def run(self):
        OUT.parent.mkdir(parents=True, exist_ok=True)
        try:
            self.scenario()
        except BaseException as exc:
            self.log["error"] = f"{type(exc).__name__}: {exc}"
            try:
                self.log["containers"] = compose("ps", "-a", capture=True, timeout=10)
            except (OSError, sp.SubprocessError) as err:
                self.log["containers_error"] = str(err)
            raise
        finally:
            try:
                if self.stopped:
                    compose("start", *sorted(self.stopped))
                    if set(MEMBERS) <= running():
                        inspect(MEMBERS)
            finally:
                target = OUT if self.log["passed"] else OUT.with_suffix(".failed.json")
                temp = target.with_suffix(".tmp")
                temp.write_text(json.dumps(self.log, indent=2, ensure_ascii=False)+"\n", encoding="utf-8")
                temp.replace(target)
                print("Протокол", target, flush=True)
        print("Проверка пройдена. Подтверждённые отзывы сверены на трёх узлах и в поиске.")


def up():
    compose("build", "api1", "gateway", timeout=900)
    compose("up", "-d", "--no-build", timeout=480)


def test(step):
    needed = set(MEMBERS) | APIS | {"worker", "gateway", "opensearch", "hazelcast"}
    require(needed <= running(), "Сначала выполните python3 scripts/replica.py up")
    address = compose("port", "gateway", "80", capture=True)
    require(address.startswith("127.0.0.1:"), "Нужен локальный порт стенда")
    Experiment(int(address.split(":")[-1]), step).run()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["up", "test", "status", "stop", "demo"])
    parser.add_argument("--step", action="store_true", help="Делать паузу после каждой проверки")
    args = parser.parse_args()
    if args.action == "up":
        up()
    elif args.action == "stop":
        compose("stop", "-t", "20")
    elif args.action == "status":
        compose("ps", "-a")
        live = sorted(running().intersection(MEMBERS))
        if live and "api1" in running():
            describe(inspect(live, timeout=30, config=True))
    elif args.action == "test":
        test(args.step)
    else:
        require(not running(), "Стенд уже работает. Используйте test или сначала выполните stop.")
        try:
            up()
            test(args.step)
        finally:
            compose("stop", "-t", "20")


if __name__ == "__main__":
    main()
