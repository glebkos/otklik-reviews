"""N7. Сравнение одного и четырёх API на запущенном локальном стенде.

python3 scripts/capacity.py
python3 scripts/capacity.py --rates 500 600 700 --repeats 3 --name capacity-fine

Генератор, API и хранилища делят ресурсы Docker. Измеряется весь стенд.
Результаты в results/local. Прогрев и замеры добавляют синтетические отзывы.
"""
import argparse
import json
import re
from statistics import median

if __package__:
    from . import verify
else:
    import verify

TARGETS = {"one": "http://gateway:81", "four": "http://gateway"}
NODES = {"one": {"api1"}, "four": {"api1", "api2", "api3", "api4"}}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rates", nargs="+", type=int, default=[100, 200, 300, 400, 600, 800, 1200, 1600],
                        help="Ступени в запросах/с по возрастанию")
    parser.add_argument("--duration", type=int, default=10, help="Секунд на замер")
    parser.add_argument("--warmup", type=int, default=2, help="Секунд перед каждым замером")
    parser.add_argument("--repeats", type=int, default=2, choices=(2, 3))
    parser.add_argument("--processes", type=int, default=3, choices=range(1, 5))
    parser.add_argument("--clients", type=int, default=100, help="Предел одновременных запросов")
    parser.add_argument("--name", default="capacity", help="Имя результата без расширения")
    args = parser.parse_args(argv)
    if args.rates != sorted(set(args.rates)) or not 10 <= min(args.rates) <= max(args.rates) <= 1600:
        parser.error("Нужны возрастающие ступени от 10 до 1600 запросов/с.")
    if not (1 <= args.duration <= 60 and 0 <= args.warmup <= 30 and 1 <= args.clients <= 256):
        parser.error("Замер 1–60 с, прогрев 0–30 с, одновременных запросов 1–256.")
    if args.clients < args.processes:
        parser.error("Число клиентов должно быть не меньше числа процессов.")
    if not re.fullmatch(r"capacity(?:-[A-Za-z0-9_-]+)?", args.name):
        parser.error("Пример имени файла без расширения — capacity-fine.")
    return args


def measure(args, target, rate, repeat):
    # Один и тот же контейнер-генератор для обоих маршрутов Nginx.
    raw = verify.run("exec", "-T", "worker", "python", "-m", "scripts.load",
                     "--url", TARGETS[target], "--rate", str(rate),
                     "--duration", str(args.duration), "--warmup", str(args.warmup),
                     "--clients", str(args.clients), "--processes", str(args.processes),
                     "--seed", str(41 + repeat))
    row = json.loads(raw)
    row["configuration"] = target
    row["repeat"] = repeat
    row["routing_ok"] = set(row["nodes"]) == NODES[target]
    row["passed"] = row["routing_ok"] and row["thresholds_met"] and row["success_ratio"] >= .95
    return row


def save(result):
    path = verify.RESULTS / (result["settings"]["name"] + ".json")
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
                    encoding="utf-8")
    temp.replace(path)


def compare(args):
    bounds = {key: {"last_pass_rps": None, "first_fail_rps": None} for key in TARGETS}
    result = {"settings": vars(args), "targets": TARGETS, "runs": [], "stages": [],
              "bounds": bounds, "complete": False}
    for rate in args.rates:
        stage = {key: [] for key, bound in bounds.items() if bound["first_fail_rps"] is None}
        if not stage:
            break
        for repeat in range(1, args.repeats + 1):
            # Чередуем порядок. Внутри пары одинаковые профиль и последовательность товаров.
            for target in stage if repeat % 2 else reversed(stage):
                row = measure(args, target, rate, repeat)
                stage[target].append(row)
                result["runs"].append(row)
                save(result)
                print(target, rate, repeat, "OK" if row["passed"] else "FAIL",
                      {k: row[k] for k in ("success_rps", "p95_ms", "error_rate", "max_in_flight",
                                           "generator_lag_p95_ms", "routing_ok")}, flush=True)
        for target, rows in stage.items():
            passed = all(row["passed"] for row in rows)
            bounds[target]["last_pass_rps" if passed else "first_fail_rps"] = rate
            result["stages"].append({
                "configuration": target, "target_rps": rate, "passed": passed,
                "median_success_rps": round(median(row["success_rps"] for row in rows), 2),
                "errors": sum(row["errors"] for row in rows),
                "max_in_flight": max(row["max_in_flight"] for row in rows),
            })
    result["complete"] = True
    save(result)
    return result


if __name__ == "__main__":
    print(compare(parse_args())["bounds"])
