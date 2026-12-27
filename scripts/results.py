"""Краткая сводка измерений без установки сторонних библиотек."""
from pathlib import Path
import argparse
import json
import statistics

folder = Path(__file__).resolve().parents[1] / "results"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", choices=["local", "reference"], default="reference", nargs="?")
    args = parser.parse_args()
    source = folder / args.run
    if not source.exists():
        parser.error(f"Нет данных в {source}")
    replica = source / "mongo-failure.json"
    failed = replica.with_suffix(".failed.json")
    run = json.loads(replica.read_text()) if replica.exists() else None
    if failed.exists():
        attempt = json.loads(failed.read_text())
        if not run or attempt["started_utc"] > run["started_utc"]:
            print("Последняя проверка MongoDB не завершилась успешно.", attempt["started_utc"])
            print(attempt["error"], "Протокол:", failed.name)
    replay = source / "mongo-replay.json"
    runs = []
    if run:
        label = "MongoDB в отчёте" if args.run == "reference" else "Последняя успешная проверка MongoDB"
        runs.append((label, run))
    if replay.exists():
        runs.append(("Повторная проверка MongoDB", json.loads(replay.read_text())))
    for label, run in runs:
        print(label, run["started_utc"])
        print("Этап                  Узлов  PRIMARY   POST  GET  Отзывов  Сумма")
        for stage in run["stages"]:
            roles = stage["roles"]
            primary = next((name for name, role in roles.items() if role == "PRIMARY"), "нет")
            print(f"{stage['phase']:<22} {len(roles):>4}  {primary:<8} "
                  f"{stage['write']['http']:>4} {stage['read']['http']:>4} "
                  f"{stage['count']:>7} {stage['rating_sum']:>6}")
        change = run["primary_change"]
        print("Смена ведущего", change["old"], "→", change["new"])
        print("От остановки до обнаружения нового PRIMARY (с)", change["stop_to_detection_s"])
        print("Подтверждено", len(run["confirmed"]), "в поиске", len(run["indexed"]),
              "проверка пройдена" if run["passed"] else "проверка не пройдена")
    for name in ("cache", "bypass", "api-failure", "search-failure", "sessions"):
        file = source / (name + ".json")
        if not file.exists():
            continue
        row = json.loads(file.read_text())
        print("\n" + name)
        if "requests" in row:
            print(f" запросы {row['requests']}, ошибки {row['errors']}, p95 {row['p95_ms']} мс")
            print(" успешных ответов в секунду", row["success_rps"])
            if "virtual_visitors" in row:
                print(" виртуальных покупателей", row["virtual_visitors"],
                      "максимум запросов одновременно", row["max_in_flight"])
            if "cache" in row and row.get("cache_enabled"):
                print(" попаданий в кэш сводок", row["cache"].get("HIT", 0),
                      "из", row["operations"]["summary"]["requests"])
            print(" узлы", row["nodes"])
            for op, info in row["operations"].items():
                print(f" {op:<10} p95 {info['p95_ms']} мс")
        if name == "api-failure":
            print(" после отключения", row["after_failure"])
            print(" сохранено", row["persisted"], "из", len(row["confirmed_write_ids"]))
        if name == "search-failure":
            print(" принято", row["accepted"], "проиндексировано", row["indexed"],
                  "восстановление за", row["recovery_s"], "с")
    print("\nМедианы по ступеням нагрузки")
    for rate in (25, 50, 75, 100):
        for label in ("one", "four"):
            rows = [json.loads(p.read_text()) for p in source.glob(f"scale-{label}-{rate}-*.json")]
            if rows:
                median = statistics.median(r["p95_ms"] for r in rows)
                rps = statistics.median(r["success_rps"] for r in rows)
                print(rate, label, "прогонов", len(rows), "p95 (мс)", median,
                      "ответов/с", rps, "ошибок", sum(r['errors'] for r in rows))

    for file in sorted(source.glob("capacity*.json")):
        data = json.loads(file.read_text())
        print("\nСмешанная нагрузка", file.stem, "завершено", data["complete"])
        for stage in data["stages"]:
            print(stage["configuration"], stage["target_rps"], "запр./с",
                  "медиана ответов/с", stage["median_success_rps"],
                  "ошибок", stage["errors"], "пик", stage["max_in_flight"],
                  "пройдена" if stage["passed"] else "пороги нарушены")
        for label, bound in data["bounds"].items():
            print(label, "последняя пройденная ступень", bound["last_pass_rps"],
                  "первая с нарушением порогов", bound["first_fail_rps"])
    burst = source / "burst.json"
    if burst.exists():
        data = json.loads(burst.read_text())
        print("\nСерии чтения одной сводки")
        for row in data["steps"]:
            print(row["requests"], "успешно", row["success"], "ошибок", row["errors"],
                  "пик на клиенте", row["max_in_flight"], "p95 (мс)", row["p95_ms"],
                  "отправка (мс)", row["send_window_ms"])
        if "stopped" in data:
            print("Причина остановки", data["stopped"])


if __name__ == "__main__":
    main()
