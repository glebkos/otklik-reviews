"""Проверки N7 без Docker, сетевых запросов и записи в базу."""
import json
from contextlib import redirect_stdout
from io import StringIO
from unittest import TestCase
from unittest.mock import patch

from scripts import capacity


def sample(target="one", ratio=1.0, thresholds_met=True):
    return json.dumps({
        "nodes": {n: 25 for n in capacity.NODES[target]}, "thresholds_met": thresholds_met,
        "success_ratio": ratio, "success_rps": 100 * ratio, "errors": 0, "error_rate": 0,
        "max_in_flight": 10, "p95_ms": 10, "generator_lag_p95_ms": 1,
    })


class CapacityTest(TestCase):
    def test_require_route_latency_errors_and_speed(self):
        args = capacity.parse_args([])
        with patch.object(capacity.verify, "run", side_effect=[
            sample(ratio=.95), sample(ratio=.94999), sample(thresholds_met=False), sample("four"),
        ]):
            self.assertTrue(capacity.measure(args, "one", 100, 1)["passed"])
            for _ in range(3):
                self.assertFalse(capacity.measure(args, "one", 100, 1)["passed"])

    def test_stop_each_configuration_on_first_failed_stage(self):
        calls = []

        def run(*cmd):
            self.assertEqual(cmd[:6], ("exec", "-T", "worker", "python", "-m", "scripts.load"))
            self.assertEqual(cmd[cmd.index("--processes") + 1], "3")
            url = cmd[cmd.index("--url") + 1]
            self.assertIn(url, ("http://gateway:81", "http://gateway"))
            target = "one" if url.endswith(":81") else "four"
            rate = int(cmd[cmd.index("--rate") + 1])
            seed = int(cmd[cmd.index("--seed") + 1])
            calls.append((target, rate, seed))
            failed = seed == 43 and rate == {"one": 200, "four": 400}[target]
            return sample(target, .9 if failed else 1)

        with patch.object(capacity.verify, "run", run), patch.object(capacity, "save"), redirect_stdout(StringIO()):
            result = capacity.compare(capacity.parse_args([]))
        self.assertEqual(calls[:4], [("one", 100, 42), ("four", 100, 42),
                                     ("four", 100, 43), ("one", 100, 43)])
        self.assertEqual(len(calls), 12)
        self.assertEqual(result["bounds"], {
            "one": {"last_pass_rps": 100, "first_fail_rps": 200},
            "four": {"last_pass_rps": 300, "first_fail_rps": 400},
        })
        self.assertTrue(result["complete"])

    def test_unreached_limit_is_unknown(self):
        args = capacity.parse_args(["--rates", "350", "--repeats", "3", "--name", "capacity-fine"])
        rows = [sample(t) for t in ("one", "four", "four", "one", "one", "four")]
        with patch.object(capacity.verify, "run", side_effect=rows), patch.object(capacity, "save"), redirect_stdout(StringIO()):
            result = capacity.compare(args)
        for bound in result["bounds"].values():
            self.assertEqual(bound, {"last_pass_rps": 350, "first_fail_rps": None})

    def test_n1_thresholds_and_actual_rate(self):
        from scripts import load

        args = capacity.parse_args(["--duration", "1"])
        args.rate, args.failure_at, args.no_cache = 100, None, False
        args.seed, args.products, args.users = 42, 1000, 5000
        rows = [(0, op, "api1", None, None, load.LIMITS.get(op, 600), None)
                for op in load.PROFILE * 10]
        result = load.report(rows, 1.25, args, "start")
        self.assertTrue(result["thresholds_met"])
        self.assertEqual(result["success_ratio"], .8)
        for operation, limit in load.LIMITS.items():
            slow = [(*r[:5], limit + 1, None) if r[1] == operation else r for r in rows]
            self.assertFalse(load.report(slow, 1, args, "start")["thresholds_met"])
        rows[0] = (0, "summary", None, None, "client_saturated", None, None)
        result = load.report(rows, 1, args, "start")
        self.assertEqual(result["error_rate"], .01)
        self.assertFalse(result["thresholds_met"])

    def test_peak_and_percentiles_across_generators(self):
        from scripts import load

        args = capacity.parse_args(["--duration", "1", "--processes", "2"])
        args.rate, args.failure_at, args.no_cache = 20, None, False
        args.seed, args.products, args.users = 42, 1000, 5000
        rows = [(0, op, "api1", None, None, 10, None) for op in load.PROFILE * 2]
        rows[-1] = (0, "summary", None, None, "client_saturated", None, None)
        parts = [(rows[::2], 1, [(i, i + 2, 1) for i in range(10)], "start"),
                 (rows[1::2], 1.25, [(i, i + 2, 3) for i in range(10, 19)], "start")]
        result = load.combine(args, parts)
        self.assertEqual(result["requests"], 20)
        self.assertEqual(result["errors"], 1)
        self.assertEqual(result["max_in_flight"], 2)
        self.assertEqual(result["success_rps"], 15.2)
        self.assertEqual(result["generator_lag_p95_ms"], 3)
