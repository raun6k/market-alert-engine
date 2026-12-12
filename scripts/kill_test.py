#!/usr/bin/env python3
"""Kill the engine with SIGKILL while it processes eval ticks and compare the
alerts with a simple reference. Every alert must appear exactly once.

  python3 scripts/kill_test.py bin/alertengine

It uses a temporary database and never opens the live stream. No API key is
needed. Standard library only.
"""
import json
import os
import random
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

PORT = 18099
URL = f"http://127.0.0.1:{PORT}"
BATCHES, KILLS = 400, 12


def call(method, path, body=None):
    request = urllib.request.Request(URL + path, method=method, data=json.dumps(body).encode() if body else None)
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read() or "null")


def start(binary, folder):
    env = {**os.environ, "API_KEY": "unused", "TWELVE_DATA_URL": "http://127.0.0.1:9", "STREAM_ENABLED": "false",
           "ADDR": f"127.0.0.1:{PORT}", "DATABASE_PATH": os.path.join(folder, "test.db"), "LOG_LEVEL": "error"}
    process = subprocess.Popen([binary, "serve"], env=env)
    for _ in range(200):
        try:
            call("GET", "/healthz")
            return process
        except (urllib.error.URLError, OSError):
            time.sleep(0.02)
    sys.exit("the engine did not start")


def stamp(second):
    return time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(1765540800 + second))


def main():
    binary, rng = sys.argv[1], random.Random(7)
    with tempfile.TemporaryDirectory() as folder:
        process = start(binary, folder)
        rules = {}
        for level in range(95, 106):
            for op in ("gt", "crosses_above", "crosses_below"):
                rule = {"name": f"{op} {level}", "symbols": ["EVAL:K"],
                        "condition": {"left": {"price": {}}, "op": op, "right": {"value": level}}}
                rules[call("POST", "/users/k/rules", rule)["rule_id"]] = (op, level)
        expected, firing, previous, price, second = [], {}, None, 100.0, 0
        kills = set(rng.sample(range(BATCHES), KILLS))
        for batch in range(BATCHES):
            ticks = []
            for _ in range(5):
                second, price = second + 1, round(price + rng.gauss(0, 1) + (100 - price) * 0.05, 2)
                ticks.append({"symbol": "EVAL:K", "price": price, "timestamp": stamp(second)})
                for rule_id, (op, level) in rules.items():
                    holds = {"gt": price > level,
                             "crosses_above": previous is not None and previous <= level < price,
                             "crosses_below": previous is not None and previous >= level > price}[op]
                    if holds and not firing.get(rule_id):
                        expected.append((rule_id, stamp(second)))
                    firing[rule_id] = holds
                previous = price
            if batch in kills:  # at a random moment: before, during or after the commit
                threading.Timer(rng.random() * 0.006, process.send_signal, [signal.SIGKILL]).start()
            try:
                call("POST", "/eval/ticks", {"ticks": ticks})
            except (urllib.error.URLError, OSError):
                pass
            if batch in kills:
                process.wait()
                process = start(binary, folder)
                # The reply was lost, so ask the engine whether the batch was
                # saved: sending its first tick again fails if it was.
                try:
                    call("POST", "/eval/ticks", {"ticks": ticks})
                except urllib.error.HTTPError as error:
                    assert error.code == 400, error.read()
        got = [(a["rule_id"], a["triggered_at"]) for a in call("GET", "/users/k/alerts")["alerts"]]
        assert len(call("GET", "/users/k/rules")["rules"]) == len(rules), "rules were lost"
        process.kill()
        process.wait()
    missing, extra = set(expected) - set(got), len(got) - len(set(got) & set(expected))
    print(f"{len(expected)} alerts expected, {len(got)} raised, {len(missing)} missing, {extra} extra or repeated, {KILLS} kills")
    sys.exit(1 if missing or extra else 0)


if __name__ == "__main__":
    main()
