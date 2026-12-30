"""Breaks the sync on purpose, and records whether the checker notices.

The shop stays busy throughout. It never touches the first 1,000 orders, so the rows
broken here stay broken until something repairs them, and the right answer is known.
"""

import json
import logging
import os
import random
import signal
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone

import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition

from . import capture, config, contract, lake
from .checker import KINDS, Checker
from .shop import Shop

QUIET = 1000


class Bench:
    def __init__(self, rate: float = 40):
        self.rate = rate
        self.source = psycopg.connect(config.SOURCE, autocommit=True)
        self.control = psycopg.connect(config.control_dsn(), autocommit=True)
        self.spark = lake.spark("pgsync-faults")
        self.checker = Checker(self.spark)
        self.writer = None
        self.busy = False

    # Moving parts

    def start_writer(self) -> None:
        log = open(os.path.join(tempfile.gettempdir(), "pgsync-writer.log"), "a")  # noqa: SIM115
        self.writer = subprocess.Popen(
            [sys.executable, "-m", "pgsync.cli", "write"], stdout=log, stderr=log,
            start_new_session=True,
        )

    def kill_writer(self) -> None:
        os.killpg(self.writer.pid, signal.SIGKILL)
        self.writer.wait()

    def start_traffic(self) -> None:
        self.busy = True

        def work():
            shop = Shop(seed=random.randint(1, 10**6), leave=QUIET)
            while self.busy:
                shop.run(0.5, self.rate)

        self.traffic = threading.Thread(target=work, daemon=True)
        self.traffic.start()

    def stop_traffic(self) -> None:
        self.busy = False
        self.traffic.join()

    def wait_capture(self, state: str = "RUNNING", timeout: float = 60) -> None:
        deadline = time.time() + timeout
        while capture.status() != state:
            if time.time() > deadline:
                raise TimeoutError(f"Debezium is {capture.status()}, expected {state}")
            time.sleep(0.5)

    def settle(self) -> None:
        """Wait until everything sent so far has reached every table.

        With the shop paused, that means until nothing more is being sent either.
        """
        end = None
        while end != (end := self.queue_end()):
            while self.control.execute(
                "SELECT min(applied_pos) FROM table_state WHERE state = 'running'"
            ).fetchone()[0] < end - 1:
                time.sleep(0.5)
            if self.busy:
                return
            time.sleep(10)

    def queue_end(self) -> int:
        c = Consumer({"bootstrap.servers": config.KAFKA, "group.id": "pgsync-faults"})
        try:
            return c.get_watermark_offsets(TopicPartition(config.TOPIC, 0), timeout=10)[1]
        finally:
            c.close()

    def edit_copy(self, sql: str) -> None:
        """Change the copy behind the sync's back, retrying if the writer gets there first."""
        lake.set_progress(self.spark, None)
        for attempt in range(8):
            try:
                self.spark.sql(sql)
                return
            except Exception:
                if attempt == 7:
                    raise
                time.sleep(1)

    def quiet_orders(self, n: int) -> list[int]:
        """Orders the shop leaves alone that still exist, so every run has something to break."""
        rows = self.source.execute(
            "SELECT id FROM orders WHERE id BETWEEN 502 AND %s ORDER BY id LIMIT %s", (QUIET, n)
        ).fetchall()
        assert len(rows) == n, "not enough untouched orders left, start with a fresh shop"
        return [r[0] for r in rows]

    # What gets recorded

    def judge(self, name: str, table: str, expected: dict[str, set[int]], note: str = "") -> dict:
        """Check, compare with the known answer, repair, and check again."""
        health = {"debezium": capture.status(), "writer": self.writer.poll() is None}
        t0 = time.time()
        found = self.checker.check(table, repair=True)
        t1 = time.time()
        exact = found.verdict != "unknown" and all(
            set(getattr(found, k)) == expected.get(k, set())
            for k in KINDS
        )
        after = found
        if found.wrong:
            self.checker.wait_for_repairs(table)
            after = self.checker.check(table)
        t2 = time.time()
        out = {
            "fault": name,
            "table": table,
            "note": note,
            "health_shown": health,
            "expected": {k: len(v) for k, v in expected.items()},
            "verdict": found.verdict,
            "found": {k: len(getattr(found, k)) for k in KINDS},
            "exactly_right": exact,
            "source_rows": found.source_rows,
            "copy_rows": found.copy_rows,
            "row_count_would_notice": found.source_rows != found.copy_rows,
            "in_flight": found.in_flight,
            "steps": found.steps,
            "examples": {k: getattr(found, k)[:12] for k in KINDS},
            "seconds_to_find": round(t1 - t0, 1),
            "seconds_to_fix_and_confirm": round(t2 - t1, 1) if found.wrong else None,
            "after_repair": after.verdict,
            "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        ok = exact and after.verdict == "matches"
        logging.info("%s  %s", "PASS" if ok else "FAIL", name)
        out["pass"] = ok
        return out


def lost_place(b: Bench) -> dict:
    # The shop pauses while changes are being missed, so the right answer stays exact.
    b.stop_traffic()
    b.settle()
    capture.call("PUT", "/connectors/shop/stop")
    b.wait_capture("STOPPED")
    b.source.execute("SELECT pg_drop_replication_slot(%s)", (config.SLOT,))
    rows = b.quiet_orders(80)
    gone, changed = rows[:50], rows[50:]
    b.source.execute("DELETE FROM orders WHERE id = ANY(%s)", (gone,))
    b.source.execute("UPDATE orders SET status = 'refunded' WHERE id = ANY(%s)", (changed,))
    capture.start(contract.load(config.CONTRACT), **{"snapshot.mode": "when_needed"})
    capture.call("PUT", "/connectors/shop/resume")
    b.wait_capture()
    b.settle()  # every table is being copied again, which takes a while
    b.start_traffic()
    return b.judge("Lost its place, copied everything again", "orders", {"leftover": set(gone)})


def discarded(b: Bench) -> dict:
    b.stop_traffic()
    b.settle()
    b.kill_writer()
    rows = b.quiet_orders(40)
    changed, gone = rows[:30], rows[30:]
    b.source.execute("UPDATE orders SET status = 'on hold' WHERE id = ANY(%s)", (changed,))
    b.source.execute("DELETE FROM orders WHERE id = ANY(%s)", (gone,))
    time.sleep(4)
    # Stand in for the queue's time limit running out while nobody was reading.
    part = {"topic": config.TOPIC, "partition": 0, "offset": b.queue_end()}
    subprocess.run(
        ["docker", "compose", "exec", "-T", "kafka", "sh", "-c",
         "cat > /tmp/d.json && /opt/kafka/bin/kafka-delete-records.sh"
         " --bootstrap-server localhost:9092 --offset-json-file /tmp/d.json"],
        input=json.dumps({"version": 1, "partitions": [part]}),
        text=True, check=True, capture_output=True,
    )
    b.start_writer()
    b.start_traffic()
    return b.judge("Changes discarded before they were read", "orders",
                   {"different": set(changed), "leftover": set(gone)})


def killed(b: Bench) -> dict:
    kills = 5
    for _ in range(kills):
        time.sleep(random.uniform(10, 16))
        b.kill_writer()
        b.start_writer()
    out = b.judge("Writer killed while saving", "orders", {}, f"Killed {kills} times")
    # Since the last deliberate gap, every queue position must be logged once.
    floor = b.control.execute(
        "SELECT coalesce(max((regexp_match(detail, 'to (\\d+)'))[1]::bigint), -1) FROM incidents"
        " WHERE kind = 'changes_lost'").fetchone()[0]
    n, distinct = b.spark.sql(
        f"SELECT count(*), count(DISTINCT pos) FROM {lake.LOG} WHERE pos > {floor}").first()
    out["log_rows"], out["log_duplicates"] = n, n - distinct
    out["pass"] = out["pass"] and n == distinct
    return out


def deleted_by_hand(b: Bench) -> dict:
    b.edit_copy("DELETE FROM lake.shop.orders WHERE id BETWEEN 201 AND 240")
    return b.judge("Rows deleted from the copy", "orders", {"missing": set(range(201, 241))})


def price_changed(b: Bench) -> dict:
    was = b.source.execute("SELECT unit_price FROM order_items WHERE id = 301").fetchone()[0]
    b.edit_copy(
        "UPDATE lake.shop.order_items SET unit_price = unit_price + 0.01 WHERE id = 301")
    out = b.judge("One price changed in the copy", "order_items", {"different": {301}})
    out["example"] = {"id": 301, "postgres": str(was), "copy": str(was + type(was)("0.01"))}
    return out


def swapped(b: Bench) -> dict:
    """One row lost and another left behind, so the totals still agree."""
    b.edit_copy("DELETE FROM lake.shop.orders WHERE id IN (0, 401)")
    b.edit_copy("INSERT INTO lake.shop.orders SELECT 0, customer_id, status, total, notes,"
                " updated_at, false, _lsn FROM lake.shop.orders WHERE id = 402")
    return b.judge("One row lost, another left behind", "orders",
                   {"missing": {401}, "leftover": {0}})


def doubled(b: Bench) -> dict:
    b.edit_copy("INSERT INTO lake.shop.orders SELECT * FROM lake.shop.orders WHERE id = 501")
    return b.judge("One row copied twice", "orders", {"repeated": {501}})


def resent(b: Bench) -> dict:
    end = b.queue_end()
    c = Consumer({"bootstrap.servers": config.KAFKA, "group.id": "pgsync-faults"})
    c.assign([TopicPartition(config.TOPIC, 0, max(0, end - 3000))])
    old = []
    while len(old) < 2500:
        old += [m for m in c.consume(1000, timeout=5) if not m.error()]
    c.close()
    random.shuffle(old)
    p = Producer({"bootstrap.servers": config.KAFKA})
    for m in old:
        p.produce(config.TOPIC, key=m.key(), value=m.value())
    p.flush()
    out = b.judge("Changes repeated, out of order", "orders", {}, f"{len(old)} old changes resent")
    out["resent"] = len(old)
    return out


def type_changed(b: Bench) -> dict:
    b.source.execute("ALTER TABLE products ALTER COLUMN price TYPE numeric(14,4)")
    b.source.execute("UPDATE products SET price = 9.9999 WHERE id = 1")
    time.sleep(6)
    stopped = b.checker.check("products")
    others = b.checker.check("orders")
    with open(config.CONTRACT) as f:
        old = f.read()
    try:
        with open(config.CONTRACT, "w") as f:
            f.write(old.replace(" price: numeric(12,2)", " price: numeric(14,4)"))
        time.sleep(5)
        b.settle()
        out = b.judge("A column changed type", "products", {})
        out["while_stopped"] = {"products": stopped.reason, "orders": others.verdict}
        out["pass"] = (out["pass"] and stopped.verdict == "unknown"
                       and others.verdict == "matches")
        out["note"] = "Stopped one table, then carried on once the new type was agreed"
        return out
    finally:
        b.source.execute("UPDATE products SET price = round(price, 2) WHERE id = 1")
        b.settle()
        b.source.execute("ALTER TABLE products ALTER COLUMN price TYPE numeric(12,2)")
        with open(config.CONTRACT, "w") as f:
            f.write(old)
        time.sleep(15)


def emptied(b: Bench) -> dict:
    """Debezium leaves out TRUNCATE unless it's told not to."""
    b.stop_traffic()
    b.settle()
    ids = {r[0] for r in b.source.execute("SELECT id FROM payments").fetchall()}
    b.source.execute("TRUNCATE payments")
    out = b.judge("A table emptied in Postgres", "payments", {"leftover": ids})
    b.start_traffic()
    return out


def measure_lag(stop: threading.Event, seconds: list[float]) -> None:
    """How long a change takes to be readable in every table, again and again."""
    b = Bench.__new__(Bench)  # its own connections, and no second Spark
    b.source = psycopg.connect(config.SOURCE, autocommit=True)
    b.control = psycopg.connect(config.control_dsn(), autocommit=True)
    while not stop.is_set():
        began = time.time()
        b.source.execute(f"INSERT INTO {config.MARKER} DEFAULT VALUES")
        time.sleep(1)
        end = b.queue_end() - 1  # at or just past the marker, so this never flatters
        while b.control.execute(
            "SELECT min(applied_pos) FROM table_state").fetchone()[0] < end:
            time.sleep(0.2)
        seconds.append(time.time() - began)


def nothing_wrong(b: Bench, minutes: float = 20) -> dict:
    """No fault at all. Any 'wrong' here would be a false alarm."""
    until, verdicts, compared, waiting = time.time() + minutes * 60, [], 0, 0
    tables = list(contract.load(config.CONTRACT))
    before, stop, lags = b.queue_end(), threading.Event(), []
    probe = threading.Thread(target=measure_lag, args=(stop, lags))
    probe.start()
    while time.time() < until:
        r = b.checker.check(tables[len(verdicts) % len(tables)])
        verdicts.append(r.verdict)
        compared += r.source_rows or 0
        waiting += r.in_flight
    stop.set()
    probe.join()
    lags.sort()
    return {
        "fault": "Nothing goes wrong",
        "minutes": minutes,
        "changes_during_run": b.queue_end() - before,
        "checks": len(verdicts),
        "false_alarms": verdicts.count("wrong"),
        "could_not_check": verdicts.count("unknown"),
        "rows_compared": compared,
        "lag_seconds": {"tries": len(lags), "median": round(lags[len(lags) // 2], 1),
                        "95 in 100": round(lags[int(len(lags) * 0.95)], 1)},
        "rows_left_for_next_check": waiting,
        "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "pass": set(verdicts) == {"matches"},
    }


FAULTS = {
    f.__name__: f
    for f in (
        deleted_by_hand, price_changed, swapped, doubled, resent, killed, discarded,
        type_changed, lost_place, emptied, nothing_wrong,
    )
}


def run(names: list[str], path: str) -> int:
    b = Bench()
    b.start_writer()
    b.start_traffic()
    results = {}
    if os.path.exists(path):  # running one fault again replaces only its own result
        with open(path) as f:
            results = {r["name"]: r for r in json.load(f)}
    try:
        for name in names or FAULTS:
            logging.info("breaking: %s", name)
            try:
                results[name] = {"name": name, **FAULTS[name](b)}
            except Exception as e:
                logging.exception("%s could not run", name)
                results[name] = {
                    "name": name, "fault": name, "pass": False, "error": repr(e)[:500]
                }
            with open(path, "w") as f:
                everything = list(results.values())
                json.dump(everything, f, indent=1, default=str)
    finally:
        b.stop_traffic()
        b.kill_writer()
    return 0 if all(r["pass"] for r in results.values()) else 1
