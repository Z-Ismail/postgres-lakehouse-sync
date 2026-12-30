"""A repair must never undo a newer change. Needs the whole stack running, without a writer."""

import psycopg
import pytest

from pgsync import config, lake
from pgsync.writer import Writer

ROW = 901  # an order without a long note, which Postgres would not send again


@pytest.fixture(scope="module")
def writer():
    return Writer(lake.spark("test-repair"))


def ask(writer, seen, new, status):
    check = writer.control.execute(
        "INSERT INTO checks (table_name, verdict, as_of) VALUES ('orders','wrong',now())"
        " RETURNING id").fetchone()[0]
    good = {"id": str(ROW), "customer_id": "1", "status": status, "total": "9.99",
            "notes": None, "updated_at": "0"}
    writer.control.execute(
        "INSERT INTO repairs (check_id, table_name, row_id, kind, seen_lsn, new_lsn, row_data)"
        " VALUES (%s,'orders',%s,'different',%s,%s,%s)",
        (check, ROW, seen, new, psycopg.types.json.Json(good)))
    writer.repair(writer.tables["orders"])


def now(writer):
    return writer.spark.sql(
        f"SELECT status, _lsn FROM lake.shop.orders WHERE id = {ROW}").first()


def test_a_repair_is_ignored_once_the_row_has_changed(writer):
    before = now(writer)
    ask(writer, before._lsn - 1, before._lsn + 1, "stale")
    assert now(writer) == before


def test_a_repair_applies_to_the_version_it_saw_and_a_later_change_still_wins(writer):
    with psycopg.connect(config.SOURCE, autocommit=True) as source:
        while writer.step(source):
            pass
        before = now(writer)
        ask(writer, before._lsn, before._lsn, "repaired")
        assert now(writer).status == "repaired"
        source.execute("UPDATE orders SET status = 'newest' WHERE id = %s", (ROW,))
        for _ in range(20):
            writer.step(source)
            if now(writer).status == "newest":
                return
    raise AssertionError("the newer change never arrived")
