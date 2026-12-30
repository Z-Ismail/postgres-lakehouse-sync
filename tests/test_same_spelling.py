"""Postgres and Spark must fingerprint the same row the same way. Needs the source database."""

import random
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import psycopg
import pytest
from pyspark.sql import SparkSession

from pgsync import config
from pgsync.contract import Column, Table

TABLE = Table("spelling", (
    Column("id", "bigint"), Column("words", "text"), Column("price", "numeric(12,2)"),
    Column("n", "integer"), Column("yes", "boolean"), Column("at", "timestamptz"),
))
WORDS = ["", " ", "~", "2:ab", "naïve", "e\u0301", "🚲 bike", "line\nbreak", "tab\t", "a" * 9000,
         "'quoted' \"twice\"", "back\\slash", "نص", None]
PRICES = [Decimal(x) for x in ("0.00", "-0.01", "9999999999.99", "-1.50", "10.00")] + [None]
TIMES = [
    datetime(1969, 12, 31, 23, 59, 59, 999999, timezone.utc),
    datetime(1900, 1, 1, tzinfo=timezone.utc),
    datetime(2026, 3, 29, 1, 30, 0, 1, timezone.utc),
    datetime(9999, 12, 31, 23, 59, 59, 999999, timezone.utc),
    None,
]


@pytest.fixture(scope="module")
def rows():
    r = random.Random(7)
    out = [(i, w, PRICES[i % 6], i - 5, [True, False, None][i % 3], TIMES[i % 5])
           for i, w in enumerate(WORDS)]
    for i in range(100, 2100):
        out.append((
            i - 1100, "".join(chr(r.choice([r.randint(32, 0x2FF), r.randint(0x1F300, 0x1F5FF)]))
                              for _ in range(r.randint(0, 12))),
            Decimal(r.randint(-10**12, 10**12)) / 100, r.randint(-(2**31), 2**31 - 1),
            r.random() < 0.5,
            datetime(2000, 1, 1, tzinfo=timezone.utc)
            + timedelta(microseconds=r.randint(-(10**15), 10**15)),
        ))
    return out


def test_every_row_gets_the_same_fingerprint(rows):
    rows = list({r[0]: r for r in rows}.values())
    with psycopg.connect(config.SOURCE) as c:
        c.execute("CREATE TEMP TABLE spelling (id bigint, words text, price numeric(12,2),"
                  " n integer, yes boolean, at timestamptz)")
        c.cursor().executemany("INSERT INTO spelling VALUES (%s,%s,%s,%s,%s,%s)", rows)
        theirs = dict(c.execute(f"SELECT id, {TABLE.hash_in_postgres()} FROM spelling").fetchall())
    spark = SparkSession.builder.master("local[1]").config(
        "spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate()
    schema = ", ".join(f"{c.name} {c.spark_type}" for c in TABLE.columns)
    spark.createDataFrame(rows, schema).createOrReplaceTempView("spelling")
    ours = {r[0]: r[1] for r in
            spark.sql(f"SELECT id, {TABLE.hash_in_spark()} FROM spelling").collect()}
    assert ours == theirs
    assert len(set(ours.values())) == len(rows)


def test_a_price_that_would_be_rounded_is_refused():
    spark = SparkSession.builder.master("local[1]").getOrCreate()
    price = Column("price", "numeric(12,2)")
    bad, good = price.from_event("'9.9999'"), price.from_event("'9.90'")
    got = spark.sql(f"SELECT {bad}, {good}").first()
    assert got[0] is None and got[1] == Decimal("9.90")
