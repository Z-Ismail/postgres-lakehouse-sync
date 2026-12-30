"""Moves changes from Kafka into Iceberg.

Kafka -> change log -> one table each. The change log is written first and is the
record everything else can be rebuilt from. Every commit carries the queue position
it reached, so data and progress can't disagree, however the process dies.
"""

import json
import logging
import time
from multiprocessing.pool import ThreadPool

import psycopg
from confluent_kafka import Consumer, KafkaException, TopicPartition

from . import config, lake
from .contract import UNCHANGED, Table, actual_columns, differences, load

BATCH = 200_000


class Writer:
    def __init__(self, spark):
        self.spark = spark
        self.tables = load(config.CONTRACT)
        self.control = psycopg.connect(config.control_dsn(), autocommit=True)
        self.queue = Consumer({"bootstrap.servers": config.KAFKA, "group.id": "pgsync-offsets"})
        self.new_columns: dict[str, list[str]] = {}
        self.pool = ThreadPool(4)
        self.snapshots: dict[str, int | None] = {}
        lake.create_tables(spark, self.tables)
        for table in self.tables.values():
            if not lake.same_shape(spark, table):
                self._reshape(table)
        # Iceberg is the truth about progress. The control database is only told about it.
        self.logged = lake.progress(spark, lake.LOG)
        self.applied = {t: lake.progress(spark, f"lake.shop.{t}") for t in self.tables}
        for t in self.tables:
            self._report(t)

    # Kafka to the change log

    def collect(self) -> int:
        part = TopicPartition(config.TOPIC, 0)
        try:
            low, high = self.queue.get_watermark_offsets(part, timeout=10)
        except KafkaException as e:
            if "UNKNOWN" not in str(e):
                raise
            return 0  # Debezium hasn't sent anything yet, so the queue doesn't exist
        start = self.logged + 1
        if start < low:
            lake.incident(
                self.control,
                "changes_lost",
                f"Kafka discarded positions {start} to {low - 1} before they were read",
            )
            start = low
        end = min(high, start + BATCH)
        if end <= start:
            return 0
        events = (
            self.spark.read.format("kafka")
            .option("kafka.bootstrap.servers", config.KAFKA)
            .option("subscribe", config.TOPIC)
            .option("startingOffsets", json.dumps({config.TOPIC: {"0": start}}))
            .option("endingOffsets", json.dumps({config.TOPIC: {"0": end}}))
            .option("minPartitions", "2" if end - start > 20_000 else "1")
            .load()
        )
        events.selectExpr("offset AS pos", "cast(value AS string) AS v").selectExpr(
            "pos",
            "get_json_object(v, '$.source.table') AS table_name",
            "get_json_object(v, '$.op') AS op",
            "cast(coalesce(get_json_object(v, '$.after.id'),"
            " get_json_object(v, '$.before.id')) AS bigint) AS id",
            "cast(get_json_object(v, '$.source.lsn') AS bigint) AS lsn",
            "cast(get_json_object(v, '$.source.txId') AS bigint) AS txid",
            "timestamp_millis(cast(get_json_object(v, '$.source.ts_ms') AS bigint))"
            " AS committed_at",
            "get_json_object(v, '$.after') AS row_data",
        ).where("table_name IS NOT NULL").createOrReplaceTempView("incoming")
        lake.set_progress(self.spark, end - 1)
        self.spark.sql(f"INSERT INTO {lake.LOG} SELECT * FROM incoming")
        self.logged = end - 1
        return end - start

    # The change log to one table

    def apply(self, table: Table) -> int:
        """Bring one table up to the end of the change log."""
        name, start = table.name, self.applied[table.name]
        if start >= self.logged:
            return 0
        raw = {c.name: f"get_json_object(row_data, '$.{c.name}')" for c in table.columns}
        latest = ", ".join(
            # A long value that didn't change arrives as a placeholder. Keep the last real one.
            f"max_by({raw[c.name]}, struct(lsn, pos)) FILTER (WHERE op <> 'd' AND"
            f" coalesce({raw[c.name]}, '') <> '{UNCHANGED}') AS {c.name}_v,"
            f" bool_and(op <> 'd' AND coalesce({raw[c.name]}, '') = '{UNCHANGED}') AS {c.name}_u"
            for c in table.columns
        )
        typed = ", ".join(
            f"CASE WHEN NOT _gone THEN {c.from_event(c.name + '_v')} END AS {c.name},"
            f" {c.name}_u"
            for c in table.columns
            if c.name != "id"
        )
        misfit = " OR ".join(
            f"(NOT _gone AND {c.name}_v IS NOT NULL AND {c.from_event(c.name + '_v')} IS NULL)"
            for c in table.columns
        )
        batch = self.spark.sql(
            f"""SELECT id, max_by(op, struct(lsn, pos)) = 'd' AS _gone, max(lsn) AS _lsn, {latest}
            FROM {lake.LOG}
            WHERE table_name = '{name}' AND pos > {start} AND pos <= {self.logged}
            GROUP BY id"""
        ).selectExpr("*", f"({misfit}) AS _misfit").persist()
        try:
            batch.createOrReplaceTempView(f"batch_{name}")
            rows, misfits = self.spark.sql(
                f"SELECT count(*), coalesce(sum(int(_misfit)), 0) FROM batch_{name}"
            ).first()
            if misfits:
                self._report(name, "stopped", f"{misfits} rows don't fit the agreed types")
                return 0
            if rows:
                lake.set_progress(self.spark, self.logged)
                columns = [c.name for c in table.columns if c.name != "id"]
                self._merge(
                    f"""MERGE INTO lake.shop.{name} t
                    USING (SELECT id, _gone, _lsn, {typed} FROM batch_{name}) b ON t.id = b.id
                    WHEN MATCHED AND b._lsn > t._lsn THEN UPDATE SET
                      {", ".join(f"{c} = CASE WHEN b.{c}_u THEN t.{c} ELSE b.{c} END"
                                 for c in columns)},
                      _gone = b._gone, _lsn = b._lsn
                    WHEN NOT MATCHED THEN INSERT (id, {", ".join(columns)}, _gone, _lsn)
                      VALUES (b.id, {", ".join(f"b.{c}" for c in columns)}, b._gone, b._lsn)"""
                )
                self.snapshots.pop(name, None)
            self.applied[name] = self.logged
            self._report(name)
            return rows
        finally:
            batch.unpersist()

    def _merge(self, sql: str) -> None:
        """Run a merge, again if something else changed the table at the same moment."""
        for attempt in range(5):
            try:
                self.spark.sql(sql)
                return
            except Exception as e:
                if "conflict" not in str(e).lower() or attempt == 4:
                    raise
                logging.info("another job changed the table first, trying again")
                time.sleep(attempt + 1)

    # Repairs found by the checker

    def repair(self, table: Table) -> int:
        """Apply waiting repairs, unless the row has changed since it was compared."""
        waiting = self.control.execute(
            """SELECT id, row_id, kind, seen_lsn, new_lsn, row_data::text FROM repairs
               WHERE table_name = %s AND applied_at IS NULL ORDER BY id LIMIT 200000""",
            (table.name,),
        ).fetchall()
        if not waiting:
            return 0
        latest = {r[1]: r for r in waiting}
        self.spark.createDataFrame(
            [r[1:] for r in latest.values()],
            "id bigint, kind string, seen bigint, _lsn bigint, row_data string",
        ).createOrReplaceTempView("fixes")
        columns = [c for c in table.columns if c.name != "id"]
        values = ", ".join(
            f"{c.from_agreed(f'''get_json_object(row_data, '$.{c.name}')''')} AS {c.name}"
            for c in columns
        )
        names = [c.name for c in columns]
        lake.set_progress(self.spark, self.applied[table.name])
        if any(r[2] == "repeated" for r in latest.values()):
            # Two rows with one key can't both be right. Clear them, and the merge adds one back.
            self._merge(
                f"""DELETE FROM lake.shop.{table.name} WHERE id IN (
                  SELECT f.id FROM fixes f JOIN lake.shop.{table.name} t ON t.id = f.id
                  WHERE f.kind = 'repeated' GROUP BY f.id, f.seen HAVING max(t._lsn) = f.seen)"""
            )
        self._merge(
            f"""MERGE INTO lake.shop.{table.name} t
            USING (SELECT id, row_data IS NULL AS _gone, seen, _lsn, {values} FROM fixes) b
            ON t.id = b.id
            WHEN MATCHED AND t._lsn = b.seen THEN UPDATE SET
              {", ".join(f"{c} = b.{c}" for c in names)}, _gone = b._gone, _lsn = b._lsn
            WHEN NOT MATCHED THEN
              INSERT (id, {", ".join(names)}, _gone, _lsn)
              VALUES (b.id, {", ".join(f"b.{c}" for c in names)}, b._gone, b._lsn)"""
        )
        self.control.execute(
            "UPDATE repairs SET applied_at = now() WHERE id = ANY(%s)", ([r[0] for r in waiting],)
        )
        self.snapshots.pop(table.name, None)
        self._report(table.name)
        return len(waiting)

    # The contract

    def allowed(self, source: psycopg.Connection) -> list[Table]:
        """The tables Postgres still agrees with us about."""
        fresh = load(config.CONTRACT)
        for name, table in fresh.items():
            if name in self.tables and table != self.tables[name]:
                self._reshape(table)
                self.applied[name] = -1
        self.tables = fresh
        good = []
        for name, table in self.tables.items():
            breaks, new = differences(table, actual_columns(source, name))
            if breaks:
                self._report(name, "stopped", "; ".join(breaks))
                continue
            if new and new != self.new_columns.get(name):
                lake.incident(self.control, "new_column", f"{name}: {', '.join(new)} not copied")
                self.new_columns[name] = new
            good.append(table)
        return good

    def _reshape(self, new: Table) -> None:
        """Rebuild a table in its new shape from the change log."""
        logging.info("%s has a new shape, rebuilding it from the change log", new.name)
        self.spark.sql(f"DROP TABLE lake.shop.{new.name}")
        lake.create_copy(self.spark, new)
        self.snapshots.pop(new.name, None)

    def _report(self, name: str, state: str = "running", reason: str | None = None) -> None:
        if name not in self.snapshots:
            self.snapshots[name] = lake.current_snapshot(self.spark, f"lake.shop.{name}")
        self.control.execute(
            """INSERT INTO table_state (table_name, applied_pos, snapshot_id, state, reason)
               VALUES (%s, %s, %s, %s, %s)
               ON CONFLICT (table_name) DO UPDATE SET applied_pos = excluded.applied_pos,
                 snapshot_id = excluded.snapshot_id, state = excluded.state,
                 reason = excluded.reason, updated_at = now()""",
            (name, self.applied[name], self.snapshots[name], state, reason),
        )

    def step(self, source: psycopg.Connection) -> int:
        moved = self.collect()
        tables = self.allowed(source)
        # Safe side by side: each table is its own commit, and all carry the same position.
        moved += sum(self.pool.map(self.apply, tables))
        for table in tables:
            moved += self.repair(table)
        return moved

    def run(self, pause: float = 1.0) -> None:
        with psycopg.connect(config.SOURCE, autocommit=True) as source:
            while True:
                began = time.time()
                if moved := self.step(source):
                    logging.info("%s changes in %.1f s", moved, time.time() - began)
                else:
                    time.sleep(pause)
