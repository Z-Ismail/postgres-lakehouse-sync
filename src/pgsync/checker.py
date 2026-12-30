"""Proves a copied table matches Postgres, or finds the exact rows that don't.

Comparing two things that keep changing is the hard part. The checker pins one moment:

1. Open a snapshot in Postgres. It shows the table as of that moment for as long as it's open.
2. Add a marker row. Once the marker reaches the copy, so has everything before that moment.
3. Changes made after that moment may have reached the copy too. The change log says which
   transaction made each one, and Postgres says which transactions its snapshot can see.
   Rows touched by a later transaction are left for the next check.
4. Fingerprint blocks of rows on both sides. Split the blocks that differ until the rows are found.
"""

import logging
import time
from dataclasses import dataclass, field

import psycopg
from psycopg.types.json import Json

from . import config, lake
from .contract import Table, load

FANOUT = 64  # how many pieces each block is split into
LEAF = 256  # compare row by row once a block spans this many ids
KINDS = ("missing", "leftover", "different", "repeated")


@dataclass
class Result:
    table: str
    verdict: str = "unknown"  # matches | wrong | unknown
    reason: str | None = None
    source_rows: int | None = None
    copy_rows: int | None = None
    missing: list[int] = field(default_factory=list)
    leftover: list[int] = field(default_factory=list)
    different: list[int] = field(default_factory=list)
    repeated: list[int] = field(default_factory=list)
    in_flight: int = 0
    steps: list[dict] = field(default_factory=list)
    source_ms: float = 0
    check_id: int | None = None

    @property
    def wrong(self) -> int:
        return sum(len(getattr(self, kind)) for kind in KINDS)


def widths(low: int, high: int) -> list[int]:
    """Block sizes for each level, from the whole table down to LEAF or less."""
    size = max(1, -(-(high - low + 1) // FANOUT))
    sizes = [size]
    while size > LEAF:
        size = max(1, -(-size // FANOUT))
        sizes.append(size)
    return sizes


class Checker:
    def __init__(self, spark, patience: float = 120):
        self.spark = spark
        self.patience = patience
        self.control = psycopg.connect(config.control_dsn(), autocommit=True)

    def check(self, name: str, repair: bool = False) -> Result:
        table = load(config.CONTRACT)[name]
        began = time.time()
        result = Result(name)
        with (
            psycopg.connect(config.SOURCE, autocommit=True) as side,
            psycopg.connect(config.SOURCE, autocommit=True) as source,
        ):
            # Any transaction still open right now started after this point in Postgres's log.
            floor = side.execute(
                "SELECT (restart_lsn - '0/0')::bigint FROM pg_replication_slots"
                " WHERE slot_name = %s",
                (config.SLOT,),
            ).fetchone()
            source.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            xmin, xmax, running, lsn, as_of = source.execute(
                """SELECT pg_snapshot_xmin(s)::text::bigint, pg_snapshot_xmax(s)::text::bigint,
                     ARRAY(SELECT x::text::bigint FROM pg_snapshot_xip(s) x),
                     (pg_current_wal_lsn() - '0/0')::bigint, clock_timestamp()
                   FROM pg_current_snapshot() s"""
            ).fetchone()
            marker = side.execute(
                f"INSERT INTO {config.MARKER} DEFAULT VALUES RETURNING id"
            ).fetchone()[0]
            state = self._wait(name, marker, result)
            if state and floor and floor[0] is not None:
                pos, snapshot = state
                later = self._changed_later(name, pos, xmin, xmax, running, lsn)
                result.in_flight = len(later)
                fixes = self._compare(source, table, snapshot, later, result)
                self._save(result, as_of, began)
                if repair and fixes:
                    self._ask_for_repair(source, table, result, fixes, floor[0])
            else:
                result.reason = result.reason or "the replication slot is missing"
                self._save(result, as_of, began)
            source.execute("ROLLBACK")
        logging.info(
            "%s: %s%s", name, result.verdict, f" ({result.wrong} rows)" if result.wrong else ""
        )
        return result

    def _wait(self, name: str, marker: int, result: Result) -> tuple[int, int] | None:
        """Wait for the marker to reach this table. A slow copy is 'unknown', never 'wrong'."""
        deadline = time.time() + self.patience
        pos = None
        while time.time() < deadline:
            row = self.control.execute(
                "SELECT applied_pos, snapshot_id, state, reason FROM table_state"
                " WHERE table_name = %s",
                (name,),
            ).fetchone()
            if row and row[2] == "stopped":
                result.reason = f"copying is stopped: {row[3]}"
                return None
            if pos is None and row:  # no row means the writer has yet to start
                found = self.spark.sql(
                    f"SELECT min(pos) FROM {lake.LOG}"
                    f" WHERE table_name = '{config.MARKER}' AND id = {marker}"
                ).first()
                pos = found[0]
            if pos is not None and row and row[0] >= pos and row[1] is not None:
                return row[0], row[1]
            time.sleep(0.5)
        result.reason = f"the copy is more than {self.patience:.0f} s behind"
        return None

    def _changed_later(self, name, pos, xmin, xmax, running, lsn) -> list[int]:
        """Rows in the copy already touched by something the Postgres snapshot can't see."""
        hidden = f"txid >= {xmax}"
        if running:
            hidden += f" OR txid IN ({','.join(map(str, running))})"
        rows = self.spark.sql(
            f"""SELECT DISTINCT id FROM {lake.LOG}
            WHERE table_name = '{name}' AND pos <= {pos} AND (
              (op <> 'r' AND txid >= {xmin} AND ({hidden})) OR (op = 'r' AND lsn > {lsn}))"""
        ).collect()
        return [r[0] for r in rows]

    # Comparing

    def _compare(self, source, table: Table, snapshot, later, result) -> list[tuple]:
        copy = f"lake.shop.{table.name} VERSION AS OF {snapshot}"
        low, high = source.execute(f"SELECT min(id), max(id) FROM {table.name}").fetchone()
        clow, chigh = self.spark.sql(f"SELECT min(id), max(id) FROM {copy}").first()
        lows = [x for x in (low, clow) if x is not None]
        if not lows:
            result.verdict, result.source_rows, result.copy_rows = "matches", 0, 0
            return []
        low, high = min(lows), max(x for x in (high, chigh) if x is not None)

        self.spark.createDataFrame([(i,) for i in later], "id bigint").createOrReplaceTempView(
            "later"
        )
        self.spark.sql(
            f"""SELECT id, _lsn, _gone, {table.hash_in_spark()} AS h
            FROM {copy} WHERE id NOT IN (SELECT id FROM later)"""
        ).createOrReplaceTempView("copied")

        suspects = [low]
        previous = high - low + 1
        for level, width in enumerate(widths(low, high)):
            theirs = self._source_prints(
                source, table, suspects, previous, low, width, later, result
            )
            ours = self._copy_prints(suspects, previous, low, width, first=level == 0)
            if level == 0:
                result.source_rows = sum(p[0] for p in theirs.values())
                result.copy_rows = sum(p[0] for p in ours.values())
            blocks = sorted(b for b in theirs.keys() | ours.keys() if theirs.get(b) != ours.get(b))
            result.steps.append(
                {
                    "block_size": width,
                    "compared": len(theirs.keys() | ours.keys()),
                    "differ": len(blocks),
                    "blocks": blocks[:200],
                    "low": low,
                }
            )
            if not blocks:
                result.verdict = "matches"
                return []
            suspects, previous = [low + b * width for b in blocks], width
        return self._rows(source, table, suspects, previous, later, result)

    def _source_prints(self, source, table, suspects, span, low, width, later, result) -> dict:
        began = time.time()
        rows = source.execute(
            f"""SELECT (id - %(low)s) / %(width)s, count(*),
                 sum(('x' || substr(h, 1, 15))::bit(60)::bigint),
                 sum(('x' || substr(h, 16, 15))::bit(60)::bigint)
               FROM (SELECT t.id, {table.hash_in_postgres()} AS h
                     FROM unnest(%(suspects)s::bigint[]) s(start)
                     JOIN {table.name} t ON t.id >= s.start AND t.id < s.start + %(span)s
                     WHERE NOT t.id = ANY(%(later)s)) x
               GROUP BY 1""",
            {"low": low, "width": width, "suspects": suspects, "span": span, "later": later},
        ).fetchall()
        result.source_ms += (time.time() - began) * 1000
        return {r[0]: (r[1], int(r[2]), int(r[3])) for r in rows}

    def _within(self, suspects, span) -> str:
        """SQL for 'in one of these blocks'. The outer bounds let Iceberg skip whole files."""
        low = suspects[0]
        blocks = ",".join(str((s - low) // span) for s in suspects)
        return (
            f"id >= {low} AND id < {suspects[-1] + span}"
            f" AND cast(floor((id - {low}) / {span}) AS bigint) IN ({blocks})"
        )

    def _copy_prints(self, suspects, span, low, width, first) -> dict:
        where = "true" if first else self._within(suspects, span)
        rows = self.spark.sql(
            f"""SELECT cast(floor((id - {low}) / {width}) AS bigint), count(*),
              sum(cast(conv(substr(h, 1, 15), 16, 10) AS decimal(20,0))),
              sum(cast(conv(substr(h, 16, 15), 16, 10) AS decimal(20,0)))
            FROM copied WHERE NOT _gone AND ({where}) GROUP BY 1"""
        ).collect()
        return {r[0]: (r[1], int(r[2]), int(r[3])) for r in rows}

    def _rows(self, source, table, suspects, span, later, result) -> list[tuple]:
        """Compare the last few blocks row by row."""
        began = time.time()
        theirs = dict(
            source.execute(
                f"""SELECT t.id, {table.hash_in_postgres()}
                   FROM unnest(%s::bigint[]) s(start)
                   JOIN {table.name} t ON t.id >= s.start AND t.id < s.start + %s
                   WHERE NOT t.id = ANY(%s)""",
                (suspects, span, later),
            ).fetchall()
        )
        result.source_ms += (time.time() - began) * 1000
        ours, seen, repeated = {}, {}, set()
        for i, version, deleted, h in self.spark.sql(
            f"SELECT id, _lsn, _gone, h FROM copied WHERE {self._within(suspects, span)}"
        ).collect():
            if i in seen:
                repeated.add(i)
            seen[i] = max(version, seen.get(i, version))
            if not deleted:
                ours[i] = h
        result.repeated = sorted(repeated)
        result.missing = sorted(theirs.keys() - ours.keys() - repeated)
        result.leftover = sorted(ours.keys() - theirs.keys() - repeated)
        both = (theirs.keys() & ours.keys()) - repeated
        result.different = sorted(i for i in both if theirs[i] != ours[i])
        if result.wrong:
            result.verdict = "wrong"
        else:
            # Never explain a difference away. The blocks disagreed, so something is off.
            result.reason = "blocks differ, but no wrong row was found"
        return [(i, kind, seen.get(i)) for kind in KINDS for i in getattr(result, kind)]

    # Repairing

    def _ask_for_repair(self, source, table, result, fixes, floor) -> None:
        """Send the right version of each wrong row to the writer.

        `floor` is older than any change that hasn't arrived yet, so stamping the repaired
        row with it means a newer change can always replace the repair, never the reverse.
        """
        wanted = [i for i, kind, _ in fixes if kind != "leftover"]
        pairs = ", ".join(f"'{c.name}', {c.in_postgres()}" for c in table.columns)
        good = dict(
            source.execute(
                f"SELECT id, json_build_object({pairs})::text FROM {table.name}"
                " WHERE id = ANY(%s)",
                (wanted,),
            ).fetchall()
        )
        with self.control.cursor() as cur, cur.copy(
            "COPY repairs (check_id, table_name, row_id, kind, seen_lsn, new_lsn, row_data)"
            " FROM STDIN"
        ) as copy:
            for i, kind, seen in fixes:
                copy.write_row(
                    (result.check_id, table.name, i, kind, seen, max(floor, seen or 0), good.get(i))
                )

    def wait_for_repairs(self, name: str, timeout: float = 900) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if not self.control.execute(
                "SELECT 1 FROM repairs WHERE table_name = %s AND applied_at IS NULL LIMIT 1",
                (name,),
            ).fetchone():
                return True
            time.sleep(0.5)
        return False

    def _save(self, r: Result, as_of, began) -> None:
        r.check_id = self.control.execute(
            """INSERT INTO checks (table_name, verdict, as_of, source_rows, copy_rows, missing,
                 leftover, different, repeated, in_flight, steps, reason, source_ms, took_ms)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
            (
                r.table, r.verdict, as_of, r.source_rows, r.copy_rows, len(r.missing),
                len(r.leftover), len(r.different), len(r.repeated), r.in_flight, Json(r.steps),
                r.reason,
                int(r.source_ms), int((time.time() - began) * 1000),
            ),
        ).fetchone()[0]
