"""The agreed shape of each table, and how each type is written down for comparing.

Postgres and Spark print the same value differently. Before two rows can be
fingerprinted, each value needs one spelling that both sides agree on.
"""

import re
from dataclasses import dataclass

import yaml

UNCHANGED = "__debezium_unavailable_value"  # Debezium's stand-in for a long value it wasn't sent


@dataclass(frozen=True)
class Column:
    name: str
    type: str

    @property
    def spark_type(self) -> str:
        if m := re.fullmatch(r"numeric\((\d+),(\d+)\)", self.type):
            return f"decimal({m[1]},{m[2]})"
        return {
            "bigint": "bigint",
            "integer": "int",
            "text": "string",
            "boolean": "boolean",
            "timestamptz": "timestamp",
        }[self.type]

    def in_postgres(self) -> str:
        """SQL for the agreed spelling, in Postgres."""
        if self.type == "timestamptz":
            return f"(extract(epoch FROM {self.name}) * 1000000)::bigint::text"
        return f"{self.name}::text"

    def in_spark(self, name: str | None = None) -> str:
        """SQL for the agreed spelling, in Spark."""
        name = name or self.name
        if self.type == "timestamptz":
            return f"cast(unix_micros({name}) AS string)"
        return f"cast({name} AS string)"

    def from_event(self, raw: str) -> str:
        """SQL turning Debezium's text into the right Spark type, or null if it doesn't fit."""
        if self.type.startswith("numeric"):
            # A plain cast would quietly round 9.999 to 10.00.
            typed = f"try_cast({raw} AS {self.spark_type})"
            return f"CASE WHEN {typed} = try_cast({raw} AS decimal(38,12)) THEN {typed} END"
        return f"try_cast({raw} AS {self.spark_type})"

    def from_agreed(self, raw: str) -> str:
        if self.type == "timestamptz":
            return f"timestamp_micros(cast({raw} AS bigint))"
        return f"cast({raw} AS {self.spark_type})"


@dataclass(frozen=True)
class Table:
    name: str
    columns: tuple[Column, ...]

    def _row_text(self, spell) -> str:
        # The length in front keeps ('ab','c') and ('a','bc') apart. Null gets its own mark.
        return "||".join(
            f"coalesce(length({s})::text||':'||{s},'~')" if pg else
            f"coalesce(concat(cast(length({s}) AS string),':',{s}),'~')"
            for pg, s in (spell(c) for c in self.columns)
        )

    def hash_in_postgres(self) -> str:
        return f"md5({self._row_text(lambda c: (True, c.in_postgres()))})"

    def hash_in_spark(self) -> str:
        return f"md5({self._row_text(lambda c: (False, c.in_spark()))})"


def load(path: str) -> dict[str, Table]:
    with open(path) as f:
        raw = yaml.safe_load(f)["tables"]
    tables = {}
    for name, columns in raw.items():
        if "id" not in columns:
            raise ValueError(f"{name} needs a primary key called id")
        tables[name] = Table(name, tuple(Column(c, t) for c, t in columns.items()))
        for c in tables[name].columns:
            _ = c.spark_type  # fails early on a type we don't support
    return tables


def actual_columns(conn, table: str) -> dict[str, str]:
    """The table's columns as Postgres has them now."""
    rows = conn.execute(
        """SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
           WHERE attrelid = to_regclass(%s) AND attnum > 0 AND NOT attisdropped""",
        (f"public.{table}",),
    ).fetchall()
    return {n: t.replace("timestamp with time zone", "timestamptz") for n, t in rows}


def differences(table: Table, actual: dict[str, str]) -> tuple[list[str], list[str]]:
    """What breaks the contract, and what is merely new."""
    breaks = []
    for c in table.columns:
        if c.name not in actual:
            breaks.append(f"column {c.name} has gone")
        elif actual[c.name] != c.type:
            breaks.append(f"column {c.name} is now {actual[c.name]}, agreed as {c.type}")
    agreed = {c.name for c in table.columns}
    return breaks, sorted(set(actual) - agreed)
