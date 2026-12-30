"""The Spark session, and reading and writing Iceberg."""

import glob
import json
import logging
from datetime import datetime, timedelta, timezone

import boto3
import psycopg
from pyspark.sql import SparkSession

from . import config

LOG = "lake.sync.change_log"


def spark(name: str, cores: int = 2) -> SparkSession:
    c = "spark.sql.catalog.lake"
    s = (
        SparkSession.builder.appName(name)
        .master(f"local[{cores}]")
        .config("spark.jars", ",".join(sorted(glob.glob(f"{config.JARS}/*.jar"))))
        .config("spark.driver.memory", config.SPARK_MEMORY)
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", str(cores * 2))
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(c, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{c}.type", "jdbc")
        .config(f"{c}.uri", f"jdbc:postgresql://{config.CONTROL_HOST}/control")
        .config(f"{c}.jdbc.user", config.CONTROL_USER)
        .config(f"{c}.jdbc.password", config.CONTROL_PASSWORD)
        .config(f"{c}.jdbc.schema-version", "V1")
        .config(f"{c}.warehouse", f"s3://{config.BUCKET}/warehouse")
        .config(f"{c}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{c}.s3.endpoint", config.S3)
        .config(f"{c}.s3.path-style-access", "true")
        .config(f"{c}.s3.access-key-id", config.S3_KEY)
        .config(f"{c}.s3.secret-access-key", config.S3_SECRET)
        .config(f"{c}.client.region", "us-east-1")
        .config(f"{c}.cache-enabled", "false")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    logging.getLogger("py4j").setLevel(logging.ERROR)
    return s


def make_bucket() -> None:
    s3 = boto3.client(
        "s3",
        endpoint_url=config.S3,
        aws_access_key_id=config.S3_KEY,
        aws_secret_access_key=config.S3_SECRET,
        region_name="us-east-1",
    )
    if config.BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=config.BUCKET)


def create_tables(s: SparkSession, tables) -> None:
    s.sql("CREATE NAMESPACE IF NOT EXISTS lake.sync")
    s.sql("CREATE NAMESPACE IF NOT EXISTS lake.shop")
    s.sql(
        f"""CREATE TABLE IF NOT EXISTS {LOG} (
          pos bigint, table_name string, op string, id bigint, lsn bigint, txid bigint,
          committed_at timestamp, row_data string)
        USING iceberg PARTITIONED BY (table_name) TBLPROPERTIES ('format-version'='3')"""
    )
    for t in tables.values():
        create_copy(s, t)


def create_copy(s: SparkSession, table) -> None:
    columns = ", ".join(f"{c.name} {c.spark_type}" for c in table.columns)
    s.sql(
        f"""CREATE TABLE IF NOT EXISTS lake.shop.{table.name} (
          {columns}, _gone boolean, _lsn bigint)
        USING iceberg TBLPROPERTIES (
          'format-version'='3',
          'write.merge.mode'='merge-on-read',
          'write.delete.mode'='merge-on-read',
          'write.update.mode'='merge-on-read')"""
    )


def same_shape(s: SparkSession, table) -> bool:
    have = [(f.name, f.dataType.simpleString()) for f in s.table(f"lake.shop.{table.name}").schema]
    return have[:-2] == [(c.name, c.spark_type) for c in table.columns]


PROGRESS = "pgsync.position"


def set_progress(s: SparkSession, pos: int | None) -> None:
    """Make every commit from now on carry this position, in the same atomic step as its rows."""
    key = f"spark.sql.iceberg.snapshot-property.{PROGRESS}"
    if pos is None:
        s.conf.unset(key)
    else:
        s.conf.set(key, str(pos))


def progress(s: SparkSession, table: str) -> int:
    """The last queue position whose changes are in this table. -1 if none."""
    row = s.sql(
        f"SELECT max(cast(summary['{PROGRESS}'] AS bigint)) FROM {table}.snapshots"
    ).first()
    return -1 if row[0] is None else row[0]


def current_snapshot(s: SparkSession, table: str) -> int | None:
    row = s.sql(
        f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'"
    ).first()
    return row[0] if row else None


def incident(control: psycopg.Connection, kind: str, detail: str) -> None:
    control.execute("INSERT INTO incidents (kind, detail) VALUES (%s, %s)", (kind, detail))
    logging.warning("%s: %s", kind, detail)


def dumps(value) -> str:
    return json.dumps(value, separators=(",", ":"))


def tidy(s: SparkSession, tables) -> None:
    """Merge the many small files that frequent saves leave, and drop old snapshots."""
    yesterday = datetime.now(timezone.utc) - timedelta(days=1)
    for name in [LOG, *(f"lake.shop.{t}" for t in tables)]:
        # Carry the position forward, so expiring old commits can't lose the table's place.
        set_progress(s, progress(s, name))
        s.sql(
            f"CALL lake.system.rewrite_data_files(table => '{name}',"
            " options => map('remove-dangling-deletes', 'true',"
            " 'partial-progress.enabled', 'true'))"
        )
        s.sql(
            f"CALL lake.system.expire_snapshots(table => '{name}',"
            f" older_than => TIMESTAMP '{yesterday:%Y-%m-%d %H:%M:%S}', retain_last => 50)"
        )
    set_progress(s, None)
