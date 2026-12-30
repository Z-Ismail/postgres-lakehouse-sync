"""Where everything is. Defaults suit the local Docker setup."""

import os

SOURCE = os.getenv(
    "PGSYNC_SOURCE", "host=localhost port=5433 user=postgres password=local dbname=shop"
)
CONTROL_HOST = os.getenv("PGSYNC_CONTROL_HOST", "localhost:5434")
CONTROL_USER = os.getenv("PGSYNC_CONTROL_USER", "postgres")
CONTROL_PASSWORD = os.getenv("PGSYNC_CONTROL_PASSWORD", "local")
KAFKA = os.getenv("PGSYNC_KAFKA", "localhost:9094")
CONNECT = os.getenv("PGSYNC_CONNECT", "http://localhost:8083")
# The address Debezium uses for Postgres, seen from inside Docker.
SOURCE_FOR_CONNECT = os.getenv("PGSYNC_SOURCE_FOR_CONNECT", "source:5432")
S3 = os.getenv("PGSYNC_S3", "http://localhost:8333")
S3_KEY = os.getenv("PGSYNC_S3_KEY", "local")
S3_SECRET = os.getenv("PGSYNC_S3_SECRET", "local-only")
BUCKET = os.getenv("PGSYNC_BUCKET", "lakehouse")
JARS = os.getenv("PGSYNC_JARS", "/opt/jars")
CONTRACT = os.getenv("PGSYNC_CONTRACT", "contract.yml")
SPARK_MEMORY = os.getenv("PGSYNC_SPARK_MEMORY", "2g")

TOPIC = "shop.changes"
SLOT = "pgsync"
PUBLICATION = "pgsync"
MARKER = "sync_marker"


def control_dsn() -> str:
    host, port = CONTROL_HOST.split(":")
    return (
        f"host={host} port={port} user={CONTROL_USER} password={CONTROL_PASSWORD} dbname=control"
    )
