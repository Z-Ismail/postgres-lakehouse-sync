"""Asking Debezium to send every change to Kafka."""

import json
import urllib.error
import urllib.request

from . import config

_http = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def call(method: str, path: str, body: dict | None = None):
    request = urllib.request.Request(
        config.CONNECT + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"},
    )
    text = _http.open(request, timeout=30).read()
    return json.loads(text) if text else None


def settings(tables, **changes) -> dict:
    host, port = config.SOURCE_FOR_CONNECT.split(":")
    names = [*tables, config.MARKER]
    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "database.hostname": host,
        "database.port": port,
        "database.user": "postgres",
        "database.password": "local",
        "database.dbname": "shop",
        "topic.prefix": "shop",
        "plugin.name": "pgoutput",
        "slot.name": config.SLOT,
        "publication.name": config.PUBLICATION,
        "publication.autocreate.mode": "disabled",
        "table.include.list": ",".join(f"public.{n}" for n in names),
        "decimal.handling.mode": "string",
        "tombstones.on.delete": "false",
        # One topic with one partition keeps every table's changes in commit order.
        "transforms": "one",
        "transforms.one.type": "org.apache.kafka.connect.transforms.RegexRouter",
        "transforms.one.regex": ".*",
        "transforms.one.replacement": config.TOPIC,
        "producer.override.compression.type": "lz4",
        **changes,
    }


def start(tables, **changes) -> None:
    call("PUT", "/connectors/shop/config", settings(tables, **changes))


def status() -> str:
    """RUNNING, FAILED, STOPPED or MISSING, the way a dashboard would show it."""
    try:
        s = call("GET", "/connectors/shop/status")
    except urllib.error.HTTPError:
        return "MISSING"
    return s["tasks"][0]["state"] if s["tasks"] else s["connector"]["state"]
