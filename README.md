# Postgres to Lakehouse Sync

Keeps a live copy of a Postgres database in Iceberg, and keeps proving the copy is right. When rows are wrong, it finds exactly which ones and fixes only those.

Copying tools say whether they are running. They don't say whether the copy is correct. For example, Debezium leaves out `TRUNCATE` unless it's told not to. Empty a table in Postgres and every light stays green while the copy keeps all the old rows.

## How it works

```mermaid
flowchart LR
  PG[(Postgres)] --> D[Debezium] --> K[Kafka] --> W[PySpark writer]
  W --> L[(Change log)] --> T[(Iceberg tables)]
  PG -->|one frozen moment| C[Checker, run by Airflow]
  T --> C
  C -->|only the wrong rows| W
```

**Copying.** Debezium reads every change from Postgres and puts it in one Kafka queue, in order. A PySpark job saves the changes to a permanent change log, then to one Iceberg table each. Every save carries the queue position it reached, in the same atomic step as the rows. A crash can't lose changes or count them twice.

**Checking.** The two sides never stop moving, so the checker pins one moment:

1. Open a Postgres snapshot, which shows the table as of one moment while the shop carries on.
2. Add a marker row. Once the marker reaches the copy, so has everything before it.
3. Set aside rows touched by a transaction the snapshot can't see. The change log knows which transaction made each change.
4. Compare fingerprints (checksums) of 64 blocks of rows. Split any block that differs until the exact rows are left.

A copy that is behind is reported as `unknown`, never as `wrong`.

**Repairing.** The checker sends the correct version of each wrong row to the writer, with the version it saw in the copy. If the row has changed since, the repair is ignored.

**Changing columns.** `contract.yml` holds the agreed shape of each table. If a column changes type, that table stops and says why, and the others carry on. Update the file and the table is rebuilt from the change log.

@RESULTS@

## Run it

You need Docker with about 8 GB of memory. The first build downloads about 3 GB.

```sh
docker compose up -d --build
docker compose run --rm writer pgsync seed --orders 20000   # fill the made-up shop
docker compose run --rm writer pgsync capture               # start Debezium
docker compose run --rm writer pgsync shop --seconds 300 &  # keep the shop busy
docker compose run --rm writer pgsync check --repair        # compare every table
```

`check` ends with a table like this:

```
table         result    as of                         rows  detail
orders        matches   2026-12-30 15:19:28         31,674
```

Airflow is at http://localhost:8080. It checks every table every 15 minutes and tidies small files each night. Both jobs start paused.

Passwords in `compose.yaml` are for this local setup only.

### Break it yourself

This runs from your own machine, because it stops and starts the containers' work. It needs Python 3.10+, Java 17+ and the jars listed in `docker/sync.Dockerfile` in a folder.

```sh
docker compose stop writer airflow
pip install -e ".[dev]"
export PGSYNC_JARS=/path/to/jars
pgsync break                  # all of them, or name one: pgsync break price_changed
pytest
```

## Choices

| Choice | Instead of | What it costs |
| --- | --- | --- |
| One Kafka partition for every table | One topic per table, Debezium's default | Limits how fast changes flow, but one marker can speak for every table |
| PySpark to apply changes | Iceberg's own Kafka connector | More to run, but that connector [can only add rows](https://github.com/apache/iceberg/issues/17542) |
| Read fingerprints fresh from both sides | Updating them as changes arrive | Reads the whole table on both sides, but catches mistakes made anywhere |
| Keep deleted rows as empty markers | Removing them at once | Some storage, but a late change can't bring a deleted row back |
| Two saves: change log, then table | Straight to the table | Twice the writing, but any table can be rebuilt |

## Limits

- Postgres only. Every table needs a single number called `id` as its key, and the types in `contract.py`.
- One writer at a time. Two would repeat each other's work.
- A row that changes constantly can be "too new" at every check. The number set aside is saved with each result.
- The Postgres snapshot stays open during a check, which holds back Postgres's own clean-up for that long.
- Deleted rows leave the copy but stay in the change log. Trim it if you must forget someone.
- Transaction numbers are compared as 32-bit values, so a database past 4 billion transactions needs extra handling.
- Each table is correct as of a moment. Two tables are not promised to be at the same moment.
- Tested on one machine with made-up data.

## Where things are

| | |
| --- | --- |
| `src/pgsync/writer.py` | Kafka to change log to tables, and repairs |
| `src/pgsync/checker.py` | Pinning a moment, comparing, finding the rows |
| `src/pgsync/contract.py` | Table shapes, and one spelling for each value on both sides |
| `src/pgsync/faults.py` | The planted faults |
| `dags/checks.py` | The Airflow schedule |
| `results/` | Recorded runs |

MIT licence.
