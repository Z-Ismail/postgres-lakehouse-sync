# Postgres to Lakehouse Pipeline

Keeps a live copy of a Postgres database in Iceberg, and keeps proving the copy is right. When rows are wrong, it finds exactly which ones and fixes only those.

Copying tools say whether they are running. They don't say whether the copy is correct. For example, Debezium leaves out `TRUNCATE` unless it's told not to. Empty a table in Postgres and Debezium still shows `RUNNING`, with no errors, while the copy keeps all the old rows.

Built with Postgres, Debezium, Kafka, PySpark, Apache Iceberg, Airflow and Docker.

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/architecture-dark.png">
  <img src="docs/architecture-light.png" alt="Debezium reads changes from Postgres into one Kafka queue. PySpark saves them to a change log and then to Iceberg tables. Airflow starts a checker that compares a frozen view of Postgres with the tables and sends only the wrong rows back to be fixed.">
</picture>

1. Debezium reads each change from Postgres and puts it in one Kafka queue, in order.
2. PySpark saves the change to a permanent log, then applies it to the Iceberg table.
3. Airflow starts the checker, which compares one frozen moment of Postgres with the same moment of the copy.
4. Only the rows that are wrong are sent back and fixed.

## How it works

**Copying.** Debezium reads every change from Postgres and puts it in one Kafka queue, in order. A PySpark job saves the changes to a permanent change log, then to one Iceberg table each. Every save carries the queue position it reached, in the same atomic step as the rows. A crash can't lose changes or count them twice.

**Checking.** The two sides never stop moving, so the checker pins one moment:

1. Open a Postgres snapshot, which shows the table as of one moment while the shop carries on.
2. Add a marker row. Once the marker reaches the copy, so has everything before it.
3. Set aside rows touched by a transaction the snapshot can't see. The change log knows which transaction made each change.
4. Compare fingerprints (checksums) of 64 blocks of rows. Split any block that differs until the exact rows are left.

A copy that is behind is reported as `unknown`, never as `wrong`.

**Repairing.** The checker sends the correct version of each wrong row to the writer, with the version it saw in the copy. If the row has changed since, the repair is ignored.

**Changing columns.** `contract.yml` holds the agreed shape of each table. If a column changes type, that table stops and says why, and the others carry on. Update the file and the table is rebuilt from the change log.

## Results

Recorded on 30 December 2026 on one machine with 4 processors and 16 GB of memory. The shop is made up: about 1 million orders, 2 million order items and 1 million payments, with 40 transactions a second arriving during every check except the emptied table's. Raw results are in [`results/faults.json`](results/faults.json).

| What went wrong | Wrong rows | Counting rows | This checker | Check took |
| --- | --- | --- | --- | --- |
| A table emptied in Postgres | 1,053,025 | noticed | exact rows found and fixed | 64 s |
| Lost its place, copied everything again | 50 | noticed | exact rows found and fixed | 42 s |
| One price changed in the copy | 1 | **missed** | exact rows found and fixed | 63 s |
| One row lost, another left behind | 2 | **missed** | exact rows found and fixed | 55 s |
| One row copied twice | 1 | noticed | exact rows found and fixed | 52 s |
| Changes discarded before they were read | 40 | noticed | exact rows found and fixed | 73 s |
| Rows deleted from the copy | 40 | noticed | exact rows found and fixed | 64 s |
| Changes repeated, out of order | 0 | agreed | no false alarm | 42 s |
| Writer killed while saving | 0 | agreed | no false alarm | 70 s |
| A column changed type | 0 | agreed | no false alarm | 24 s |

- **False alarms:** none in 47 checks over 20 minutes, while 160,633 changes arrived. For this test the checks ran one after another, a table at a time, instead of every 15 minutes.
- **The changed column:** that table stopped and said why, and a check of it answered `unknown`. The 24 seconds is the check made after the new type was agreed, on a small table of 9,570 rows.
- **Delay:** a change was readable in every table within 25 seconds, 95 times in 100. The middle value was 22.
- **First load:** 4.2 million rows in just under 7 minutes.
- **Load on Postgres:** checking the largest table kept it busy for 8 to 19 seconds.

Debezium showed `RUNNING` during every fault. With its normal settings it does stop, with a clear error, if it loses its place in Postgres's log. The leftover rows in the second test come from the recovery setting that copies everything again (`snapshot.mode=when_needed`).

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
