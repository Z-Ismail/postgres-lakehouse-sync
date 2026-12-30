"""pgsync: keep a copy of Postgres, and prove it's right."""

import argparse
import logging
import sys

import psycopg

from . import capture, config, contract


def main() -> None:
    p = argparse.ArgumentParser(prog="pgsync", description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)
    a = sub.add_parser("seed", help="fill the made-up shop")
    a.add_argument("--orders", type=int, default=100_000)
    a = sub.add_parser("shop", help="keep the shop busy")
    a.add_argument("--seconds", type=float, default=60)
    a.add_argument("--rate", type=float, default=50, help="transactions a second")
    sub.add_parser("capture", help="start Debezium")
    sub.add_parser("write", help="keep the copy up to date (runs until stopped)")
    a = sub.add_parser("check", help="compare tables with Postgres")
    a.add_argument("tables", nargs="*", help="all of them if left out")
    a.add_argument("--repair", action="store_true", help="fix the wrong rows, then check again")
    sub.add_parser("status", help="does each table match, and as of when?")
    sub.add_parser("tidy", help="merge small files and drop old snapshots")
    a = sub.add_parser("break", help="break things on purpose and record what happens")
    a.add_argument("faults", nargs="*", help="all of them if left out")
    a.add_argument("--out", default="results/faults.json")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    if args.command == "seed":
        from .shop import seed

        seed(args.orders)
    elif args.command == "shop":
        from .shop import Shop

        print(Shop().run(args.seconds, args.rate), "rows changed")
    elif args.command == "capture":
        capture.start(contract.load(config.CONTRACT))
    elif args.command == "write":
        from . import lake
        from .writer import Writer

        lake.make_bucket()
        Writer(lake.spark("pgsync-writer")).run()
    elif args.command == "check":
        sys.exit(check(args.tables, args.repair))
    elif args.command == "status":
        status()
    elif args.command == "tidy":
        from . import lake

        lake.tidy(lake.spark("pgsync-tidy"), contract.load(config.CONTRACT))
    elif args.command == "break":
        from .faults import run

        sys.exit(run(args.faults, args.out))


def check(names: list[str], repair: bool) -> int:
    """0 if every table matches, 1 if any is wrong, 2 if any couldn't be checked."""
    from . import lake
    from .checker import Checker

    checker = Checker(lake.spark("pgsync-checker"))
    verdicts = set()
    for name in names or contract.load(config.CONTRACT):
        result = checker.check(name, repair=repair)
        if repair and result.wrong and checker.wait_for_repairs(name):
            result = checker.check(name)
        verdicts.add(result.verdict)
    status()
    return 1 if "wrong" in verdicts else 2 if "unknown" in verdicts else 0


def status() -> None:
    with psycopg.connect(config.control_dsn()) as c:
        rows = c.execute(
            """SELECT DISTINCT ON (table_name) table_name, verdict, as_of, source_rows,
                 missing, leftover, different, repeated, reason
               FROM checks ORDER BY table_name, id DESC"""
        ).fetchall()
    print(f"{'table':14}{'result':10}{'as of':22}{'rows':>12}  detail")
    for name, verdict, as_of, n, missing, leftover, different, repeated, reason in rows:
        detail = reason or ", ".join(
            f"{v} {k}" for k, v in
            (("missing", missing), ("left over", leftover), ("different", different),
             ("repeated", repeated)) if v
        )
        count = "" if n is None else f"{n:,}"
        print(f"{name:14}{verdict:10}{as_of:%Y-%m-%d %H:%M:%S}   {count:>12}  {detail}")


if __name__ == "__main__":
    main()
