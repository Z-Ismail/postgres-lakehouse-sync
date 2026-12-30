"""A made-up shop that keeps its database busy."""

import random
import time
from datetime import datetime, timezone

import psycopg

from . import config


def seed(orders: int) -> None:
    """Fill the shop. Two items and one payment for each order."""
    customers, products = max(10, orders // 5), max(10, orders // 100)
    with psycopg.connect(config.SOURCE) as c:
        c.execute(
            """INSERT INTO customers SELECT g, 'customer' || g || '@example.com', 'Customer ' || g,
                 g %% 3 = 0, timestamptz '2026-01-01' + g * interval '1.000001 s'
               FROM generate_series(1, %s) g""", (customers,))
        c.execute(
            """INSERT INTO products SELECT g, 'Product ' || g, 1 + (g %% 9000) / 100.0, 100000,
                 timestamptz '2026-01-01' FROM generate_series(1, %s) g""", (products,))
        # Every tenth order has a long note, which Postgres stores outside the row.
        c.execute(
            """INSERT INTO orders SELECT g, 1 + g %% %s, 'paid', 5 + (g %% 50000) / 100.0,
                 CASE WHEN g %% 10 = 0 THEN (SELECT string_agg(md5((g * 1000 + i)::text), '')
                   FROM generate_series(1, 100) i) END,
                 timestamptz '2026-01-01' + g * interval '1.5 s'
               FROM generate_series(1, %s) g""", (customers, orders))
        c.execute(
            """INSERT INTO order_items SELECT g, 1 + (g - 1) / 2, 1 + g %% %s, 1 + g %% 4,
                 1 + (g %% 9000) / 100.0 FROM generate_series(1, %s) g""",
            (products, orders * 2))
        c.execute(
            """INSERT INTO payments SELECT g, g, 5 + (g %% 50000) / 100.0, 'taken',
                 timestamptz '2026-01-01' + g * interval '1.5 s'
               FROM generate_series(1, %s) g""", (orders,))


class Shop:
    """Places, changes and deletes orders. The same seed always does the same things."""

    def __init__(self, seed: int = 1, leave: int = 0):
        self.leave = leave  # never touch the first few orders and customers
        self.random = random.Random(seed)
        self.db = psycopg.connect(config.SOURCE, autocommit=True)
        one = lambda q: self.db.execute(q).fetchone()[0]  # noqa: E731
        self.order = one("SELECT coalesce(max(id), 0) FROM orders")
        self.item = one("SELECT coalesce(max(id), 0) FROM order_items")
        self.payment = one("SELECT coalesce(max(id), 0) FROM payments")
        self.customers = one("SELECT max(id) FROM customers")
        self.products = one("SELECT max(id) FROM products")
        self.changes = 0

    def act(self) -> None:
        r, now = self.random, datetime.now(timezone.utc)
        roll = r.random()
        order = r.randint(self.leave + 1, self.order)
        with self.db.transaction():
            if roll < 0.45:
                self.order += 1
                self.payment += 1
                total = 0
                for _ in range(r.randint(1, 3)):
                    self.item += 1
                    quantity, price = r.randint(1, 4), r.randint(100, 9000) / 100
                    product = r.randint(1, self.products)
                    total += quantity * price
                    self._do("INSERT INTO order_items VALUES (%s,%s,%s,%s,%s)",
                             self.item, self.order, product, quantity, price)
                    self._do("UPDATE products SET stock = stock - %s, updated_at = %s"
                             " WHERE id = %s", quantity, now, product)
                note = "Leave with a neighbour. " * 200 if r.random() < 0.1 else None
                self._do("INSERT INTO orders VALUES (%s,%s,'new',%s,%s,%s)", self.order,
                         r.randint(1, self.customers), round(total, 2), note, now)
                self._do("INSERT INTO payments VALUES (%s,%s,%s,'taken',%s)",
                         self.payment, self.order, round(total, 2), now)
            elif roll < 0.85:
                self._do("UPDATE orders SET status = %s, updated_at = %s WHERE id = %s",
                         r.choice(["packed", "sent", "delivered"]), now, order)
            elif roll < 0.93:
                self._do("UPDATE payments SET state = 'refunded', updated_at = %s"
                         " WHERE order_id = %s", now, order)
            elif roll < 0.97:
                self._do("DELETE FROM order_items WHERE order_id = %s", order)
                self._do("DELETE FROM payments WHERE order_id = %s", order)
                self._do("DELETE FROM orders WHERE id = %s", order)
            else:
                self._do("DELETE FROM customers WHERE id = %s",
                         r.randint(self.leave + 1, self.customers))

    def _do(self, sql: str, *values) -> None:
        self.changes += self.db.execute(sql, values).rowcount

    def run(self, seconds: float, per_second: float) -> int:
        """Do so many transactions a second. Returns the number of rows changed."""
        began, done, before = time.time(), 0, self.changes
        while (gone := time.time() - began) < seconds:
            if done < gone * per_second:
                self.act()
                done += 1
            else:
                time.sleep(0.002)
        return self.changes - before
