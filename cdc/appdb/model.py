"""The simulated "app" database: schema, seed data and the changes a real app would make.

Pure Python (no database calls) so it is unit-tested; `appdb.cli` runs the statements.
Everything is deterministic for a given seed, so a test run can be repeated and reconciled.
"""

from __future__ import annotations

import random
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

SCHEMA = "app"
TABLES = ("customers", "restaurants", "orders")
PUBLICATION = "fd_pub"
SLOT = "fd_slot"
CDC_USER = "datastream"

CITIES = ("Bengaluru", "Chennai", "Hyderabad", "Mumbai", "Pune", "Delhi", "Kolkata")
ORDER_FLOW = ("PLACED", "ACCEPTED", "PICKED_UP", "DELIVERED")
TERMINAL = {"DELIVERED", "CANCELLED"}

# Columns per table in a fixed order: the same order is used by the reconciliation on both sides.
COLUMNS = {
    "customers": ("customer_id", "full_name", "email", "phone", "city", "address_line", "updated_at"),
    "restaurants": ("restaurant_id", "name", "city", "cuisine", "is_open", "updated_at"),
    "orders": ("order_id", "customer_id", "restaurant_id", "status", "amount_paise", "placed_at", "updated_at"),
}
PRIMARY_KEY = {"customers": "customer_id", "restaurants": "restaurant_id", "orders": "order_id"}

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_SAFE_SECRET = re.compile(r"^[A-Za-z0-9_\-]{20,128}$")


def ddl() -> list[str]:
    """Tables with primary keys. REPLICA IDENTITY stays DEFAULT (Datastream requirement for tables with a PK)."""
    s = SCHEMA
    return [
        f"CREATE SCHEMA IF NOT EXISTS {s}",
        f"""CREATE TABLE IF NOT EXISTS {s}.customers (
              customer_id  TEXT PRIMARY KEY,
              full_name    TEXT NOT NULL,
              email        TEXT NOT NULL,
              phone        TEXT NOT NULL,
              city         TEXT NOT NULL,
              address_line TEXT NOT NULL,
              updated_at   TIMESTAMPTZ NOT NULL)""",
        f"""CREATE TABLE IF NOT EXISTS {s}.restaurants (
              restaurant_id TEXT PRIMARY KEY,
              name          TEXT NOT NULL,
              city          TEXT NOT NULL,
              cuisine       TEXT NOT NULL,
              is_open       BOOLEAN NOT NULL,
              updated_at    TIMESTAMPTZ NOT NULL)""",
        f"""CREATE TABLE IF NOT EXISTS {s}.orders (
              order_id      TEXT PRIMARY KEY,
              customer_id   TEXT NOT NULL REFERENCES {s}.customers(customer_id),
              restaurant_id TEXT NOT NULL REFERENCES {s}.restaurants(restaurant_id),
              status        TEXT NOT NULL CHECK (status IN ('PLACED','ACCEPTED','PICKED_UP','DELIVERED','CANCELLED')),
              amount_paise  INTEGER NOT NULL CHECK (amount_paise > 0),
              placed_at     TIMESTAMPTZ NOT NULL,
              updated_at    TIMESTAMPTZ NOT NULL)""",
    ]


def check_secret(value: str) -> str:
    """Passwords are embedded in CREATE/ALTER USER (Postgres has no bind parameters there), so only a
    strict character set is accepted: a value that could break out of the quotes is refused, never escaped."""
    if not _SAFE_SECRET.match(value):
        raise ValueError("password must be 20-128 chars of [A-Za-z0-9_-]")
    return value


def replication_user_sql(password: str, user_exists: bool) -> list[str]:
    """Datastream's documented Cloud SQL for PostgreSQL setup, run as the `postgres` user."""
    pw = check_secret(password)
    s, u = SCHEMA, CDC_USER
    user = (
        f"ALTER USER {u} WITH REPLICATION LOGIN PASSWORD '{pw}'"
        if user_exists
        else f"CREATE USER {u} WITH REPLICATION LOGIN PASSWORD '{pw}'"
    )
    return [
        user,
        f"GRANT USAGE ON SCHEMA {s} TO {u}",
        f"GRANT SELECT ON ALL TABLES IN SCHEMA {s} TO {u}",
        f"ALTER DEFAULT PRIVILEGES IN SCHEMA {s} GRANT SELECT ON TABLES TO {u}",
    ]


def publication_sql() -> str:
    tables = ", ".join(f"{SCHEMA}.{t}" for t in TABLES)
    return f"CREATE PUBLICATION {PUBLICATION} FOR TABLE {tables}"


# ---- data ---------------------------------------------------------------------------------------------------
@dataclass
class Db:
    """In-memory mirror of the app tables, used to plan changes and to know the expected end state."""

    customers: dict[str, dict] = field(default_factory=dict)
    restaurants: dict[str, dict] = field(default_factory=dict)
    orders: dict[str, dict] = field(default_factory=dict)

    def table(self, name: str) -> dict[str, dict]:
        return getattr(self, name)


@dataclass(frozen=True)
class Change:
    op: str  # INSERT | UPDATE | DELETE
    table: str
    key: str
    values: dict  # full row for INSERT, changed columns for UPDATE, {} for DELETE

    def sql(self) -> tuple[str, tuple]:
        """Parameterised statement (pg8000 `%s` placeholders). Table/column names come from COLUMNS only."""
        if self.table not in COLUMNS:
            raise ValueError(f"unknown table {self.table}")
        pk = PRIMARY_KEY[self.table]
        t = f"{SCHEMA}.{self.table}"
        if self.op == "INSERT":
            cols = COLUMNS[self.table]
            return (
                f"INSERT INTO {t} ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})",
                tuple(self.values[c] for c in cols),
            )
        if self.op == "UPDATE":
            cols = [c for c in COLUMNS[self.table] if c in self.values]
            if not cols or pk in cols:
                raise ValueError("UPDATE needs changed non-key columns")
            sets = ", ".join(f"{c} = %s" for c in cols)
            return f"UPDATE {t} SET {sets} WHERE {pk} = %s", (*[self.values[c] for c in cols], self.key)
        if self.op == "DELETE":
            return f"DELETE FROM {t} WHERE {pk} = %s", (self.key,)
        raise ValueError(f"unknown op {self.op}")


def apply(db: Db, change: Change) -> None:
    rows = db.table(change.table)
    if change.op == "INSERT":
        if change.key in rows:
            raise ValueError(f"duplicate key {change.key}")
        rows[change.key] = dict(change.values)
    elif change.op == "UPDATE":
        rows[change.key].update(change.values)
    elif change.op == "DELETE":
        del rows[change.key]


def seed(rng: random.Random, now: datetime, n_customers: int = 20, n_restaurants: int = 6,
         n_orders: int = 30) -> list[Change]:
    out: list[Change] = []
    cuisines = ("South Indian", "North Indian", "Chinese", "Biryani", "Cafe", "Street Food")
    for i in range(1, n_restaurants + 1):
        rid = f"R{i:04d}"
        out.append(Change("INSERT", "restaurants", rid, {
            "restaurant_id": rid, "name": f"Kitchen {i}", "city": rng.choice(CITIES),
            "cuisine": rng.choice(cuisines), "is_open": True, "updated_at": now}))
    for i in range(1, n_customers + 1):
        cid = f"C{i:05d}"
        out.append(Change("INSERT", "customers", cid, {
            "customer_id": cid, "full_name": f"Customer {i}", "email": f"customer{i}@example.com",
            "phone": f"+9190000{i:05d}", "city": rng.choice(CITIES),
            "address_line": f"{rng.randint(1, 400)} Main Road", "updated_at": now}))
    for i in range(1, n_orders + 1):
        out.append(_new_order(rng, i, n_customers, n_restaurants, now))
    return out


def _new_order(rng: random.Random, i: int, n_customers: int, n_restaurants: int, now: datetime) -> Change:
    oid = f"O-{i:07d}"  # same format the payments webhook accepts (^O-\d{4,10}$), so payments join to orders
    return Change("INSERT", "orders", oid, {
        "order_id": oid, "customer_id": f"C{rng.randint(1, n_customers):05d}",
        "restaurant_id": f"R{rng.randint(1, n_restaurants):04d}", "status": "PLACED",
        "amount_paise": rng.randint(9_900, 250_000), "placed_at": now, "updated_at": now})


def simulate_round(db: Db, rng: random.Random, now: datetime) -> list[Change]:
    """One burst of realistic app activity. Plans against `db` and applies to it, so rounds chain.

    Per round: every open order moves one step (or ~10% are cancelled), 3 customers move house
    (the SCD2 case), 1 changes email, 1 restaurant toggles open/closed, 5 new orders, and one
    cancelled order is hard-DELETEd (the "row disappeared at the source" case).
    """
    changes: list[Change] = []

    def do(c: Change) -> None:
        apply(db, c)
        changes.append(c)

    t = now
    for oid in sorted(db.orders):
        o = db.orders[oid]
        if o["status"] in TERMINAL:
            continue
        t += timedelta(milliseconds=10)
        if rng.random() < 0.1:
            do(Change("UPDATE", "orders", oid, {"status": "CANCELLED", "updated_at": t}))
        else:
            nxt = ORDER_FLOW[ORDER_FLOW.index(o["status"]) + 1]
            do(Change("UPDATE", "orders", oid, {"status": nxt, "updated_at": t}))

    for cid in rng.sample(sorted(db.customers), k=min(3, len(db.customers))):
        t += timedelta(milliseconds=10)
        do(Change("UPDATE", "customers", cid, {
            "city": rng.choice(CITIES), "address_line": f"{rng.randint(1, 400)} New Street", "updated_at": t}))
    if db.customers:
        cid = rng.choice(sorted(db.customers))
        t += timedelta(milliseconds=10)
        do(Change("UPDATE", "customers", cid, {"email": f"{cid.lower()}.{rng.randint(100, 999)}@example.org",
                                              "updated_at": t}))
    if db.restaurants:
        rid = rng.choice(sorted(db.restaurants))
        t += timedelta(milliseconds=10)
        do(Change("UPDATE", "restaurants", rid, {"is_open": not db.restaurants[rid]["is_open"], "updated_at": t}))

    n_customers = len(db.customers)
    n_restaurants = len(db.restaurants)
    next_id = max((int(k[2:]) for k in db.orders), default=0) + 1
    for i in range(next_id, next_id + 5):
        t += timedelta(milliseconds=10)
        do(_new_order(rng, i, n_customers, n_restaurants, t))

    cancelled = sorted(k for k, o in db.orders.items() if o["status"] == "CANCELLED")
    if cancelled:
        do(Change("DELETE", "orders", cancelled[0], {}))
    return changes


def row_fingerprint(table: str, row: dict) -> tuple:
    """Canonical form of a row for DB-vs-BigQuery reconciliation: timestamps as UTC microseconds."""
    out = []
    for c in COLUMNS[table]:
        v = row[c]
        if isinstance(v, datetime):
            v = (v.astimezone(UTC) - _EPOCH) // timedelta(microseconds=1)  # exact, no float rounding
        out.append(v)
    return tuple(out)
