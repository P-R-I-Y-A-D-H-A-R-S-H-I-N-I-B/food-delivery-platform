"""Phase 5 CDC: app-database model, SQL generation and the reconciliation logic (no database needed)."""

import hashlib
import random
import secrets
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from appdb import cli, model

NOW = datetime(2027, 1, 2, 12, 0, tzinfo=UTC)


def seeded_db(seed=1):
    db = model.Db()
    for c in model.seed(random.Random(seed), NOW):
        model.apply(db, c)
    return db


# ---- DDL / Datastream setup SQL -----------------------------------------------------------------------------
def test_every_table_has_a_primary_key_and_default_replica_identity():
    ddl = "\n".join(model.ddl())
    for t in model.TABLES:
        assert f"CREATE TABLE IF NOT EXISTS app.{t}" in ddl
    assert ddl.count("PRIMARY KEY") == len(model.TABLES)
    assert "REPLICA IDENTITY" not in ddl  # Datastream: tables with a PK must keep REPLICA IDENTITY DEFAULT


def test_generated_password_passes_and_injection_is_refused():
    assert model.check_secret(secrets.token_urlsafe(32))
    for bad in ["short", "abc'; DROP USER postgres; --aaaaaaaaaa", "a" * 19, "a" * 129, "pass word with spaces 123"]:
        with pytest.raises(ValueError):
            model.check_secret(bad)


def test_replication_user_create_then_alter_and_grants():
    pw = "A" * 24
    create = model.replication_user_sql(pw, user_exists=False)
    assert create[0] == f"CREATE USER datastream WITH REPLICATION LOGIN PASSWORD '{pw}'"
    assert model.replication_user_sql(pw, user_exists=True)[0].startswith("ALTER USER datastream WITH REPLICATION")
    assert "GRANT USAGE ON SCHEMA app TO datastream" in create
    assert "GRANT SELECT ON ALL TABLES IN SCHEMA app TO datastream" in create
    assert "ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT ON TABLES TO datastream" in create


def test_publication_covers_exactly_the_streamed_tables():
    assert model.publication_sql() == "CREATE PUBLICATION fd_pub FOR TABLE app.customers, app.restaurants, app.orders"


# ---- statements -------------------------------------------------------------------------------------------
def test_change_sql_is_parameterised():
    ins = model.seed(random.Random(1), NOW)[0]
    sql, params = ins.sql()
    assert sql.count("%s") == len(params) == len(model.COLUMNS[ins.table])
    up = model.Change("UPDATE", "orders", "O-0000001", {"status": "ACCEPTED", "updated_at": NOW})
    assert up.sql() == ("UPDATE app.orders SET status = %s, updated_at = %s WHERE order_id = %s",
                        ("ACCEPTED", NOW, "O-0000001"))
    assert model.Change("DELETE", "orders", "O1", {}).sql() == ("DELETE FROM app.orders WHERE order_id = %s", ("O1",))


@pytest.mark.parametrize("change", [
    model.Change("UPDATE", "orders", "O1", {"order_id": "O2"}),        # key change
    model.Change("UPDATE", "orders", "O1", {"nope": 1}),               # no known column
    model.Change("INSERT", "users; DROP", "x", {}),                    # table not whitelisted
    model.Change("UPSERT", "orders", "O1", {}),
])
def test_bad_changes_are_refused(change):
    with pytest.raises(ValueError):
        change.sql()


# ---- seed + simulation ----------------------------------------------------------------------------------
def test_seed_is_deterministic_with_referential_integrity():
    a, b = seeded_db(7), seeded_db(7)
    assert a == b
    assert (len(a.customers), len(a.restaurants), len(a.orders)) == (20, 6, 30)
    for o in a.orders.values():
        assert o["customer_id"] in a.customers and o["restaurant_id"] in a.restaurants
        assert o["status"] == "PLACED"


def test_simulate_round_moves_orders_one_step_and_hard_deletes_one_cancelled():
    db = seeded_db()
    before = {k: dict(v) for k, v in db.orders.items()}
    changes = model.simulate_round(db, random.Random(3), NOW)
    ops = [(c.table, c.op) for c in changes]

    for oid, o in before.items():
        if oid not in db.orders:
            assert before[oid]["status"] != "DELIVERED"
            continue
        allowed = {model.ORDER_FLOW[model.ORDER_FLOW.index(o["status"]) + 1], "CANCELLED"}
        assert db.orders[oid]["status"] in allowed
    assert ops.count(("orders", "INSERT")) == 5
    assert ops.count(("customers", "UPDATE")) == 4   # 3 moves (SCD2) + 1 email change
    assert ops.count(("restaurants", "UPDATE")) == 1
    deletes = [c for c in changes if c.op == "DELETE"]
    if any(c.values.get("status") == "CANCELLED" for c in changes):
        assert len(deletes) == 1 and deletes[0].key not in db.orders
    # every change carries a newer updated_at than the seed
    assert all(c.values["updated_at"] > NOW - timedelta(seconds=1) for c in changes if c.op != "DELETE")


def test_rounds_chain_terminal_orders_never_change_and_ids_stay_unique():
    db, rng = seeded_db(), random.Random(11)
    for r in range(6):
        terminal = {k for k, o in db.orders.items() if o["status"] in model.TERMINAL}
        changes = model.simulate_round(db, rng, NOW + timedelta(minutes=r))
        touched = {c.key for c in changes if c.table == "orders" and c.op == "UPDATE"}
        assert not touched & terminal
    assert len(db.orders) == len(set(db.orders))
    assert any(o["status"] == "DELIVERED" for o in db.orders.values())


# ---- reconciliation -------------------------------------------------------------------------------------
def test_fingerprint_is_exact_and_timezone_independent():
    ist = timezone(timedelta(hours=5, minutes=30))
    t = datetime(2027, 1, 2, 17, 30, 0, 123457, tzinfo=ist)
    row = {"restaurant_id": "R1", "name": "K", "city": "Pune", "cuisine": "Cafe", "is_open": True, "updated_at": t}
    assert model.row_fingerprint("restaurants", row) == model.row_fingerprint(
        "restaurants", {**row, "updated_at": t.astimezone(UTC)})
    assert model.row_fingerprint("restaurants", row)[-1] % 1_000_000 == 123457
    assert model.row_fingerprint("restaurants", row) != model.row_fingerprint(
        "restaurants", {**row, "updated_at": t + timedelta(microseconds=1)})


def test_customer_comparison_matches_silver_hashing():
    c = seeded_db().customers["C00001"]
    got = cli.comparable("customers", {**c, "email": "  Customer1@Example.COM "})
    assert got[4] == hashlib.sha256(b"customer1@example.com").hexdigest()  # = TO_HEX(SHA256(LOWER(TRIM(email))))
    assert got[1] == hashlib.sha256(c["full_name"].encode()).hexdigest()     # = TO_HEX(SHA256(full_name))
    for raw in (c["email"], c["phone"], c["full_name"], c["address_line"]):  # raw PII never compared/printed
        assert raw not in got


def test_diff_reports_each_kind_of_mismatch():
    d = cli.diff({"a": (1,), "b": (2,), "c": (3,)}, {"a": (1,), "b": (9,), "x": (0,)})
    assert d == {"missing_in_bq": ["c"], "extra_in_bq": ["x"], "different": ["b"]}
    assert not any(cli.diff({"a": (1,)}, {"a": (1,)}).values())


# ---- views ---------------------------------------------------------------------------------------------
def fake_bq(names):
    return SimpleNamespace(list_tables=lambda ds: [SimpleNamespace(table_id=n) for n in names])


def test_datastream_tables_are_discovered_not_assumed():
    names = ["app_customers", "app_restaurants", "app_orders", "bronze_weather_raw"]
    assert cli.datastream_tables(fake_bq(names), "p") == {
        "customers": "app_customers", "restaurants": "app_restaurants", "orders": "app_orders"}
    with pytest.raises(RuntimeError, match="app.orders"):
        cli.datastream_tables(fake_bq(["app_customers", "app_restaurants"]), "p")      # not created yet
    with pytest.raises(RuntimeError, match="exactly one"):
        cli.datastream_tables(fake_bq([*names, "customers"]), "p")                     # ambiguous


def test_views_render_fully():
    tables = {"customers": "app_customers", "restaurants": "app_restaurants", "orders": "app_orders"}
    views = cli.render_views("proj", tables)
    assert len(views) == 2                       # customers_scd2 is a Dataform table since Phase 7, not a view
    joined = "\n".join(views)
    for v in ("fd_silver.orders_current", "fd_silver.restaurants_current"):
        assert f"CREATE OR REPLACE VIEW `proj.{v}`" in joined
    assert "{" not in joined and "}" not in joined
    assert "customers" not in joined             # no view may read the raw customer PII table


# ---- PII protection (Phase 7) ----------------------------------------------------------------------------
REPO = Path(__file__).resolve().parents[1]
TAG = "projects/p/locations/us-central1/taxonomies/1/policyTags/2"


def customer_schema():
    from google.cloud.bigquery import SchemaField

    return [SchemaField(n, "STRING") for n in ("customer_id", *cli.PII_COLUMNS, "city")]


def test_tagged_schema_tags_exactly_the_pii_columns():
    out = cli.tagged_schema(customer_schema(), cli.PII_COLUMNS, TAG)
    assert [f.name for f in out] == [f.name for f in customer_schema()]           # order and columns unchanged
    assert cli.untagged(out, cli.PII_COLUMNS, TAG) == []
    assert cli.untagged(out, ("customer_id", "city"), TAG) == ["customer_id", "city"]
    assert cli.untagged(customer_schema(), cli.PII_COLUMNS, TAG) == list(cli.PII_COLUMNS)


def test_tagged_schema_refuses_a_missing_pii_column():
    renamed = [f for f in customer_schema() if f.name != "phone"]
    with pytest.raises(RuntimeError, match="phone"):
        cli.tagged_schema(renamed, cli.PII_COLUMNS, TAG)


def test_dataform_reads_the_table_name_the_cli_checks():
    assert cli.expected_customers_table((REPO / "workflow_settings.yaml").read_text()) == "app_customers"
    with pytest.raises(RuntimeError):
        cli.expected_customers_table("defaultDataset: fd_gold\n")


def test_silver_customers_hashes_every_pii_column_like_verify_does():
    sql = (REPO / "definitions/silver/customers_scd2.sqlx").read_text()
    for expr in ("TO_HEX(SHA256(full_name))", "TO_HEX(SHA256(address_line))",
                 "TO_HEX(SHA256(LOWER(TRIM(email))))", "TO_HEX(SHA256(phone))"):
        assert expr in sql
    selected = sql.split("WITH changes AS (")[1].split("FROM")[0]
    for col in cli.PII_COLUMNS:                  # a raw PII column is only ever an argument to SHA256(...)
        assert all("SHA256(" in line for line in selected.splitlines() if col in line)


def test_order_ids_match_the_payments_webhook_format():
    from webhook_app.validation import ORDER_ID_RE

    db = seeded_db()
    model.simulate_round(db, random.Random(2), NOW)
    assert db.orders and all(ORDER_ID_RE.match(k) for k in db.orders)
