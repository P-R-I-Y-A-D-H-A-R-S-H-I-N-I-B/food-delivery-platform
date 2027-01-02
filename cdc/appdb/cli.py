"""Run the on-demand CDC test against the real Cloud SQL instance and BigQuery.

    python -m appdb.cli setup    --instance PROJECT:REGION:NAME   # passwords, schema, seed, CDC user, publication, slot
    python -m appdb.cli simulate --instance ... [--rounds 2]      # app activity: updates, inserts, a hard delete
    python -m appdb.cli views                                     # fd_silver views over the Datastream tables
    python -m appdb.cli protect                                   # policy-tag the raw customer PII columns
    python -m appdb.cli verify   --instance ...                   # Postgres vs BigQuery, row for row

Called by scripts/cdc_up.sh. Connects through the Cloud SQL Python Connector (IAM-authorised, TLS), so the
laptop's IP is never added to the instance's allow-list. Passwords live only in Secret Manager: they are
generated here, piped to gcloud on stdin (never on a command line) and never printed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import random
import secrets
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from appdb import model

log = logging.getLogger("appdb")
PREFIX = os.environ.get("FD_PREFIX", "fd")
SECRET_POSTGRES = f"{PREFIX}-cdc-postgres-password"
SECRET_CDC = f"{PREFIX}-cdc-datastream-password"
SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
REPO = Path(__file__).resolve().parents[2]
# Raw customer PII in the Datastream table. Phase 7 tags these with the "contact" policy tag: only fd-dataform
# reads them raw (to build the hashed fd_silver.customers_scd2); everyone else gets SHA-256 or no access.
PII_COLUMNS = ("full_name", "email", "phone", "address_line")


# ---- secrets --------------------------------------------------------------------------------------------------
def _gcloud(args: list[str], stdin: str | None = None) -> str:
    r = subprocess.run(["gcloud", *args], input=stdin, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"gcloud {' '.join(args[:3])} failed: {r.stderr.strip()}")
    return r.stdout


def secret_value(name: str) -> str | None:
    enabled = _gcloud(["secrets", "versions", "list", name, "--filter=state:ENABLED", "--format=value(name)"])
    if not enabled.strip():
        return None
    return model.check_secret(_gcloud(["secrets", "versions", "access", "latest", f"--secret={name}"]).strip())


def ensure_secret(name: str) -> str:
    """Reuse the current password (setup is re-runnable) or create one. Never printed."""
    value = secret_value(name)
    if value is None:
        value = secrets.token_urlsafe(32)
        _gcloud(["secrets", "versions", "add", name, "--data-file=-"], stdin=value)
        log.info("created a new version of secret %s", name)
    return value


def set_postgres_password(project: str, instance: str, password: str) -> None:
    """Cloud SQL Admin API (not `gcloud sql users set-password`, which would put the password in argv)."""
    import google.auth
    from google.auth.transport.requests import AuthorizedSession

    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/sqlservice.admin"])
    s = AuthorizedSession(creds)
    base = f"https://sqladmin.googleapis.com/v1/projects/{project}/instances/{instance}"
    r = s.put(f"{base}/users", params={"name": "postgres"}, json={"name": "postgres", "password": password})
    r.raise_for_status()
    op = r.json()["name"]
    for _ in range(60):
        st = s.get(f"https://sqladmin.googleapis.com/v1/projects/{project}/operations/{op}").json()
        if st.get("status") == "DONE":
            if st.get("error"):
                raise RuntimeError(f"set postgres password failed: {st['error']}")
            return
        time.sleep(2)
    raise TimeoutError("set postgres password did not finish in 120 s")


# ---- connections ----------------------------------------------------------------------------------------------
def connect(instance_conn: str, user: str, password: str):
    from google.cloud.sql.connector import Connector

    connector = Connector()
    conn = connector.connect(instance_conn, "pg8000", user=user, password=password, db="fooddb")
    conn.autocommit = False
    return connector, conn


def _scalar(cur, sql: str, params: tuple = ()):
    cur.execute(sql, params)
    row = cur.fetchone()
    return row[0] if row else None


# ---- commands -------------------------------------------------------------------------------------------------
def cmd_setup(a) -> None:
    project, _region, name = a.instance.split(":")
    pg_pw = ensure_secret(SECRET_POSTGRES)
    cdc_pw = ensure_secret(SECRET_CDC)
    set_postgres_password(project, name, pg_pw)
    log.info("postgres password set")

    connector, conn = connect(a.instance, "postgres", pg_pw)
    try:
        cur = conn.cursor()
        for stmt in model.ddl():
            cur.execute(stmt)
        n = _scalar(cur, f"SELECT count(*) FROM {model.SCHEMA}.orders")
        if n == 0:
            rng = random.Random(a.seed)
            for c in model.seed(rng, datetime.now(UTC)):
                cur.execute(*c.sql())
            log.info("seeded app tables")
        else:
            log.info("app tables already hold %s orders: not re-seeded", n)
        exists = bool(_scalar(cur, "SELECT 1 FROM pg_roles WHERE rolname = %s", (model.CDC_USER,)))
        for stmt in model.replication_user_sql(cdc_pw, user_exists=exists):
            cur.execute(stmt)
        if not _scalar(cur, "SELECT 1 FROM pg_publication WHERE pubname = %s", (model.PUBLICATION,)):
            cur.execute(model.publication_sql())
        conn.commit()
        log.info("schema, CDC user and publication ready")
    finally:
        conn.close()
        connector.close()

    # The slot is created by the replication user itself (it holds the REPLICATION attribute).
    connector, conn = connect(a.instance, model.CDC_USER, cdc_pw)
    try:
        cur = conn.cursor()
        if not _scalar(cur, "SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (model.SLOT,)):
            cur.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (model.SLOT,))
        conn.commit()
        slot = _scalar(cur, "SELECT plugin FROM pg_replication_slots WHERE slot_name = %s", (model.SLOT,))
        if slot != "pgoutput":
            raise RuntimeError(f"replication slot {model.SLOT} missing or wrong plugin: {slot}")
        log.info("replication slot %s ready (pgoutput)", model.SLOT)
    finally:
        conn.close()
        connector.close()
    _summary(a.instance, "setup_finished")


def load_db(cur) -> model.Db:
    db = model.Db()
    for t in model.TABLES:
        cols = model.COLUMNS[t]
        cur.execute(f"SELECT {', '.join(cols)} FROM {model.SCHEMA}.{t}")
        for row in cur.fetchall():
            d = dict(zip(cols, row, strict=True))
            db.table(t)[d[model.PRIMARY_KEY[t]]] = d
    return db


def cmd_simulate(a) -> None:
    connector, conn = connect(a.instance, "postgres", secret_value(SECRET_POSTGRES) or _missing(SECRET_POSTGRES))
    try:
        cur = conn.cursor()
        db = load_db(cur)
        rng = random.Random(a.seed)
        counts: dict[str, int] = {}
        for _ in range(a.rounds):
            changes = model.simulate_round(db, rng, datetime.now(UTC))
            for c in changes:  # one transaction per round: a failed round leaves nothing half-applied
                cur.execute(*c.sql())
                counts[f"{c.table}.{c.op}"] = counts.get(f"{c.table}.{c.op}", 0) + 1
            conn.commit()
            time.sleep(1)
        log.info(json.dumps({"event": "simulate_finished", "rounds": a.rounds, "changes": counts}))
    finally:
        conn.close()
        connector.close()


def datastream_tables(bq, project: str) -> dict[str, str]:
    """Find the BigQuery table Datastream created for each source table. The naming for a single target
    dataset is not documented, so it is discovered (and must be unambiguous) instead of assumed."""
    names = [t.table_id for t in bq.list_tables(f"{project}.fd_bronze")]
    found = {}
    for t in model.TABLES:
        hits = [n for n in names if n in (f"{model.SCHEMA}_{t}", f"{model.SCHEMA}.{t}", t)]
        if len(hits) != 1:
            raise RuntimeError(f"expected exactly one Datastream table for {model.SCHEMA}.{t} in fd_bronze, got {hits}")
        found[t] = hits[0]
    return found


def render_views(project: str, tables: dict[str, str]) -> list[str]:
    params = {"project": project, **{f"{t}_table": n for t, n in tables.items()}}
    return [p.read_text().format(**params) for p in sorted(SQL_DIR.glob("*.sql"))]


def _bq():
    from google.cloud import bigquery

    return bigquery, bigquery.Client(project=os.environ["GCP_PROJECT_ID"], location="us-central1")


def cmd_views(a) -> None:
    bigquery, bq = _bq()
    project = bq.project
    tables = datastream_tables(bq, project)
    log.info("Datastream tables: %s", tables)
    cfg = bigquery.QueryJobConfig(labels={"service": "cdc-views", "pillar": "silver"})
    for sql in render_views(project, tables):
        bq.query(sql, job_config=cfg).result()
    log.info("views created")


# ---- PII protection (Phase 7) ---------------------------------------------------------------------------------
def expected_customers_table(settings_text: str) -> str:
    """The table name Dataform builds customers_scd2 from (workflow_settings.yaml vars.cdc_customers_table)."""
    for line in settings_text.splitlines():
        key, _, value = line.strip().partition(":")
        if key == "cdc_customers_table" and value.strip():
            return value.strip()
    raise RuntimeError("workflow_settings.yaml has no vars.cdc_customers_table")


def contact_policy_tag() -> str:
    r = subprocess.run(["terraform", f"-chdir={REPO / 'terraform'}", "output", "-json", "pii_policy_tags"],
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"terraform output pii_policy_tags failed: {r.stderr.strip()[:300]}")
    return json.loads(r.stdout)["contact"]


def tagged_schema(fields: list, columns: tuple[str, ...], tag: str) -> list:
    """Copy of a BigQuery schema with `tag` set on `columns`. Every column must exist: a renamed column would
    otherwise stay untagged and readable, so a miss is an error, not a skip."""
    from google.cloud.bigquery import PolicyTagList

    names = {f.name for f in fields}
    missing = [c for c in columns if c not in names]
    if missing:
        raise RuntimeError(f"PII columns not in the table: {missing}")
    out = []
    for f in fields:
        if f.name in columns:
            api = f.to_api_repr()
            api["policyTags"] = PolicyTagList(names=(tag,)).to_api_repr()
            f = type(f).from_api_repr(api)
        out.append(f)
    return out


def untagged(fields: list, columns: tuple[str, ...], tag: str) -> list[str]:
    tags = {f.name: tuple(f.policy_tags.names) if f.policy_tags else () for f in fields}
    return [c for c in columns if tag not in tags.get(c, ())]


def cmd_protect(a) -> None:
    _, bq = _bq()
    table_name = datastream_tables(bq, bq.project)["customers"]
    expected = expected_customers_table((REPO / "workflow_settings.yaml").read_text())
    if table_name != expected:
        raise RuntimeError(f"Datastream created fd_bronze.{table_name} but Dataform reads fd_bronze.{expected}: "
                           "set vars.cdc_customers_table in workflow_settings.yaml, push, and re-run")
    tag = contact_policy_tag()
    table = bq.get_table(f"{bq.project}.fd_bronze.{table_name}")
    table.schema = tagged_schema(list(table.schema), PII_COLUMNS, tag)
    bq.update_table(table, ["schema"])
    left = untagged(list(bq.get_table(table.reference).schema), PII_COLUMNS, tag)  # check the result, not the call
    if left:
        raise RuntimeError(f"policy tag missing after update on {left}")
    log.info(json.dumps({"event": "pii_protected", "table": f"fd_bronze.{table_name}", "columns": PII_COLUMNS}))


def _sha(v: str) -> str:
    return hashlib.sha256(v.encode()).hexdigest()


def comparable(table: str, row: dict) -> tuple:
    """Customers are compared through their silver (hashed PII) form; other tables column by column.
    Normalisation must match definitions/silver/customers_scd2.sqlx."""
    if table == "customers":
        return (row["customer_id"], _sha(row["full_name"]), row["city"], _sha(row["address_line"]),
                _sha(row["email"].strip().lower()), _sha(row["phone"]))
    return model.row_fingerprint(table, row)


def diff(db_rows: dict[str, tuple], bq_rows: dict[str, tuple]) -> dict[str, list[str]]:
    return {
        "missing_in_bq": sorted(set(db_rows) - set(bq_rows)),
        "extra_in_bq": sorted(set(bq_rows) - set(db_rows)),
        "different": sorted(k for k in set(db_rows) & set(bq_rows) if db_rows[k] != bq_rows[k]),
    }


def cmd_verify(a) -> None:
    connector, conn = connect(a.instance, "postgres", secret_value(SECRET_POSTGRES) or _missing(SECRET_POSTGRES))
    try:
        db = load_db(conn.cursor())
    finally:
        conn.close()
        connector.close()
    bigquery, bq = _bq()
    # Datastream may rewrite the table schema (e.g. a new source column): the tags must still be on.
    raw_customers = f"{bq.project}.fd_bronze.{datastream_tables(bq, bq.project)['customers']}"
    left = untagged(list(bq.get_table(raw_customers).schema), PII_COLUMNS, contact_policy_tag())
    if left:
        raise RuntimeError(f"raw PII columns lost their policy tag: {left} (run: python -m appdb.cli protect)")
    cfg = bigquery.QueryJobConfig(labels={"service": "cdc-verify", "pillar": "silver"})
    queries = {
        "customers": (f"SELECT customer_id, name_sha256, city, address_sha256, email_sha256, phone_sha256 "
                      f"FROM `{bq.project}.fd_silver.customers_scd2` WHERE is_current"),
        "restaurants": f"SELECT * FROM `{bq.project}.fd_silver.restaurants_current`",
        "orders": f"SELECT * FROM `{bq.project}.fd_silver.orders_current`",
    }
    report, ok = {}, True
    for t, sql in queries.items():
        pk = model.PRIMARY_KEY[t]
        rows = [dict(r.items()) for r in bq.query(sql, job_config=cfg).result()]
        if t == "customers":
            bq_rows = {r[pk]: tuple(r.values()) for r in rows}
        else:
            bq_rows = {r[pk]: model.row_fingerprint(t, r) for r in rows}
        db_rows = {k: comparable(t, r) for k, r in db.table(t).items()}
        d = diff(db_rows, bq_rows)
        report[t] = {"postgres": len(db_rows), "bigquery": len(bq_rows), **{k: v[:10] for k, v in d.items()}}
        ok &= not any(d.values())
    print(json.dumps({"event": "cdc_verify", "match": ok, "tables": report}, indent=2))
    if not ok:
        sys.exit(1)


def _missing(name: str):
    raise RuntimeError(f"secret {name} has no enabled version: run setup first")


def _summary(instance: str, event: str) -> None:
    log.info(json.dumps({"event": event, "instance": instance}))


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser(prog="appdb")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("setup", "simulate", "verify"):
        sp = sub.add_parser(name)
        sp.add_argument("--instance", required=True, help="Cloud SQL connection name PROJECT:REGION:INSTANCE")
        sp.add_argument("--seed", type=int, default=42 if name == "setup" else int(time.time()))
        if name == "simulate":
            sp.add_argument("--rounds", type=int, default=2)
    sub.add_parser("views")
    sub.add_parser("protect")
    a = p.parse_args(argv)
    {"setup": cmd_setup, "simulate": cmd_simulate, "views": cmd_views, "protect": cmd_protect,
     "verify": cmd_verify}[a.cmd](a)


if __name__ == "__main__":
    main()
