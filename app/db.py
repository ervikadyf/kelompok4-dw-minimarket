"""Koneksi ke database data warehouse (PostgreSQL)."""
import os
import time
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parent.parent

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://dw_user:dw_pass@localhost:5433/dw_minimarket"
)
# Folder sumber data CSV (TERPISAH dari database DW)
SOURCE_DIR = Path(os.environ.get("SOURCE_DIR", ROOT / "data" / "source"))
SQL_DIR = Path(os.environ.get("SQL_DIR", ROOT / "sql"))


def connect(autocommit=False):
    return psycopg.connect(DATABASE_URL, row_factory=dict_row, autocommit=autocommit)


def init_schema(retries=30):
    """Jalankan skrip skema (idempoten). Menunggu DB siap bila baru dinyalakan."""
    sql = (SQL_DIR / "01_schema.sql").read_text(encoding="utf-8")
    last = None
    for _ in range(retries):
        try:
            with connect(autocommit=True) as conn:
                # kunci agar dua proses tidak menjalankan DDL bersamaan
                conn.execute("SELECT pg_advisory_lock(4004)")
                try:
                    conn.execute(sql)
                finally:
                    conn.execute("SELECT pg_advisory_unlock(4004)")
            return
        except psycopg.OperationalError as e:
            last = e
            time.sleep(1)
    raise last


def query(sql, params=None):
    with connect() as conn:
        return conn.execute(sql, params or {}).fetchall()


def scalar(sql, params=None):
    with connect() as conn:
        row = conn.execute(sql, params or {}).fetchone()
        return None if row is None else list(row.values())[0]
