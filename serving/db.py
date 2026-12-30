"""Small, read-only PostgreSQL adapter for the local API."""
from __future__ import annotations
import logging
import os
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOG = logging.getLogger("vision-ai.api.db")


class DatabaseUnavailable(Exception):
    """Only a sanitized 503 response is sent to API consumers."""


@dataclass(frozen=True)
class Settings:
    host: str
    port: int
    database: str
    user: str
    password: str = field(repr=False)


@lru_cache(maxsize=1)
def settings() -> Settings:
    from dotenv import load_dotenv

    env = ROOT / ".env"
    if not env.is_file():
        LOG.error("Missing project .env; configure Stage 2.1 credentials.")
        raise DatabaseUnavailable()
    load_dotenv(env, override=False, interpolate=False)
    keys = ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD")
    missing = [key for key in keys if not os.environ.get(key)]
    if missing:
        LOG.error("Missing environment variables: %s", ", ".join(missing))
        raise DatabaseUnavailable()
    if os.environ["PGDATABASE"] != "vision-ai":
        LOG.error("Expected PGDATABASE=vision-ai")
        raise DatabaseUnavailable()
    if os.environ["PGPASSWORD"] == "REPLACE_WITH_YOUR_LOCAL_PASSWORD":
        LOG.error("Configure the local PostgreSQL password.")
        raise DatabaseUnavailable()
    try:
        port = int(os.environ["PGPORT"])
        if not 1 <= port <= 65535:
            raise ValueError("Invalid port")
    except ValueError:
        LOG.error("PGPORT must be a valid port number.")
        raise DatabaseUnavailable() from None
    return Settings(os.environ["PGHOST"], port, os.environ["PGDATABASE"],
                    os.environ["PGUSER"], os.environ["PGPASSWORD"])


def fetch_all(sql: str, params: tuple = ()) -> list[dict]:
    """One short-lived connection per SELECT; no ETL locks or writes."""
    try:
        import psycopg
        from psycopg.rows import dict_row
    except ImportError:
        LOG.error("Install serving/requirements_stage_4_1.txt")
        raise DatabaseUnavailable() from None
    cfg = settings()
    try:
        with psycopg.connect(
            host=cfg.host, port=cfg.port, dbname=cfg.database,
            user=cfg.user, password=cfg.password, autocommit=True,
            row_factory=dict_row, connect_timeout=5,
            options="-c timezone=Asia/Kolkata -c default_transaction_read_only=on -c statement_timeout=5000",
            application_name="vision-ai-fastapi",
        ) as conn:
            return conn.execute(sql, params).fetchall()
    except psycopg.Error as exc:
        # Do not log connection strings, passwords, SQL arguments or raw DB errors.
        LOG.error("Gold read failed: %s (SQLSTATE=%s)", type(exc).__name__, exc.sqlstate)
        raise DatabaseUnavailable() from None
