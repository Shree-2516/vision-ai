"""Read-only PostgreSQL connection smoke test from existing project .env."""
from pathlib import Path
import os
import sys
from dotenv import load_dotenv
import psycopg

ROOT = Path(__file__).resolve().parents[2]


def main() -> int:
    env_path = ROOT / ".env"
    if not env_path.is_file():
        print("Create or update your project .env from .env.example first.")
        return 1
    load_dotenv(env_path, override=False, interpolate=False)
    required = ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD")
    missing = [key for key in required if not os.environ.get(key)]
    if missing:
        print("Missing .env settings: " + ", ".join(missing))
        return 1
    if os.environ["PGDATABASE"] != "vision-ai":
        print("Expected PGDATABASE=vision-ai. Refusing to check another database.")
        return 1
    if os.environ["PGPASSWORD"] == "REPLACE_WITH_YOUR_LOCAL_PASSWORD":
        print("Replace PGPASSWORD placeholder with your own local database password.")
        return 1
    try:
        with psycopg.connect(
            host=os.environ["PGHOST"],
            port=int(os.environ["PGPORT"]),
            dbname=os.environ["PGDATABASE"],
            user=os.environ["PGUSER"],
            password=os.environ["PGPASSWORD"],
            connect_timeout=5,
            options="-c timezone=Asia/Kolkata",
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT current_database(), current_setting('TimeZone'), version()")
                database, timezone, version = cur.fetchone()
                if database != "vision-ai":
                    raise RuntimeError("Connected to an unexpected database")
                cur.execute("""
                    SELECT count(*) FROM information_schema.tables
                    WHERE table_schema IN ('audit','bronze','silver','gold')
                    AND table_type = 'BASE TABLE'
                """)
                table_count = cur.fetchone()[0]
                print(f"Connected successfully: {database}")
                print(f"Session timezone: {timezone}")
                print(f"Server: {version.split(' on ')[0]}")
                print(f"Accessible project tables: {table_count} (expected 8 after DDL)")
                return 0 if table_count == 8 else 1
    except (psycopg.Error, ValueError, RuntimeError) as exc:
        # Avoid printing credentials or full connection arguments.
        print(f"Connection check failed ({type(exc).__name__}).")
        print("Verify PGHOST/PGPORT, PGDATABASE, PGUSER, PGPASSWORD and that PostgreSQL is running.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
