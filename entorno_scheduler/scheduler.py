import os
import glob
import time
import schedule
import trino

TRINO_HOST    = os.getenv("TRINO_HOST", "trino")
TRINO_PORT    = int(os.getenv("TRINO_PORT", 8080))
TRINO_USER    = os.getenv("TRINO_USER", "scheduler")
TRINO_CATALOG = os.getenv("TRINO_CATALOG", "delta")
TRINO_SCHEMA  = os.getenv("TRINO_SCHEMA", "default")
SQL_DIR       = os.getenv("SQL_DIR", "/scripts/sql")


def get_connection():
    return trino.dbapi.connect(
        host=TRINO_HOST,
        port=TRINO_PORT,
        user=TRINO_USER,
        catalog=TRINO_CATALOG,
        schema=TRINO_SCHEMA,
    )


def run_sql_files():
    sql_files = sorted(glob.glob(f"{SQL_DIR}/*.sql"))
    if not sql_files:
        print(f"No SQL files found in {SQL_DIR}")
        return

    conn = get_connection()
    cursor = conn.cursor()

    for path in sql_files:
        with open(path) as f:
            sql = f.read().strip()
        if not sql:
            continue
        print(f"Running {os.path.basename(path)}...")
        try:
            cursor.execute(sql)
            print(f"  OK — {os.path.basename(path)}")
        except Exception as e:
            print(f"  ERROR in {os.path.basename(path)}: {e}")

    cursor.close()
    conn.close()


# Run every 5 minutes — adjust as needed
schedule.every(5).minutes.do(run_sql_files)

print("Scheduler started.")
run_sql_files()  # run once immediately on startup

while True:
    schedule.run_pending()
    time.sleep(10)
