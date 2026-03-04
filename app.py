from datetime import datetime
from threading import Lock, Thread
import uuid

from flask import Flask, jsonify, render_template, request
try:
    import cx_Oracle
except ModuleNotFoundError:
    import oracledb as cx_Oracle
import psycopg2

app = Flask(__name__)
jobs = {}
jobs_lock = Lock()

def oracle_to_postgres_type(ora_type):
    mapping = {
        "NUMBER": "NUMERIC",
        "VARCHAR2": "VARCHAR",
        "DATE": "TIMESTAMP",
        "CLOB": "TEXT"
    }
    for key in mapping:
        if key in ora_type:
            return mapping[key]
    return "TEXT"

def _job_log(job_id, line):
    with jobs_lock:
        if job_id in jobs:
            jobs[job_id]["logs"].append(f"[{datetime.now().strftime('%H:%M:%S')}] {line}")


def _job_update(job_id, **kwargs):
    with jobs_lock:
        if job_id in jobs:
            jobs[job_id].update(kwargs)


def run_migration_job(job_id, payload):
    ora_conn = None
    ora_cursor = None
    pg_conn = None
    pg_cursor = None

    try:
        _job_log(job_id, "Starting migration workflow")
        _job_update(job_id, status="running", progress=2)

        ora_host = payload["ora_host"]
        ora_sid = payload["ora_sid"]
        ora_user = payload["ora_user"]
        ora_pass = payload["ora_pass"]

        pg_host = payload["pg_host"]
        pg_db = payload["pg_db"]
        pg_user = payload["pg_user"]
        pg_pass = payload["pg_pass"]

        _job_log(job_id, "Connecting to Oracle source")
        dsn = cx_Oracle.makedsn(ora_host, 1521, sid=ora_sid)
        ora_conn = cx_Oracle.connect(ora_user, ora_pass, dsn)
        ora_cursor = ora_conn.cursor()
        _job_log(job_id, "Oracle connection established")
        _job_update(job_id, progress=10)

        _job_log(job_id, "Connecting to PostgreSQL target")
        pg_conn = psycopg2.connect(
            host=pg_host,
            database=pg_db,
            user=pg_user,
            password=pg_pass
        )
        pg_cursor = pg_conn.cursor()
        _job_log(job_id, "PostgreSQL connection established")
        _job_update(job_id, progress=18)

        _job_log(job_id, "Fetching source table list")
        ora_cursor.execute("SELECT table_name FROM user_tables")
        tables = ora_cursor.fetchall()
        total_tables = len(tables)

        if total_tables == 0:
            _job_log(job_id, "No tables found in Oracle schema")
            _job_update(
                job_id,
                status="completed",
                progress=100,
                message="Migration completed: no tables found."
            )
            return

        _job_log(job_id, f"Found {total_tables} table(s)")

        for index, table in enumerate(tables, start=1):
            table_name = table[0]
            _job_log(job_id, f"[{index}/{total_tables}] Processing table {table_name}")

            ora_cursor.execute(f"""
                SELECT column_name, data_type
                FROM user_tab_columns
                WHERE table_name = '{table_name}'
                ORDER BY column_id
            """)
            columns = ora_cursor.fetchall()

            col_defs = []
            for col_name, ora_type in columns:
                col_type = oracle_to_postgres_type(ora_type)
                col_defs.append(f"\"{col_name}\" {col_type}")

            create_sql = f"CREATE TABLE IF NOT EXISTS \"{table_name}\" ({', '.join(col_defs)});"
            pg_cursor.execute(create_sql)
            pg_conn.commit()
            _job_log(job_id, f"Schema synced for {table_name}")

            ora_cursor.execute(f"SELECT * FROM {table_name}")
            rows = ora_cursor.fetchall()

            if rows:
                placeholders = ",".join(["%s"] * len(rows[0]))
                insert_sql = f"INSERT INTO \"{table_name}\" VALUES ({placeholders})"
                for row in rows:
                    pg_cursor.execute(insert_sql, row)
                pg_conn.commit()
                _job_log(job_id, f"Inserted {len(rows)} row(s) into {table_name}")
            else:
                _job_log(job_id, f"No rows to migrate for {table_name}")

            progress = 20 + int((index / total_tables) * 78)
            _job_update(job_id, progress=min(progress, 99))

        _job_update(
            job_id,
            status="completed",
            progress=100,
            message="Migration Completed Successfully!"
        )
        _job_log(job_id, "Migration completed successfully")

    except Exception as error:
        _job_update(
            job_id,
            status="failed",
            message=f"Error: {error}"
        )
        _job_log(job_id, f"Migration failed: {error}")
    finally:
        if ora_cursor is not None:
            ora_cursor.close()
        if ora_conn is not None:
            ora_conn.close()
        if pg_cursor is not None:
            pg_cursor.close()
        if pg_conn is not None:
            pg_conn.close()


@app.route("/", methods=["GET"])
def index():
    return render_template("index.html")


@app.route("/start-migration", methods=["POST"])
def start_migration():
    required_fields = [
        "ora_host", "ora_sid", "ora_user", "ora_pass",
        "pg_host", "pg_db", "pg_user", "pg_pass"
    ]
    payload = {}

    for field in required_fields:
        value = request.form.get(field, "").strip()
        if not value:
            return jsonify({"error": f"Missing field: {field}"}), 400
        payload[field] = value

    job_id = str(uuid.uuid4())
    with jobs_lock:
        jobs[job_id] = {
            "status": "queued",
            "progress": 0,
            "message": "Migration queued",
            "logs": ["[SYSTEM] Job created"]
        }

    Thread(target=run_migration_job, args=(job_id, payload), daemon=True).start()
    return jsonify({"job_id": job_id})


@app.route("/migration-status/<job_id>", methods=["GET"])
def migration_status(job_id):
    with jobs_lock:
        job = jobs.get(job_id)
        if not job:
            return jsonify({"error": "Job not found"}), 404
        return jsonify(job)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
