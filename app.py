from flask import Flask, render_template, request
import cx_Oracle
import psycopg2

app = Flask(__name__)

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

@app.route("/", methods=["GET", "POST"])
def index():
    message = ""
    if request.method == "POST":
        try:
            ora_host = request.form["ora_host"]
            ora_sid = request.form["ora_sid"]
            ora_user = request.form["ora_user"]
            ora_pass = request.form["ora_pass"]

            pg_host = request.form["pg_host"]
            pg_db = request.form["pg_db"]
            pg_user = request.form["pg_user"]
            pg_pass = request.form["pg_pass"]

            # Connect Oracle
            dsn = cx_Oracle.makedsn(ora_host, 1521, sid=ora_sid)
            ora_conn = cx_Oracle.connect(ora_user, ora_pass, dsn)
            ora_cursor = ora_conn.cursor()

            # Connect PostgreSQL
            pg_conn = psycopg2.connect(
                host=pg_host,
                database=pg_db,
                user=pg_user,
                password=pg_pass
            )
            pg_cursor = pg_conn.cursor()

            # Get Oracle tables
            ora_cursor.execute("SELECT table_name FROM user_tables")
            tables = ora_cursor.fetchall()

            for table in tables:
                table_name = table[0]

                # Get columns
                ora_cursor.execute(f"""
                    SELECT column_name, data_type
                    FROM user_tab_columns
                    WHERE table_name = '{table_name}'
                """)
                columns = ora_cursor.fetchall()

                col_defs = []
                for col in columns:
                    col_name = col[0]
                    col_type = oracle_to_postgres_type(col[1])
                    col_defs.append(f"{col_name} {col_type}")

                create_sql = f"CREATE TABLE IF NOT EXISTS {table_name} ({', '.join(col_defs)});"
                pg_cursor.execute(create_sql)
                pg_conn.commit()

                # Copy data
                ora_cursor.execute(f"SELECT * FROM {table_name}")
                rows = ora_cursor.fetchall()

                if rows:
                    placeholders = ",".join(["%s"] * len(rows[0]))
                    insert_sql = f"INSERT INTO {table_name} VALUES ({placeholders})"
                    for row in rows:
                        pg_cursor.execute(insert_sql, row)
                    pg_conn.commit()

            message = "Migration Completed Successfully!"

        except Exception as e:
            message = f"Error: {str(e)}"

    return render_template("index.html", message=message)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
