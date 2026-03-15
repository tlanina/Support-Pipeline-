from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.models import Variable
from datetime import datetime
import json
import duckdb


def detect_new_calls(ti):

    hook = MySqlHook(mysql_conn_id="support_calls")

    last_time = Variable.get("last_loaded_call_time", default_var="2000-01-01 00:00:00")

    query = f"""
    SELECT call_id
    FROM calls
    WHERE call_time > '{last_time}'
    """

    rows = hook.get_records(query)

    call_ids = [r[0] for r in rows]

    ti.xcom_push(key="call_ids", value=call_ids)


def load_telephony_details(ti):

    call_ids = ti.xcom_pull(task_ids="detect_new_calls", key="call_ids")

    with open("/usr/local/airflow/dags/hw2/telephony/telephony_data.json") as f:
        data = json.load(f)

    telephony_dict = {d["call_id"]: d for d in data}

    result = []

    for cid in call_ids:
        if cid in telephony_dict:
            result.append(telephony_dict[cid])

    ti.xcom_push(key="telephony", value=result)


def transform_and_load_duckdb(ti):

    hook = MySqlHook(mysql_conn_id="support_calls")

    call_ids = ti.xcom_pull(task_ids="detect_new_calls", key="call_ids")
    telephony = ti.xcom_pull(task_ids="load_telephony_details", key="telephony")

    if not call_ids:
        return

    ids = ",".join(map(str, call_ids))

    query = f"""
    SELECT c.call_id, c.call_time, c.phone, c.direction, c.status,
           e.full_name, e.team
    FROM calls c
    JOIN employees e
    ON c.employee_id = e.employee_id
    WHERE c.call_id IN ({ids})
    """

    rows = hook.get_records(query)

    con = duckdb.connect("/usr/local/airflow/dags/hw2/support_calls.duckdb")

    con.execute("""
    CREATE TABLE IF NOT EXISTS support_call_enriched (
        call_id INTEGER PRIMARY KEY,
        call_time TIMESTAMP,
        phone VARCHAR,
        direction VARCHAR,
        status VARCHAR,
        full_name VARCHAR,
        team VARCHAR,
        duration_sec INTEGER,
        short_description VARCHAR
    )
    """)

    telephony_dict = {t["call_id"]: t for t in telephony}

    for r in rows:

        t = telephony_dict.get(r[0])

        if not t:
            continue

        con.execute("""
        INSERT OR REPLACE INTO support_call_enriched
        VALUES (?,?,?,?,?,?,?,?,?)
        """, (
            r[0], r[1], r[2], r[3], r[4], r[5], r[6],
            t["duration_sec"], t["short_description"]
        ))

    con.close()

    last = hook.get_first("SELECT MAX(call_time) FROM calls")[0]

    Variable.set("last_loaded_call_time", str(last))


dag = DAG(
    dag_id="support_call_pipeline",
    start_date=datetime(2024,1,1),
    schedule="@hourly",
    catchup=False
)


t1 = PythonOperator(
    task_id="detect_new_calls",
    python_callable=detect_new_calls,
    dag=dag
)

t2 = PythonOperator(
    task_id="load_telephony_details",
    python_callable=load_telephony_details,
    dag=dag
)

t3 = PythonOperator(
    task_id="transform_and_load_duckdb",
    python_callable=transform_and_load_duckdb,
    dag=dag
)

t1 >> t2 >> t3