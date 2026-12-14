from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="dag_tiap_menit",
    start_date=datetime(2026, 1, 1),
    schedule="* * * * *", 
    catchup=False,
    max_active_runs=1,
) as dag:
    t1 = BashOperator(
        task_id="ambil_data",
        bash_command='echo "1. Ambil data" && sleep 2',
    )
    t2 = BashOperator(
        task_id="olah_a",
        bash_command='echo "2a. Olah A" && sleep 3',
    )
    t3 = BashOperator(
        task_id="olah_b",
        bash_command='echo "2b. Olah B" && sleep 3',
    )
    t4 = BashOperator(
        task_id="simpan",
        bash_command='echo "3. Selesai!"',
    )

    t1 >> t2 >> t3 >> t4