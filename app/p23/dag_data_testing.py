from datetime import datetime
from pathlib import Path
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
import pandas as pd

CSV_PATH = Path("/opt/airflow/dags/transaction.csv")


def cek_quantity_positif():
  if not CSV_PATH.exists():
    raise AirflowException(f"File tidak ditemukan: {CSV_PATH}")

  df = pd.read_csv(CSV_PATH)
  baris_tidak_valid = df[df["quantity"] <= 0]

  print(f"Total baris diperiksa : {len(df)}")
  print(f"Baris quantity <= 0   : {len(baris_tidak_valid)}")

  if not baris_tidak_valid.empty:
    print("Contoh transaksi bermasalah:")
    print(baris_tidak_valid[["transaction_id", "quantity", "amount"]].head())
    raise AirflowException(
        f"Data testing gagal: ditemukan {len(baris_tidak_valid)} baris dengan quantity <= 0."
    )

  print("Data testing lolos: semua quantity > 0.")


with DAG(
    dag_id="dag_testing",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:
  t_cek_quantity = PythonOperator(
      task_id="t_cek_quantity",
      python_callable=cek_quantity_positif,
  )

  t_cek_quantity