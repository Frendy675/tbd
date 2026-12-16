from datetime import datetime
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator
import pandas as pd

CSV_PATH = Path("/opt/airflow/dags/transaction.csv")


def jalankan_profiling():
  if not CSV_PATH.exists():
    raise FileNotFoundError(f"File CSV tidak ditemukan di: {CSV_PATH}")

  df = pd.read_csv(CSV_PATH)
  total_baris = len(df)
  ringkasan = []

  for col in df.columns:
    null_cnt = int(df[col].isna().sum())
    null_pct = round((null_cnt / total_baris) * 100, 2)
    unik_cnt = int(df[col].nunique(dropna=True))

    baris = {
        "kolom": col,
        "tipe_data": str(df[col].dtype),
        "null (%)": null_pct,
        "nilai_unik": unik_cnt,
    }

    if pd.api.types.is_numeric_dtype(df[col]):
      baris.update({
          "min": float(df[col].min()),
          "median": float(df[col].median()),
          "mean": round(float(df[col].mean()), 2),
          "max": float(df[col].max()),
      })

    ringkasan.append(baris)

  print(f"Total baris dataset: {total_baris}")
  print("=== PROFIL KOLOM & DISTRIBUSI ===")
  print(pd.DataFrame(ringkasan).to_string(index=False))


with DAG(
    dag_id="dag_profiling",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:
  t_profiling = PythonOperator(
      task_id="jalankan_data_profiling",
      python_callable=jalankan_profiling,
  )

  t_profiling