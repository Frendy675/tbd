from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator
import pandas as pd

BASE_DIR = Path("/opt/airflow/dags")
SOURCE_CSV = BASE_DIR / "transaction.csv"
VALID_CSV = BASE_DIR / "transaksi_valid_lineage.csv"
QUARANTINE_CSV = BASE_DIR / "transaksi_karantina_lineage.csv"
LINEAGE_JSON = BASE_DIR / "lineage_manifest.json"


def hitung_sha256(path: Path) -> str:
  hasher = hashlib.sha256()
  with path.open("rb") as f:
    for chunk in iter(lambda: f.read(8192), b""):
      hasher.update(chunk)
  return hasher.hexdigest()[:16]


def t_extract_fn(**context):
  df = pd.read_csv(SOURCE_CSV)
  meta_extract = {
      "node_id": str(SOURCE_CSV),
      "rows": int(len(df)),
      "columns": list(df.columns),
      "sha256_short": hitung_sha256(SOURCE_CSV),
      "source_systems": sorted(df["source_system"].dropna().astype(str).unique().tolist())
      if "source_system" in df.columns
      else [],
      "ingestion_batches": sorted(df["ingestion_batch"].dropna().astype(str).unique().tolist())
      if "ingestion_batch" in df.columns
      else [],
  }
  context["ti"].xcom_push(key="meta_extract", value=meta_extract)
  print(f"[LINEAGE][EXTRACT] {json.dumps(meta_extract, indent=2)}")


def t_transform_fn(**context):
  meta_extract = context["ti"].xcom_pull(task_ids="t_extract", key="meta_extract")
  df = pd.read_csv(SOURCE_CSV)

  mask_valid = df["quantity"] > 0
  df_valid = df[mask_valid].copy()
  df_quarantine = df[~mask_valid].copy()

  df_valid.to_csv(VALID_CSV, index=False)
  df_quarantine.to_csv(QUARANTINE_CSV, index=False)

  meta_transform = {
      "rule": "quantity > 0",
      "upstream_node": meta_extract["node_id"],
      "downstream_nodes": [
          {
              "node_id": str(VALID_CSV),
              "role": "valid_output",
              "rows": int(len(df_valid)),
              "sha256_short": hitung_sha256(VALID_CSV),
          },
          {
              "node_id": str(QUARANTINE_CSV),
              "role": "quarantine_output",
              "rows": int(len(df_quarantine)),
              "sha256_short": hitung_sha256(QUARANTINE_CSV),
          },
      ],
  }
  context["ti"].xcom_push(key="meta_transform", value=meta_transform)
  print(f"[LINEAGE][TRANSFORM] {json.dumps(meta_transform, indent=2)}")


def t_record_lineage_fn(**context):
  meta_extract = context["ti"].xcom_pull(task_ids="t_extract", key="meta_extract")
  meta_transform = context["ti"].xcom_pull(task_ids="t_transform", key="meta_transform")

  manifest = {
      "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
      "dag_id": context["dag"].dag_id,
      "run_id": context["run_id"],
      "edges": [
          {
              "from": meta_extract["node_id"],
              "to": str(VALID_CSV),
              "transformation": "filter(quantity > 0)",
              "input_rows": meta_extract["rows"],
              "output_rows": meta_transform["downstream_nodes"][0]["rows"],
          },
          {
              "from": meta_extract["node_id"],
              "to": str(QUARANTINE_CSV),
              "transformation": "filter(NOT (quantity > 0))",
              "input_rows": meta_extract["rows"],
              "output_rows": meta_transform["downstream_nodes"][1]["rows"],
          },
      ],
      "nodes": {
          "source": meta_extract,
          "outputs": meta_transform["downstream_nodes"],
      },
  }

  LINEAGE_JSON.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
  print("=========================================")
  print("DATA LINEAGE MANIFEST")
  print("=========================================")
  print(json.dumps(manifest, indent=2))
  print(f"Tersimpan di: {LINEAGE_JSON}")


with DAG(
    dag_id="dag_lineage",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:
  t_extract = PythonOperator(
      task_id="t_extract",
      python_callable=t_extract_fn,
  )

  t_transform = PythonOperator(
      task_id="t_transform",
      python_callable=t_transform_fn,
  )

  t_record_lineage = PythonOperator(
      task_id="t_record_lineage",
      python_callable=t_record_lineage_fn,
  )

  t_extract >> t_transform >> t_record_lineage