
from pathlib import Path
import csv
import shutil
import logging

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowSkipException

# Kompatibilitas sensor Airflow
try:
    from airflow.providers.standard.sensors.python import PythonSensor
except ImportError:
    from airflow.sensors.python import PythonSensor


# =====================================
# FOLDER PEMANTAUAN
# =====================================

BASE_DIR = Path("/opt/airflow/data")

INPUT_DIR = BASE_DIR / "input"
PROCESSED_DIR = BASE_DIR / "processed"

INPUT_DIR.mkdir(parents=True, exist_ok=True)
PROCESSED_DIR.mkdir(parents=True, exist_ok=True)


# =====================================
# DEFAULT ARGUMENTS
# =====================================

default_args = {
    "owner": "data-orchestrator",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


# =====================================
# CEK FILE CSV
# =====================================

def check_file():

    files = list(INPUT_DIR.glob("*.csv"))

    logging.info(f"Jumlah file ditemukan: {len(files)}")

    for file in files:
        logging.info(f"File terdeteksi: {file.name}")

    return len(files) > 0


# =====================================
# PROSES FILE CSV
# =====================================

def process_file():

    files = sorted(INPUT_DIR.glob("*.csv"))

    if not files:
        raise AirflowSkipException(
            "Tidak ada file CSV untuk diproses."
        )

    for file_path in files:

        logging.info(
            f"Mulai memproses: {file_path.name}"
        )

        total_rows = 0

        with open(
            file_path,
            mode="r",
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.DictReader(file)

            if not reader.fieldnames:
                raise ValueError(
                    "CSV tidak memiliki header."
                )

            logging.info(
                f"Kolom CSV: {reader.fieldnames}"
            )

            for row in reader:
                total_rows += 1

                if total_rows <= 5:
                    logging.info(f"Data: {row}")

        logging.info(
            f"Total baris data: {total_rows}"
        )

        destination = PROCESSED_DIR / file_path.name

        shutil.move(
            str(file_path),
            str(destination)
        )

        logging.info(
            f"File berhasil dipindahkan ke: {destination}"
        )


# =====================================
# DEFINISI DAG
# =====================================

with DAG(
    dag_id="file_based_orchestrator",

    default_args=default_args,

    description="File Based Data Orchestrator",

    start_date=datetime(2026, 1, 1),

    schedule="*/1 * * * *",

    catchup=False,

    tags=["file-based", "p22"],

) as dag:

    wait_for_file = PythonSensor(
        task_id="wait_for_csv_file",

        python_callable=check_file,

        poke_interval=10,

        timeout=300,

        mode="reschedule",
    )

    process_csv = PythonOperator(
        task_id="process_csv_file",

        python_callable=process_file,
    )

    wait_for_file >> process_csv
