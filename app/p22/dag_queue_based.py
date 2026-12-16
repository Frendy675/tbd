
import json
import logging
import time

from pathlib import Path
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowSkipException

from kafka import KafkaConsumer


# ==================================================
# 1. KAFKA CONFIGURATION
# ==================================================

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"

KAFKA_TOPIC = "data_orchestrator"

KAFKA_GROUP_ID = "airflow_queue_consumer"


# ==================================================
# 2. OUTPUT DIRECTORY
# ==================================================

BASE_DIR = Path("/opt/airflow/data")

OUTPUT_DIR = BASE_DIR / "kafka"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# ==================================================
# 3. DEFAULT ARGUMENTS
# ==================================================

default_args = {
    "owner": "data-orchestrator",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


# ==================================================
# 4. CONSUME MESSAGE FROM KAFKA
# ==================================================

def consume_kafka_messages():

    logging.info("======================================")
    logging.info("STARTING QUEUE BASED ORCHESTRATOR")
    logging.info("======================================")

    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,

        group_id=KAFKA_GROUP_ID,

        enable_auto_commit=False,

        auto_offset_reset="earliest",

        consumer_timeout_ms=1000,

        max_poll_records=100,

        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        ),

        request_timeout_ms=30000,

        session_timeout_ms=10000,
    )

    messages = []

    try:

        # Subscribe ke Kafka topic
        consumer.subscribe([KAFKA_TOPIC])

        logging.info(
            f"Kafka Server: {KAFKA_BOOTSTRAP_SERVERS}"
        )

        logging.info(
            f"Kafka Topic: {KAFKA_TOPIC}"
        )

        logging.info(
            f"Consumer Group: {KAFKA_GROUP_ID}"
        )

        # ------------------------------------------
        # Mengambil pesan dari Kafka
        # ------------------------------------------

        deadline = time.monotonic() + 30

        first_message_time = None

        while time.monotonic() < deadline:

            records = consumer.poll(
                timeout_ms=1000,
                max_records=100
            )

            for topic_partition, kafka_messages in records.items():

                for message in kafka_messages:

                    logging.info(
                        f"MESSAGE RECEIVED: {message.value}"
                    )

                    messages.append({

                        "topic": message.topic,

                        "partition": message.partition,

                        "offset": message.offset,

                        "timestamp": message.timestamp,

                        "data": message.value

                    })

                    if first_message_time is None:
                        first_message_time = time.monotonic()

            # Berhenti 2 detik setelah pesan terakhir
            if first_message_time is not None:

                if time.monotonic() - first_message_time >= 2:
                    break

        # ------------------------------------------
        # Validasi pesan
        # ------------------------------------------

        if not messages:

            logging.warning(
                "No new messages found in Kafka."
            )

            raise AirflowSkipException(
                "Tidak ada pesan baru untuk diproses."
            )

        # ------------------------------------------
        # Simpan output JSONL
        # ------------------------------------------

        timestamp = datetime.now(
            timezone.utc
        ).strftime("%Y%m%d_%H%M%S_%f")

        output_file = OUTPUT_DIR / (
            f"kafka_output_{timestamp}.jsonl"
        )

        temp_file = output_file.with_suffix(".tmp")

        with open(
            temp_file,
            "w",
            encoding="utf-8"
        ) as file:

            for item in messages:

                file.write(
                    json.dumps(
                        item,
                        ensure_ascii=False
                    ) + "\n"
                )

        # Pindahkan file sementara ke output final
        temp_file.replace(output_file)

        # Commit offset setelah output berhasil dibuat
        consumer.commit()

        # ------------------------------------------
        # Logging hasil
        # ------------------------------------------

        logging.info("======================================")

        logging.info(
            f"TOTAL MESSAGE: {len(messages)}"
        )

        logging.info(
            f"OUTPUT FILE: {output_file}"
        )

        logging.info(
            "QUEUE BASED PROCESSING SUCCESS"
        )

        logging.info("======================================")

    finally:

        consumer.close()


# ==================================================
# 5. AIRFLOW DAG
# ==================================================

with DAG(

    dag_id="queue_based_orchestrator",

    default_args=default_args,

    description="Queue Based Orchestration using Apache Kafka",

    start_date=datetime(2026, 1, 1),

    schedule_interval="*/1 * * * *",

    catchup=False,

    max_active_runs=1,

    tags=["queue-based", "kafka", "p22"],

) as dag:

    consume_kafka_task = PythonOperator(

        task_id="consume_kafka_messages",

        python_callable=consume_kafka_messages,

    )
