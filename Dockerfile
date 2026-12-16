# FROM python:3.12-slim
# USER airflow
# RUN pip install --no-cache-dir kafka-python
# confluent_kafka \
# boto3



FROM apache/airflow:2.10.4

USER airflow

RUN pip install --no-cache-dir kafka-python==3.0.13

