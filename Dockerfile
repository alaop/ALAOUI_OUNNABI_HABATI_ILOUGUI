FROM apache/airflow:2.10.5
USER airflow
RUN python -m pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt" \
    "apache-airflow==2.10.5" \
    apache-airflow-providers-apache-kafka \
    apache-airflow-providers-postgres \
    kafka-python     confluent-kafka==2.8.0  \
    psycopg2-binary \
    python-dotenv
