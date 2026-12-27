# ALAOUI_OUNNABI_HABATI_ILOUGUI
Project de d├®tection de qualit├® de l'air


---

# Real-Time Air Quality Anomaly Detection Platform
## Project Overview
A real-time data processing platform for monitoring air quality and detecting abnormal pollution measurements.
The platform simulates IoT sensors, streams measurements through Apache Kafka, processes and validates incoming data, detects anomalies, and orchestrates workflows using Apache Airflow.
## Architecture
- IoT Sensor Simulator: generates air quality measurements.
- Apache Kafka: transfers sensor data through Kafka topics.
- ETL Processing: validates, cleans, and processes records.
- Anomaly Detection: identifies abnormal measurements, including high PM2.5 concentrations.
- Apache Airflow: orchestrates and monitors pipeline execution.
- PostgreSQL: currently stores Airflow metadata.
## Kafka Topics
- raw_data: incoming sensor measurements.
- processed_data: validated and processed measurements.
- anomalies: measurements identified as anomalous.
## Technologies
- Python 3.12
- Apache Kafka 4.1.0
- Apache Airflow 2.10.5
- PostgreSQL 13
- Docker and Docker Compose
- kafka-python, NumPy, Pandas

## GitHub Repository

## Project Structure

- airflow/dags/: Airflow DAGs and sensors
- api/: API application
- dashbord/: Dashboard application
- data/: Project data
- database/: Database resources
- docs/: Project documentation
- etl/: Data validation and processing
- ml/: Machine learning components
- simulator/: IoT sensor simulator
- streaming/: Kafka producer and consumers
- Dockerfile: Airflow image configuration
- docker-compose.yml: Docker services
- requirements.txt: Python dependencies

## Project Structure

- airflow/dags/: Airflow DAGs and sensors
- api/: API application
- dashbord/: Dashboard application
- data/: Project data
- database/: Database resources
- docs/: Project documentation
- etl/: Data validation and processing
- ml/: Machine learning components
- simulator/: IoT sensor simulator
- streaming/: Kafka producer and consumers
- Dockerfile: Airflow image configuration
- docker-compose.yml: Docker services
- requirements.txt: Python dependencies

## Installation and Execution

Start Docker services:
docker compose up -d --build

Check services:
docker compose ps

List Airflow DAGs:
docker compose exec airflow-scheduler airflow dags list

Airflow Web UI: http://localhost:8080

Run the sensor producer:
python -m streaming.producer

Stop services:
docker compose down

## Installation and Execution

Start Docker services:
docker compose up -d --build

Check services:
docker compose ps

List Airflow DAGs:
docker compose exec airflow-scheduler airflow dags list

Airflow Web UI: http://localhost:8080

Run the sensor producer:
python -m streaming.producer

Stop services:
docker compose down

## Current Development Status

- [x] Docker environment configured
- [x] Kafka service and topics configured
- [x] Sensor simulator and producer
- [x] ETL validation and anomaly detection
- [x] Airflow DAG and Kafka sensors
- [x] Successful manual DAG execution
- [ ] Backfill workflow
- [ ] Monitoring improvements
- [ ] Automated tests
- [ ] Dedicated project data storage
- [ ] API and dashboard implementation

## Important Notes

- PostgreSQL currently stores Airflow metadata.
- The current batch-processing workflow processes up to 10 records per run.
- Stream completion currently relies on an inactivity period.
- Never commit passwords, API keys, tokens, or secrets.

## Team

Collaborative academic DataOps/MLOps project.

## Current Development Status

- [x] Docker environment configured
- [x] Kafka service and topics configured
- [x] Sensor simulator and producer
- [x] ETL validation and anomaly detection
- [x] Airflow DAG and Kafka sensors
- [x] Successful manual DAG execution
- [ ] Backfill workflow
- [ ] Monitoring improvements
- [ ] Automated tests
- [ ] Dedicated project data storage
- [ ] API and dashboard implementation

## Important Notes

- PostgreSQL currently stores Airflow metadata.
- The current batch-processing workflow processes up to 10 records per run.
- Stream completion currently relies on an inactivity period.
- Never commit passwords, API keys, tokens, or secrets.

## Team

Collaborative academic DataOps/MLOps project.
