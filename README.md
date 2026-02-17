# Data Engineering Pipeline - Run Instructions

## Prerequisites
- Docker and Docker Compose installed.
- 4GB+ RAM available for containers.

## Steps to Run

1.  **Start the Infrastructure**:
    ```bash
    docker-compose up -d
    ```
    Wait for a few minutes for all services (Kafka, Airflow, Postgres) to be healthy.

2.  **Initialize Airflow (if not done automatically)**:
    - Access Airflow UI at `http://localhost:8080` (user: `airflow`, pass: `airflow`).
    - Enable the `1_data_generator_trigger` DAG.
    - Trigger it to start generating data into Kafka.

3.  **Submit Spark Job**:
    - We need to copy the spark script to the container first (or mount it).
    - *Correction*: I will mount the `spark` directory to the spark containers in the next step to make this seamless. 

    ```bash
    # (After I update docker-compose to mount ./spark:/opt/bitnami/spark/work)
    ./submit_spark_job.sh
    ```

4.  **Verify Data**:
    - **Kafka**: Check logs `docker-compose logs -f kafka`.
    - **Postgres**: Connect via pgAdmin4 to `localhost:5433` (User: `airflow`, Pass: `airflow`, DB: `retail_db`).
    - **Query**: `SELECT * FROM sales_dashboard ORDER BY window_start DESC;`
