from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta, datetime
import psycopg2

# Configuration
SPARK_MASTER = "spark://spark-master:7077"
# Path to the PySpark script inside the Airflow container (mounted via volumes) or available via shared volume
# Since Airflow and Spark share the ./spark volume mapped to /opt/airflow/spark (Airflow) and /opt/bitnami/spark/work (Spark),
# we need to make sure Airflow can see this script.
# In docker-compose, Airflow volume is ./spark:/opt/bitnami/spark/work is configured for Spark, but for Airflow?
# Let's check docker-compose again. Airflow has ./dags, ./logs, ./plugins, ./producer, ./datasets.
# It DOES NOT have ./spark mounted.
# We need to rely on the fact that SparkSubmitOperator sends the script to the master?
# Actually, SparkSubmitOperator usually runs spark-submit on the Airflow worker.
# We need the script to be accessible on the Airflow worker.
# I will assume we need to mount ./spark to Airflow or put the script in dags folder.
# Putting the script in dags/spark/etl_job.py is easier as dags is mounted.

SPARK_JOB_PATH = "/opt/airflow/dags/spark/etl_job.py" 
# I will move the script to dags/spark/etl_job.py in the next step to ensure visibility.

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

def notify_failure(context):
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    execution_date = context['execution_date']
    exception = context.get('exception')
    
    print(f"""
    ############################################################
    [CRITICAL] SLACK ALERT: Task Failed!
    DAG: {dag_id}
    Task: {task_id}
    Execution Date: {execution_date}
    Exception: {exception}
    ############################################################
    """)

default_args['on_failure_callback'] = notify_failure

def audit_start(**context):
    try:
        conn = psycopg2.connect(
            host='postgres',
            database='retail_db',
            user='retail_user',
            password='retail_password'
        )
        cursor = conn.cursor()
        
        dag_id = context['dag'].dag_id
        
        cursor.execute(
            "INSERT INTO pipeline_audit (dag_id, start_time, status, message) VALUES (%s, %s, %s, %s) RETURNING execution_id",
            (dag_id, datetime.now(), 'RUNNING', 'Pipeline started')
        )
        execution_id = cursor.fetchone()[0]
        conn.commit()
        conn.close()
        
        # Push execution_id to XCom
        context['ti'].xcom_push(key='execution_id', value=execution_id)
    except Exception as e:
        print(f"Audit start failed: {e}")

def audit_end(**context):
    try:
        execution_id = context['ti'].xcom_pull(key='execution_id', task_ids='audit_start_task')
        
        conn = psycopg2.connect(
            host='postgres',
            database='retail_db',
            user='retail_user',
            password='retail_password'
        )
        cursor = conn.cursor()
        
        cursor.execute(
            "UPDATE pipeline_audit SET end_time = %s, status = %s, message = %s WHERE execution_id = %s",
            (datetime.now(), 'SUCCESS', 'Pipeline completed successfully', execution_id)
        )
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"Audit end failed: {e}")

with DAG(
    'structured_data_pipeline_v2',
    default_args=default_args,
    description='Production-grade ETL using Spark and Airflow',
    schedule_interval='*/30 * * * *',
    start_date=days_ago(1),
    tags=['retail', 'etl', 'spark'],
    catchup=False,
) as dag:

    start_audit_task = PythonOperator(
        task_id='audit_start_task',
        python_callable=audit_start
    )

    # Submit PySpark Job via REST API
    # Since Airflow container lacks Spark binaries, we use the REST API exposed on port 6066.
    def submit_spark_job(**context):
        import requests
        import json
        import time
        
        url = "http://spark-master:6066/v1/submissions/create"
        headers = {"Content-Type": "application/json"}
        
        # Path to the script AS SEEN BY THE SPARK WORKER
        # We mapped ./spark:/opt/bitnami/spark/work in docker-compose for spark-master/worker
        app_resource = "file:///opt/bitnami/spark/work/etl_job.py"
        
        payload = {
            "appResource": app_resource,
            "sparkProperties": {
                "spark.master": "local[*]",
                "spark.app.name": "StructuredETL",
                "spark.submit.deployMode": "cluster",
                "spark.jars.packages": "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.kafka:kafka-clients:3.5.0,org.postgresql:postgresql:42.6.0,com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.35.0",
                "spark.driver.memory": "512m",
                "spark.executor.memory": "512m",
                "spark.cores.max": "1",
                "spark.driver.extraJavaOptions": "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED",
                "spark.executor.extraJavaOptions": "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED",
                "spark.executor.extraClassPath": "/opt/bitnami/spark/.ivy2/jars/*"
            },
            "clientSparkVersion": "3.5.0",
            "mainClass": "org.apache.spark.deploy.PythonRunner",
            "environmentVariables": {
                "DB_USER": "retail_user",
                "DB_PASSWORD": "retail_password",
                "DB_NAME": "retail_db",
                "DB_HOST": "postgres",
                "DB_PORT": "5432",
                "KAFKA_HOST": "kafka",
                "KAFKA_PORT": "29092",
                "KAFKA_TOPIC": "transactions",
                "GCP_PROJECT_ID": "project-78ea2dea-b09c-43ce-84b",
                "GCP_DATASET_ID": "retail_wh",
                "GCP_TEMP_BUCKET": "dataproc-temp-us-central1-432553263056-local"
            },
            "action": "CreateSubmissionRequest",
            "appArgs": [app_resource, ""] 
        }
        
        print(f"Submitting to {url} with payload: {json.dumps(payload)}")
        response = requests.post(url, headers=headers, data=json.dumps(payload))
        
        if response.status_code != 200:
            raise Exception(f"Submission failed: {response.text}")
            
        res_json = response.json()
        print(f"Response: {res_json}")
        
        if not res_json.get("success"):
             raise Exception(f"Submission not successful: {res_json}")
             
        submission_id = res_json["submissionId"]
        print(f"Job submitted. ID: {submission_id}")
        
        # Poll for completion
        status_url = f"http://spark-master:6066/v1/submissions/status/{submission_id}"
        
        while True:
            time.sleep(10)
            status_res = requests.get(status_url)
            status_data = status_res.json()
            driver_state = status_data.get("driverState")
            print(f"Status: {driver_state}")
            
            if driver_state in ["FINISHED"]:
                print("Job finished successfully.")
                break
            elif driver_state in ["FAILED", "ERROR", "KILLED", "UNKNOWN"]:
                raise Exception(f"Job failed with state: {driver_state}. Message: {status_data.get('message')}")
            # RUNNING, SUBMITTED, RELAUNCHING -> continue

    etl_task = PythonOperator(
        task_id='spark_etl_job',
        python_callable=submit_spark_job
    )

    end_audit_task = PythonOperator(
        task_id='audit_end_task',
        python_callable=audit_end
    )

    # Submit Inventory Analytics Job
    def submit_inventory_job(**context):
        import requests
        import json
        import time
        
        url = "http://spark-master:6066/v1/submissions/create"
        headers = {"Content-Type": "application/json"}
        
        # We need to make sure this file is available. 
        # For now, we will assume we mount usage of etl_job.py pattern.
        # But we need to copy inventory_job.py to a place reachable by Spark.
        # The Current setup mounts ./spark to /opt/bitnami/spark/work.
        # So we should put inventory_job.py in ./spark/inventory_job.py (local) which maps to /opt/bitnami/spark/work/inventory_job.py
        
        app_resource = "file:///opt/bitnami/spark/work/inventory_job.py"
        
        payload = {
            "appResource": app_resource,
            "sparkProperties": {
                "spark.master": "local[*]",
                "spark.app.name": "InventoryAnalytics",
                "spark.submit.deployMode": "cluster",
                "spark.jars.packages": "org.postgresql:postgresql:42.6.0,com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.35.0",
                "spark.driver.memory": "512m",
                "spark.executor.memory": "512m",
                "spark.cores.max": "1",
                "spark.driver.extraJavaOptions": "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
                "spark.executor.extraJavaOptions": "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
                "spark.executor.extraClassPath": "/opt/bitnami/spark/.ivy2/jars/*"
            },
            "clientSparkVersion": "3.5.0",
            "mainClass": "org.apache.spark.deploy.PythonRunner",
            "environmentVariables": {
                 "DB_USER": "retail_user",
                 "DB_PASSWORD": "retail_password",
                 "DB_NAME": "retail_db",
                 "DB_HOST": "postgres",
                 "DB_PORT": "5432",
                 "GCP_PROJECT_ID": "project-78ea2dea-b09c-43ce-84b",
                 "GCP_DATASET_ID": "retail_wh",
                 "GCP_TEMP_BUCKET": "dataproc-temp-us-central1-432553263056-local"
            },
            "action": "CreateSubmissionRequest",
            "appArgs": [app_resource, ""] 
        }
        
        print(f"Submitting to {url} with payload: {json.dumps(payload)}")
        response = requests.post(url, headers=headers, data=json.dumps(payload))
        
        if response.status_code != 200:
            raise Exception(f"Submission failed: {response.text}")
            
        res_json = response.json()
        print(f"Response: {res_json}")
        
        if not res_json.get("success"):
             raise Exception(f"Submission not successful: {res_json}")
             
        submission_id = res_json["submissionId"]
        print(f"Job submitted. ID: {submission_id}")
        
        # Poll
        status_url = f"http://spark-master:6066/v1/submissions/status/{submission_id}"
        while True:
            time.sleep(10)
            status_res = requests.get(status_url)
            status_data = status_res.json()
            driver_state = status_data.get("driverState")
            print(f"Status: {driver_state}")
            
            if driver_state in ["FINISHED"]:
                print("Job finished successfully.")
                break
            elif driver_state in ["FAILED", "ERROR", "KILLED", "UNKNOWN"]:
                raise Exception(f"Job failed with state: {driver_state}. Message: {status_data.get('message')}")

    inventory_task = PythonOperator(
        task_id='inventory_start_job',
        python_callable=submit_inventory_job
    )

    start_audit_task >> etl_task >> inventory_task >> end_audit_task

