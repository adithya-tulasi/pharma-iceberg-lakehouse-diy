import json
import time
import urllib.request
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

default_args = {
    "owner": "pharma-data-eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def submit_spark_job(script_path: str, app_args: list[str], app_name: str):
    """Submits a PySpark script to Spark Standalone REST API and polls until FINISHED."""
    submit_url = "http://spark-master:6066/v1/submissions/create"
    payload = {
        "action": "CreateSubmissionRequest",
        "appArgs": [script_path, *app_args],
        "appResource": "",
        "clientSparkVersion": "3.5.3",
        "environmentVariables": {
            "SPARK_ENV_LOADED": "1",
            "AWS_ACCESS_KEY_ID": "admin",
            "AWS_SECRET_ACCESS_KEY": "password123",
            "AWS_REGION": "us-east-1",
        },
        "mainClass": "org.apache.spark.deploy.SparkSubmit",
        "sparkProperties": {
            "spark.master": "spark://spark-master:7077",
            "spark.app.name": app_name,
            "spark.submit.deployMode": "cluster",
            "spark.jars": ",".join([
                "/opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.6.1.jar",
                "/opt/spark/jars/iceberg-aws-bundle-1.6.1.jar",
                "/opt/spark/jars/hadoop-aws-3.3.4.jar",
                "/opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar",
            ]),
            "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.lakehouse.type": "rest",
            "spark.sql.catalog.lakehouse.uri": "http://iceberg-rest:8181",
            "spark.sql.catalog.lakehouse.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
            "spark.sql.catalog.lakehouse.warehouse": "s3://warehouse/",
            "spark.sql.catalog.lakehouse.s3.endpoint": "http://minio:9000",
            "spark.sql.catalog.lakehouse.s3.path-style-access": "true",
            "spark.sql.catalog.lakehouse.s3.access-key-id": "admin",
            "spark.sql.catalog.lakehouse.s3.secret-access-key": "password123",
            "spark.sql.defaultCatalog": "lakehouse",
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.access.key": "admin",
            "spark.hadoop.fs.s3a.secret.key": "password123",
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        },
    }

    req = urllib.request.Request(
        submit_url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json;charset=UTF-8"},
    )
    with urllib.request.urlopen(req) as resp:
        res_data = json.loads(resp.read().decode("utf-8"))

    submission_id = res_data.get("submissionId")
    if not res_data.get("success") or not submission_id:
        raise RuntimeError(f"Spark REST submission failed: {res_data}")

    status_url = f"http://spark-master:6066/v1/submissions/status/{submission_id}"
    while True:
        time.sleep(5)
        with urllib.request.urlopen(status_url) as status_resp:
            status_data = json.loads(status_resp.read().decode("utf-8"))
        state = status_data.get("driverState")
        if state == "FINISHED":
            return submission_id
        if state in {"FAILED", "KILLED", "ERROR"}:
            worker_logs = ""
            try:
                log_url = f"http://spark-worker:8081/logPage/?driverId={submission_id}&logType=stderr"
                with urllib.request.urlopen(log_url, timeout=5) as log_resp:
                    raw_html = log_resp.read().decode("utf-8", errors="replace")
                    start = raw_html.find("<pre>")
                    end = raw_html.find("</pre>")
                    if start != -1 and end != -1:
                        worker_logs = f"\n--- Spark Driver stderr ---\n{raw_html[start + 5:end][-3000:]}"
            except Exception as log_err:
                worker_logs = f"\n(Could not fetch worker stderr: {log_err})"
            raise RuntimeError(f"Spark driver {submission_id} ended in state {state}: {status_data}{worker_logs}")



with DAG(
    dag_id="pharma_rx_lakehouse_pipeline",
    default_args=default_args,
    description="End-to-end GxP/GDPR Pharma Rx Lakehouse (Bronze Quarantine -> Silver Iceberg MERGE -> Z-Order Compaction)",
    schedule="@daily",
    start_date=datetime(2026, 11, 28),
    catchup=False,
    max_active_runs=1,
    tags=["pharma", "iceberg", "gxp", "gdpr"],
) as dag:

    generate_vendor_drop = PythonOperator(
        task_id="generate_vendor_rx_drop",
        python_callable=submit_spark_job,
        op_kwargs={
            "script_path": "/opt/spark/work-dir/src/jobs/generate_rx_claims.py",
            "app_args": ["--ingest_date", "{{ ds }}"],
            "app_name": "GeneratePharmaRxClaims_{{ ds }}",
        },
    )

    wait_for_bronze_success = S3KeySensor(
        task_id="wait_for_bronze_success_marker",
        bucket_name="bronze",
        bucket_key="rx_claims/ingest_date={{ ds }}/_SUCCESS",
        aws_conn_id="minio_s3_conn",
        mode="reschedule",
        poke_interval=15,
        timeout=600,
    )

    bronze_schema_quarantine = PythonOperator(
        task_id="bronze_schema_drift_quarantine",
        python_callable=submit_spark_job,
        op_kwargs={
            "script_path": "/opt/spark/work-dir/src/jobs/bronze_to_quarantine.py",
            "app_args": ["--ingest_date", "{{ ds }}"],
            "app_name": "BronzeSchemaDriftQuarantine_{{ ds }}",
        },
    )

    silver_iceberg_merge = PythonOperator(
        task_id="silver_iceberg_cdc_merge",
        python_callable=submit_spark_job,
        op_kwargs={
            "script_path": "/opt/spark/work-dir/src/jobs/silver_iceberg_merge.py",
            "app_args": ["--ingest_date", "{{ ds }}"],
            "app_name": "SilverIcebergMerge_{{ ds }}",
        },
    )

    iceberg_nightly_maintenance = PythonOperator(
        task_id="iceberg_zorder_and_snapshot_maintenance",
        python_callable=submit_spark_job,
        op_kwargs={
            "script_path": "/opt/spark/work-dir/src/jobs/gdpr_erasure_and_compaction.py",
            "app_args": ["--patient_token", "tok_1001"],
            "app_name": "GDPRErasureAndCompaction_{{ ds }}",
        },
    )

    (
        generate_vendor_drop
        >> wait_for_bronze_success
        >> bronze_schema_quarantine
        >> silver_iceberg_merge
        >> iceberg_nightly_maintenance
    )
