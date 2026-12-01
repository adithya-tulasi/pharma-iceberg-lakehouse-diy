# Pharma Rx Claims Lakehouse & GDPR Erasure Pipeline

A 100% local, zero-cost open-table Data Lakehouse implementing **GxP/ALCOA+ schema-drift quarantine**, **Apache Iceberg v2 ACID upserts (`MERGE INTO`)**, **Merge-on-Read (MoR) GDPR crypto-shredding**, **Z-Order compaction**, and **idempotent Apache Airflow orchestration**.

---

## Architecture Overview

```text
+-------------------+      +-----------------------+      +-----------------------------------+

|  Vendor Rx Drop   | ---> |   Bronze Layer (S3)   | ---> |   Silver Iceberg v2 Table         |
|  (JSON / Parquet) |      |   - Raw Immutable     |      |   - Partition: days(claim_date),  |
+-------------------+      |   - Schema Drift      |      |     bucket(8, patient_token)      |

                           |     Quarantine        |      |   - MoR Deletes + Bloom Filter    |
                           +-----------------------+      +-----------------------------------+
                                                                           |
                                                                           v
+-------------------+      +-----------------------+      +-----------------------------------+

|  Apache Airflow   | ---> |   Token Vault (S3)    | ---> |   Nightly Iceberg Maintenance     |
|  - S3KeySensor    |      |   - Pseudonymization  |      |   - Z-Order Compaction            |
|    (reschedule)   |      |   - Crypto-Shredding  |      |   - Position Delete Rewrite       |
|  - {{ ds }} runs  |      |     for GDPR Erasure  |      |   - Snapshot Expiration           |
+-------------------+      +-----------------------+      +-----------------------------------+
```

### Local Docker Stack vs. Cloud Equivalents

| Layer | Local Stack (`docker-compose.yml`) | Cloud Production Equivalent |
| :--- | :--- | :--- |
| **Object Storage** | **MinIO** (`s3a://bronze`, `silver`, `warehouse`, `vault`) | Amazon S3 |
| **Open Table Catalog** | **Apache Iceberg REST Catalog** (`tabulario/iceberg-rest:1.6.0`) | AWS Glue Data Catalog |
| **Distributed Compute** | **Apache Spark 3.5.3 + Iceberg 1.6.1** (REST Submission API) | AWS Glue / EMR Serverless |
| **Workflow Orchestration** | **Apache Airflow 2.10.2** (`LocalExecutor` + Postgres 15) | AWS MWAA |

---

## Key Engineering Highlights

1. **GxP / ALCOA+ Schema-Drift Quarantine (`src/jobs/bronze_to_quarantine.py`):**
   - Preserves raw immutable vendor payloads in Bronze while safely parsing malformed numeric fields (e.g., `patient_age = "pending"`) via `try_cast`, routing invalid records to a dead-letter Quarantine prefix without failing batch pipelines.
2. **Apache Iceberg v2 Silver Table (`src/jobs/silver_iceberg_merge.py`):**
   - Configured with `'format-version' = '2'`, hidden partitioning (`days(claim_date), bucket(8, patient_token)`), `'write.delete.mode' = 'merge-on-read'`, `'write.merge.mode' = 'copy-on-write'`, and Parquet Bloom filters on `patient_token`.
   - Executes idempotent `MERGE INTO` CDC upserts and deletes.
3. **GDPR "Right to Be Forgotten" & Z-Order Compaction (`src/jobs/gdpr_erasure_and_compaction.py`):**
   - Purges the subject's key mapping from the **Token Vault** (crypto-shredding) and executes a Merge-on-Read `DELETE` writing lightweight Position Delete files.
   - Runs `CALL system.rewrite_data_files` with `zorder(drug_ndc, country)`, compacts position delete files (`rewrite_position_delete_files`), and expires historical snapshots (`expire_snapshots`) so erased records cannot be recovered via Time Travel.
4. **Idempotent Airflow Orchestration (`airflow/dags/pharma_rx_lakehouse_dag.py`):**
   - Uses `S3KeySensor(mode="reschedule")` to avoid worker slot starvation while waiting for `_SUCCESS` markers, parameterizes every task with logical date `{{ ds }}`, and submits PySpark jobs via Spark's REST API with automatic `stderr` log surfacing on failures.

---

## Quickstart

### 1. Start the Local Lakehouse Stack
```bash
docker compose up -d
```

### 2. Configure the MinIO S3 Connection in Airflow
```bash
docker exec -it lakehouse-airflow-webserver airflow connections add minio_s3_conn \
  --conn-type aws \
  --conn-login admin \
  --conn-password password123 \
  --conn-extra '{"endpoint_url": "http://minio:9000", "region_name": "us-east-1"}'
```

### 3. Trigger the End-to-End DAG
- Open **Airflow UI** at `http://localhost:8088` (`admin` / `admin`), unpause `pharma_rx_lakehouse_pipeline`, and click **Trigger DAG**.
- Inspect object storage buckets in **MinIO Console** at `http://localhost:9001` (`admin` / `password123`) and cluster execution in **Spark Master UI** at `http://localhost:8080`.
