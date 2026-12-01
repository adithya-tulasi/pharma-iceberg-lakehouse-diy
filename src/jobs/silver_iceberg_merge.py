import argparse
from pyspark.sql import SparkSession, Window, functions as F


def create_silver_table(spark: SparkSession):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS lakehouse.silver.rx_claims (
            claim_id STRING,
            patient_token STRING,
            country STRING,
            prescriber_npi STRING,
            drug_ndc STRING,
            drug_name STRING,
            therapy_area STRING,
            patient_age INT,
            claim_date DATE,
            amount DOUBLE,
            cdc_op STRING,
            updated_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(claim_date), bucket(8, drug_ndc))
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'copy-on-write',
            'write.update.mode' = 'copy-on-write',
            'write.parquet.bloom-filter-enabled.column.claim_id' = 'true',
            'write.parquet.bloom-filter-fpp.column.claim_id' = '0.01'
        )
    """)


def merge_to_silver(spark: SparkSession, ingest_date: str):
    create_silver_table(spark)

    clean_path = f"s3a://bronze/clean_staging/rx_claims/ingest_date={ingest_date}/"
    staged_df = spark.read.parquet(clean_path)

    # Deduplicate batch by claim_id (latest updated_at wins) for strict idempotency
    dedup_window = Window.partitionBy("claim_id").orderBy(F.col("updated_at").desc())
    dedup_df = (
        staged_df.withColumn("rn", F.row_number().over(dedup_window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )
    dedup_df.createOrReplaceTempView("staged_rx_claims")

    spark.sql("""
        MERGE INTO lakehouse.silver.rx_claims AS t
        USING staged_rx_claims AS s
        ON t.claim_id = s.claim_id AND t.claim_date = s.claim_date
        WHEN MATCHED AND s.cdc_op = 'D' THEN DELETE
        WHEN MATCHED AND s.updated_at >= t.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED AND s.cdc_op != 'D' THEN INSERT *
    """)

    total_rows = spark.sql("SELECT COUNT(*) AS cnt FROM lakehouse.silver.rx_claims").collect()[0]["cnt"]
    print(f"[Stage 2 Complete] Total rows in lakehouse.silver.rx_claims: {total_rows}")

    print("--- Iceberg Snapshots ---")
    spark.sql("SELECT snapshot_id, operation, summary['added-records'] AS added_records FROM lakehouse.silver.rx_claims.snapshots").show(truncate=False)

    print("--- Iceberg Data Files ---")
    spark.sql("SELECT content, file_format, record_count, file_size_in_bytes FROM lakehouse.silver.rx_claims.files").show(truncate=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ingest_date", default="2026-11-28")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("SilverIcebergMerge").getOrCreate()
    merge_to_silver(spark, args.ingest_date)
    spark.stop()
