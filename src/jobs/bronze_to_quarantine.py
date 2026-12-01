import argparse
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType


def process_bronze(spark: SparkSession, ingest_date: str):
    # Read patient_age as STRING first so Spark never silently drops malformed strings
    raw_schema = StructType(
        [
            StructField("claim_id", StringType(), True),
            StructField("patient_token", StringType(), True),
            StructField("country", StringType(), True),
            StructField("prescriber_npi", StringType(), True),
            StructField("drug_ndc", StringType(), True),
            StructField("drug_name", StringType(), True),
            StructField("therapy_area", StringType(), True),
            StructField("patient_age", StringType(), True),
            StructField("claim_date", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("cdc_op", StringType(), True),
            StructField("updated_at", StringType(), True),
        ]
    )

    input_path = f"s3a://bronze/rx_claims/ingest_date={ingest_date}/"
    raw_df = spark.read.schema(raw_schema).json(input_path)

    # Safe cast via try_cast (avoids ANSI cast failures while flagging bad vendor payloads)
    validated_df = (
        raw_df.withColumn("patient_age_clean", F.expr("try_cast(patient_age as int)"))
        .withColumn("claim_date_clean", F.to_date("claim_date"))
        .withColumn("updated_at_ts", F.to_timestamp("updated_at"))
        .withColumn(
            "quarantine_reason",
            F.when(
                F.col("patient_age").isNotNull() & F.col("patient_age_clean").isNull(),
                F.lit("INVALID_PATIENT_AGE_TYPE"),
            )
            .when(F.col("amount").isNull() | (F.col("amount") <= 0), F.lit("NON_POSITIVE_CLAIM_AMOUNT"))
            .otherwise(F.lit(None)),
        )
    )

    # Split clean vs. quarantined records
    quarantine_df = validated_df.filter(F.col("quarantine_reason").isNotNull())
    clean_df = (
        validated_df.filter(F.col("quarantine_reason").isNull())
        .drop("patient_age", "claim_date", "updated_at", "quarantine_reason")
        .withColumnRenamed("patient_age_clean", "patient_age")
        .withColumnRenamed("claim_date_clean", "claim_date")
        .withColumnRenamed("updated_at_ts", "updated_at")
    )

    quarantine_path = f"s3a://bronze/quarantine/rx_claims/ingest_date={ingest_date}/"
    clean_path = f"s3a://bronze/clean_staging/rx_claims/ingest_date={ingest_date}/"

    quarantine_df.write.mode("overwrite").parquet(quarantine_path)
    clean_df.write.mode("overwrite").parquet(clean_path)

    print(f"[Stage 1 Summary for {ingest_date}]")
    print(f"  Total Raw Rows    : {raw_df.count()}")
    print(f"  Clean Staged Rows : {clean_df.count()} -> {clean_path}")
    print(f"  Quarantined Rows  : {quarantine_df.count()} -> {quarantine_path}")
    quarantine_df.select("claim_id", "patient_age", "amount", "quarantine_reason").show(truncate=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ingest_date", default="2026-11-28")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("BronzeSchemaDriftQuarantine").getOrCreate()
    process_bronze(spark, args.ingest_date)
    spark.stop()
