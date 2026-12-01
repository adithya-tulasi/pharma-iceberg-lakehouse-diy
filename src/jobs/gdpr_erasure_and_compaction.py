import argparse
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F


def run_gdpr_and_maintenance(spark: SparkSession, target_token: str):
    # 1. Crypto-shred patient token from Vault
    vault_path = "s3a://vault/patient_token_vault/"
    vault_df = spark.read.parquet(vault_path)
    shredded_df = vault_df.filter(F.col("patient_token") != target_token).cache()
    shredded_df.count()
    shredded_df.write.mode("overwrite").parquet(vault_path)
    shredded_df.unpersist()

    # 2. MoR Delete on Silver Iceberg table (writes lightweight Position Delete files)
    spark.sql(f"DELETE FROM lakehouse.silver.rx_claims WHERE patient_token = '{target_token}'")

    # 3. Z-Order Compaction (rewrites data files with >= 1 delete file into Z-Ordered Parquet)
    spark.sql("""
        CALL lakehouse.system.rewrite_data_files(
            table => 'silver.rx_claims',
            strategy => 'sort',
            sort_order => 'zorder(drug_ndc, country)',
            options => map(
                'min-input-files', '1',
                'delete-file-threshold', '1'
            )
        )
    """)

    # 4. Compact / unlink empty Position Delete files
    spark.sql("""
        CALL lakehouse.system.rewrite_position_delete_files(
            table => 'silver.rx_claims',
            options => map('rewrite-all', 'true')
        )
    """)

    # 5. Snapshot Expiration (purge old snapshots & unreferenced files)
    expire_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    spark.sql(f"""
        CALL lakehouse.system.expire_snapshots(
            table => 'silver.rx_claims',
            older_than => TIMESTAMP '{expire_ts}',
            retain_last => 1
        )
    """)

    print(f"[Stage 3 Complete] Crypto-shredded {target_token}, Z-Order compacted, and expired snapshots before {expire_ts} UTC.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--patient_token", default="tok_1001")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("GDPRErasureAndCompaction").getOrCreate()
    run_gdpr_and_maintenance(spark, args.patient_token)
    spark.stop()
