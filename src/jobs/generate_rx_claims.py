import argparse
import json
import random
from datetime import datetime, timedelta
from pyspark.sql import SparkSession


def generate_batch(spark: SparkSession, ingest_date: str, num_records: int = 100):
    random.seed(42)

    drugs = [
        ("00004-0800-09", "Herceptin", "Oncology"),
        ("50242-0040-62", "Avastin", "Oncology"),
        ("50242-0150-01", "Ocrevus", "Neurology"),
        ("50242-0060-01", "Actemra", "Immunology"),
    ]
    states = ["DE", "FR", "US", "CH", "UK"]

    # Create a small deterministic patient cohort + Token Vault mapping (PII isolated!)
    patients = [
        {
            "patient_token": f"tok_{1000 + i}",
            "full_name": f"Patient_{1000 + i}",
            "email": f"patient_{1000 + i}@example.eu",
            "country": states[i % len(states)],
        }
        for i in range(1, 21)
    ]

    vault_df = spark.createDataFrame(patients)
    vault_df.write.mode("overwrite").parquet("s3a://vault/patient_token_vault/")
    print(f"[Vault] Wrote {len(patients)} pseudonymized patient mappings to s3a://vault/patient_token_vault/")

    claims = []
    base_dt = datetime.strptime(ingest_date, "%Y-%m-%d")

    for idx in range(1, num_records + 1):
        patient = random.choice(patients)
        ndc, drug_name, therapy_area = random.choice(drugs)

        # Inject intentional vendor schema drift (~10% dirty ages, ~5% negative amounts)
        if idx % 10 == 0:
            patient_age = random.choice(["pending", "N/A", "unknown"])
        else:
            patient_age = random.randint(24, 82)

        amount = -45.00 if idx % 20 == 0 else round(random.uniform(120.0, 4800.0), 2)
        updated_ts = (base_dt + timedelta(minutes=idx)).strftime("%Y-%m-%d %H:%M:%S")

        claims.append(
            json.dumps(
                {
                    "claim_id": f"CLM-{ingest_date.replace('-', '')}-{idx:05d}",
                    "patient_token": patient["patient_token"],
                    "country": patient["country"],
                    "prescriber_npi": f"NPI{random.randint(100000, 999999)}",
                    "drug_ndc": ndc,
                    "drug_name": drug_name,
                    "therapy_area": therapy_area,
                    "patient_age": patient_age,  # Mixed int and string!
                    "claim_date": ingest_date,
                    "amount": amount,
                    "cdc_op": "U" if idx % 15 == 0 else "I",
                    "updated_at": updated_ts,
                }
            )
        )

    raw_rdd = spark.sparkContext.parallelize(claims, 2)
    output_path = f"s3a://bronze/rx_claims/ingest_date={ingest_date}/"
    raw_rdd.saveAsTextFile(output_path)
    print(f"[Bronze] Generated {len(claims)} raw JSON Rx claims at {output_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ingest_date", default="2026-11-28")
    parser.add_argument("--num_records", type=int, default=100)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("GeneratePharmaRxClaims").getOrCreate()
    generate_batch(spark, args.ingest_date, args.num_records)
    spark.stop()
