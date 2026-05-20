import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as _sum
from utils import load_cdr_csv, write_manifest


def main():
    if len(sys.argv) != 3:
        print("Usage: revenue_recon.py <input_path> <run_id>", file=sys.stderr)
        sys.exit(1)

    input_path = sys.argv[1]
    run_id = sys.argv[2]

    output_base = "/output/revenue_reconciliation"
    output_path = os.path.join(output_base, run_id)

    spark = (
        SparkSession.builder.appName("revenue_reconciliation")
        .master("spark://spark-master:7077")
        .getOrCreate()
    )

    df = load_cdr_csv(spark, input_path)
    input_count = df.count()

    total_df = df.agg(_sum("charge_amount").alias("total_revenue"))
    total_value = total_df.collect()[0]["total_revenue"]

    # Save as single value file
    spark.createDataFrame(
        [(float(total_value),)], schema="total_revenue double"
    ).coalesce(1).write.mode("overwrite").option("header", True).csv(output_path)

    output_count = 1

    write_manifest(
        job_name="revenue_reconciliation",
        run_id=run_id,
        input_path=input_path,
        output_path=output_path,
        input_record_count=input_count,
        output_record_count=output_count,
        status="SUCCESS",
    )

    spark.stop()


if __name__ == "__main__":
    main()
