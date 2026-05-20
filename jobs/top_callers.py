import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, desc
from utils import load_cdr_csv, write_manifest


def main():
    if len(sys.argv) != 3:
        print("Usage: top_callers.py <input_path> <run_id>", file=sys.stderr)
        sys.exit(1)

    input_path = sys.argv[1]
    run_id = sys.argv[2]

    output_base = "/output/top_callers_by_spend"
    output_path = os.path.join(output_base, run_id)

    spark = (
        SparkSession.builder.appName("top_callers_by_spend")
        .master("spark://spark-master:7077")
        .getOrCreate()
    )

    df = load_cdr_csv(spark, input_path)
    input_count = df.count()

    agg_df = (
        df.groupBy("caller_id")
        .agg(_sum("charge_amount").alias("total_spend"))
        .orderBy(desc("total_spend"))
        .limit(100)
    )

    # Ensure sorted output
    agg_df = agg_df.orderBy(desc("total_spend"))

    # Write as CSV with header
    agg_df.coalesce(1).write.mode("overwrite").option("header", True).csv(output_path)

    output_count = agg_df.count()

    # Write manifest
    write_manifest(
        job_name="top_callers_by_spend",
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
