import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count as _count, hour, to_timestamp
from utils import load_cdr_csv, write_manifest


def main():
    if len(sys.argv) != 3:
        print("Usage: tower_heatmap.py <input_path> <run_id>", file=sys.stderr)
        sys.exit(1)

    input_path = sys.argv[1]
    run_id = sys.argv[2]

    output_base = "/output/tower_utilization_heatmap"
    output_path = os.path.join(output_base, run_id)

    spark = (
        SparkSession.builder.appName("tower_utilization_heatmap")
        .master("spark://spark-master:7077")
        .getOrCreate()
    )

    df = load_cdr_csv(spark, input_path)
    input_count = df.count()

    df_ts = df.withColumn("ts", to_timestamp(col("timestamp"))).withColumn(
        "hour_of_day", hour(col("ts"))
    )

    heatmap_df = (
        df_ts.groupBy("tower_id", "hour_of_day")
        .agg(_count("*").alias("call_count"))
    )

    heatmap_df.coalesce(1).write.mode("overwrite").option("header", True).csv(output_path)

    output_count = heatmap_df.count()

    write_manifest(
        job_name="tower_utilization_heatmap",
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
