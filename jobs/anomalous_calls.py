import os
import sys
import math
from pyspark.sql import SparkSession
from pyspark import SparkConf
from pyspark.rdd import RDD
from utils import load_cdr_csv, write_manifest


def main():
    if len(sys.argv) != 3:
        print("Usage: anomalous_calls.py <input_path> <run_id>", file=sys.stderr)
        sys.exit(1)

    input_path = sys.argv[1]
    run_id = sys.argv[2]

    output_base = "/output/anomalous_call_detection"
    output_path = os.path.join(output_base, run_id)

    spark = (
        SparkSession.builder.appName("anomalous_call_detection")
        .master("spark://spark-master:7077")
        .getOrCreate()
    )

    df = load_cdr_csv(spark, input_path)
    input_count = df.count()

    # Select needed columns and go to RDD
    rdd = df.select("caller_id", "timestamp", "duration_sec").rdd

    # key by caller_id
    keyed: RDD = rdd.map(
        lambda row: (row["caller_id"], (row["timestamp"], int(row["duration_sec"])))
    )

    num_partitions = 64

    import hashlib

    def partitioner(key):
        # Use a deterministic hash function to keep all records for the same
        # caller_id on the same partition and mitigate skew by distributing
        # across a fixed number of partitions.
        key_bytes = key.encode("utf-8")
        return int(hashlib.md5(key_bytes).hexdigest(), 16) % num_partitions

    partitioned = keyed.partitionBy(num_partitions, partitionFunc=partitioner)

    def detect_user_anomalies(items):
        # items: iterator of (caller_id, (timestamp, duration))
        # We expect all records for a caller_id to be co-located in the same
        # partition because of the custom partitioner.
        import itertools

        for caller_id, group in itertools.groupby(
            sorted(items, key=lambda x: x[0]), key=lambda x: x[0]
        ):
            records = [g[1] for g in group]
            durations = [d for (_, d) in records]
            n = len(durations)
            if n < 2:
                continue
            mean = sum(durations) / n
            var = sum((d - mean) ** 2 for d in durations) / n
            stddev = math.sqrt(var)
            if stddev == 0:
                continue
            for ts, dur in records:
                if abs(dur - mean) > 3 * stddev:
                    yield (
                        caller_id,
                        ts,
                        dur,
                        float(mean),
                        float(stddev),
                    )

    anomalies = partitioned.mapPartitions(detect_user_anomalies)

    # Convert back to DataFrame
    anomalies_df = spark.createDataFrame(
        anomalies,
        schema="caller_id string, call_timestamp string, duration_sec int, user_mean_duration double, user_stddev double",
    )

    anomalies_df.coalesce(1).write.mode("overwrite").option("header", True).csv(
        output_path
    )

    output_count = anomalies_df.count()

    write_manifest(
        job_name="anomalous_call_detection",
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
