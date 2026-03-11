from pyspark.sql import SparkSession, functions as F
import time
import shutil
import os

spark = (
    SparkSession.builder
    .appName("Partition_Pruning_Demo")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
print("Spark UI:", spark.sparkContext.uiWebUrl)

# Local macOS base path
base_path = os.path.expanduser("~/Desktop/big_data/HW6/output")
part_path  = os.path.join(base_path, "events_partitioned")

# Clean previous output
if os.path.exists(part_path):
    shutil.rmtree(part_path)

# Date spread changed from 30 days to 90 days 
events = (
    spark.range(2_000_000)
    .withColumn("ts", F.date_sub(F.current_date(), (F.col("id") % 90).cast("int")))
    .withColumn("year",  F.year("ts"))
    .withColumn("month", F.month("ts"))
    .withColumn("day",   F.dayofmonth("ts"))
    .withColumn(
        "event_type",
        F.when((F.col("id") % 3) == 0, "click")
         .when((F.col("id") % 3) == 1, "view")
         .otherwise("purchase")
    )
)

# Write partitioned parquet (partitioned by year/month/day)
events.write.mode("overwrite").partitionBy("year", "month", "day").parquet(part_path)

# Pick a target day from the data
sample = events.select("year", "month", "day").limit(1).collect()[0]
y, m, d = int(sample["year"]), int(sample["month"]), int(sample["day"])
target_date_str = f"{y:04d}-{m:02d}-{d:02d}"
print(f"\n[Part B] Target partition => year={y}, month={m}, day={d}  ({target_date_str})")

df_part = spark.read.parquet(part_path)

# ---------------------------------------------------------------
# 1) WITH PRUNING – filter directly on partition columns
#    Spark skips directories that don't match; look for
#    "PartitionFilters" in the explain plan.
# ---------------------------------------------------------------
with_pruning = df_part.where(
    (F.col("year") == y) & (F.col("month") == m) & (F.col("day") == d)
)

print("\n[Part B] === EXPLAIN PLAN : WITH PRUNING ===")
with_pruning.explain(True)

t0   = time.perf_counter()
cnt1 = with_pruning.count()
t1   = time.perf_counter()
time_pruning = t1 - t0
print(f"[Part B] WITH    PRUNING => count={cnt1:,}, time={time_pruning:.2f}s")

# ---------------------------------------------------------------
# 2) WITHOUT PRUNING – wrap ts in date_format() so Spark cannot
#    skip directories; forces a full scan of all partitions.
# ---------------------------------------------------------------
without_pruning = df_part.where(
    F.date_format(F.col("ts"), "yyyy-MM-dd") == target_date_str
)


print("\n[Part B] === EXPLAIN PLAN : WITHOUT PRUNING ===")
without_pruning.explain(True)

t0   = time.perf_counter()
cnt2 = without_pruning.count()
t1   = time.perf_counter()
time_no_pruning = t1 - t0
print(f"[Part B] WITHOUT PRUNING => count={cnt2:,}, time={time_no_pruning:.2f}s")

# Summary
print("\n===== Part B Summary =====")
print(f"  With    pruning : {time_pruning:.2f}s")
print(f"  Without pruning : {time_no_pruning:.2f}s")
speedup = time_no_pruning / time_pruning if time_pruning > 0 else float("inf")
print(f"  Speedup factor  : {speedup:.1f}x")


input("\n[Part B] Press ENTER to stop Spark...\n")

spark.stop()