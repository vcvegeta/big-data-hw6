from pyspark.sql import SparkSession, functions as F
import time
import shutil
import os

spark = (
    SparkSession.builder
    .appName("CSV_vs_Parquet_Demo")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
print("Spark UI:", spark.sparkContext.uiWebUrl)

# Base path on your local macOS system (no Hadoop/HDFS required)
base_path = os.path.expanduser("~/Desktop/big_data/HW6/output")
csv_path  = os.path.join(base_path, "csv")
parq_path = os.path.join(base_path, "parquet")

# Clean previous output
if os.path.exists(base_path):
    shutil.rmtree(base_path)

# Dataset size set to 2,000,000 
N = 2_000_000

df = (
    spark.range(N)
    .withColumn("group_id", (F.col("id") % 1000).cast("int"))
    .withColumn("value",    (F.rand(seed=42) * 1000).cast("double"))
)

# --- CSV WRITE ---
t0 = time.perf_counter()
df.write.mode("overwrite").option("header", True).csv(csv_path)
t1 = time.perf_counter()
csv_write = t1 - t0
print(f"[Part A] CSV   write time : {csv_write:.2f}s")

# --- PARQUET WRITE ---
t0 = time.perf_counter()
df.write.mode("overwrite").parquet(parq_path)
t1 = time.perf_counter()
parq_write = t1 - t0
print(f"[Part A] Parquet write time: {parq_write:.2f}s")

# --- CSV READ ---
t0 = time.perf_counter()
spark.read.option("header", True).csv(csv_path).count()
t1 = time.perf_counter()
csv_read = t1 - t0
print(f"[Part A] CSV   read  time : {csv_read:.2f}s")

# --- PARQUET READ ---
t0 = time.perf_counter()
spark.read.parquet(parq_path).count()
t1 = time.perf_counter()
parq_read = t1 - t0
print(f"[Part A] Parquet read  time: {parq_read:.2f}s")

# Summary comparison
print("\n===== Part A Summary =====")
print(f"  CSV   write: {csv_write:.2f}s  |  Parquet write: {parq_write:.2f}s")
print(f"  CSV   read : {csv_read:.2f}s  |  Parquet read : {parq_read:.2f}s")
if parq_write < csv_write:
    print("  => Parquet writes FASTER than CSV")
else:
    print("  => CSV writes FASTER than Parquet")
if parq_read < csv_read:
    print("  => Parquet reads FASTER than CSV")
else:
    print("  => CSV reads FASTER than Parquet")

# *** OPEN SPARK UI  ***
input("\n[Part A] Press ENTER to stop Spark...\n")

spark.stop()