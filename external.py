from pyspark.sql import SparkSession, functions as F
import os
import shutil

spark = (
    SparkSession.builder
    .appName("Part_C_External_Table")
    .config("spark.sql.warehouse.dir",
            os.path.expanduser("~/Desktop/big_data/HW6/spark-warehouse"))
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark UI:", spark.sparkContext.uiWebUrl)

spark.sql("CREATE DATABASE IF NOT EXISTS hw6_demo")
spark.sql("USE hw6_demo")

# External data lives at a path YOU control (not inside spark-warehouse)
external_path = os.path.expanduser("~/Desktop/big_data/HW6/output/external_orders_parquet")

# Helper – pull the Location field from DESCRIBE EXTENDED
def table_location(table_name: str) -> str:
    rows = spark.sql(f"DESCRIBE EXTENDED {table_name}").collect()
    for r in rows:
        if r.col_name and r.col_name.strip().lower() == "location":
            return r.data_type
    return "(location not found)"

# Sample dataset
df = (
    spark.range(500_000)
    .withColumnRenamed("id", "order_id")
    .withColumn("user_id", (F.col("order_id") % 50_000).cast("int"))
    .withColumn("amount",  (F.rand(seed=1) * 500).cast("double"))
)

# ---------------------------------------------------------------
# 1) Write data to the external location, then register as EXTERNAL
# ---------------------------------------------------------------
if os.path.exists(external_path):
    shutil.rmtree(external_path)

df.write.mode("overwrite").parquet(external_path)

spark.sql("DROP TABLE IF EXISTS external_orders")
spark.sql(f"""
    CREATE TABLE external_orders (
        order_id BIGINT,
        user_id  INT,
        amount   DOUBLE
    )
    USING PARQUET
    LOCATION '{external_path}'
""")


print("\n[Part C] === DESCRIBE EXTENDED external_orders ===")
spark.sql("DESCRIBE EXTENDED external_orders").show(truncate=False)
spark.sql("SELECT COUNT(*) AS n FROM external_orders").show()

print(f"[Part C] External table location : {external_path}")
print(f"[Part C] Path exists before DROP : {os.path.exists(external_path)}")

# ---------------------------------------------------------------
# 2) DROP external table and check if data survives
# ---------------------------------------------------------------
spark.sql("DROP TABLE external_orders")
still_exists = os.path.exists(external_path)
print(f"\n[Part C] After DROP external_orders:")
print(f"         Path still exists? {still_exists}")
print("         => Expected TRUE  (DROP only removes metadata, data is safe)")

input("\n[Part C - external.py] Press ENTER to stop Spark...\n")
spark.stop()