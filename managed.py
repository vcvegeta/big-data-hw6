from pyspark.sql import SparkSession, functions as F
import os

spark = (
    SparkSession.builder
    .appName("Part_C_Managed_Table")
    .config("spark.sql.warehouse.dir",
            os.path.expanduser("~/Desktop/big_data/HW6/spark-warehouse"))
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark UI:", spark.sparkContext.uiWebUrl)

spark.sql("CREATE DATABASE IF NOT EXISTS hw6_demo")
spark.sql("USE hw6_demo")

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
# 1) Create MANAGED table
# ---------------------------------------------------------------
spark.sql("DROP TABLE IF EXISTS managed_orders")
df.write.mode("overwrite").saveAsTable("managed_orders")


print("\n[Part C] === DESCRIBE EXTENDED managed_orders ===")
spark.sql("DESCRIBE EXTENDED managed_orders").show(truncate=False)
spark.sql("SELECT COUNT(*) AS n FROM managed_orders").show()

managed_loc = table_location("managed_orders")
print(f"[Part C] Managed table location : {managed_loc}")
print(f"[Part C] Path exists before DROP: {os.path.exists(managed_loc.replace('file:', ''))}")

# ---------------------------------------------------------------
# 2) DROP managed table and check if data is gone
# ---------------------------------------------------------------
spark.sql("DROP TABLE managed_orders")
clean_loc = managed_loc.replace("file:", "")
still_exists = os.path.exists(clean_loc)
print(f"\n[Part C] After DROP managed_orders:")
print(f"         Path still exists? {still_exists}")
print("         => Expected FALSE  (Spark deletes managed data on DROP)")

input("\n[Part C - managed.py] Press ENTER to stop Spark...\n")
spark.stop()