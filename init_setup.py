# It initialises the Spark session and creates the shared database.
# =====================================================================

from pyspark.sql import SparkSession, functions as F
import os

spark = (
    SparkSession.builder
    .appName("HW6_Init_Setup")
    .config("spark.sql.warehouse.dir",
            os.path.expanduser("~/Desktop/big_data/HW6/spark-warehouse"))
    .enableHiveSupport()
    .getOrCreate()
)

print("Spark UI:", spark.sparkContext.uiWebUrl)
spark.sparkContext.setLogLevel("WARN")

# Shared database used by Part C and Part D
spark.sql("CREATE DATABASE IF NOT EXISTS hw6_demo")
spark.sql("USE hw6_demo")

# Local base path (no HDFS required – works on macOS)
base_path = os.path.expanduser("~/Desktop/big_data/HW6/output")
print(f"Base output path: {base_path}")
print("Init setup complete. You can now run Part A–D scripts.")