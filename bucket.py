from pyspark.sql import SparkSession, functions as F
import time
import os

spark = (
    SparkSession.builder
    .appName("Part_D_Bucketing_Demo")
    .config("spark.sql.warehouse.dir",
            os.path.expanduser("~/Desktop/big_data/HW6/spark-warehouse"))
    # Required so Spark respects bucket metadata at read time
    .config("spark.sql.sources.bucketing.enabled", "true")
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark UI:", spark.sparkContext.uiWebUrl)

spark.sql("CREATE DATABASE IF NOT EXISTS hw6_demo")
spark.sql("USE hw6_demo")

# Drop old tables to start fresh
for tbl in ["users_unbucketed", "users_bucketed",
            "facts_unbucketed",  "facts_bucketed"]:
    spark.sql(f"DROP TABLE IF EXISTS {tbl}")

# ---------------------------------------------------------------
# Build datasets
# ---------------------------------------------------------------
users = (
    spark.range(200_000)
    .withColumnRenamed("id", "user_id")
    .withColumn("country",
        F.expr("""
            CASE WHEN user_id % 5 = 0 THEN 'US'
                 WHEN user_id % 5 = 1 THEN 'CA'
                 WHEN user_id % 5 = 2 THEN 'KR'
                 WHEN user_id % 5 = 3 THEN 'FR'
                 ELSE 'BR' END
        """)
    )
)

facts = (
    spark.range(3_000_000)
    .withColumn("user_id", (F.col("id") % 200_000).cast("long"))
    .withColumn("metric",  (F.rand(seed=7) * 100).cast("double"))
    .drop("id")
)

# ---------------------------------------------------------------
# Write UNBUCKETED tables
# ---------------------------------------------------------------
users.write.mode("overwrite").saveAsTable("users_unbucketed")
facts.write.mode("overwrite").saveAsTable("facts_unbucketed")

# ---------------------------------------------------------------
# Write BUCKETED tables  (8 buckets as required )
# ---------------------------------------------------------------
BUCKETS = 8

(
    users.write.mode("overwrite")
         .bucketBy(BUCKETS, "user_id").sortBy("user_id")
         .saveAsTable("users_bucketed")
)
(
    facts.write.mode("overwrite")
         .bucketBy(BUCKETS, "user_id").sortBy("user_id")
         .saveAsTable("facts_bucketed")
)

# ---------------------------------------------------------------
# Query helper
# ---------------------------------------------------------------
def time_sql(query: str) -> float:
    t0 = time.perf_counter()
    spark.sql(query).count()
    return time.perf_counter() - t0

# ---------------------------------------------------------------
# Queries – filter f.metric > 50 added as required 
# ---------------------------------------------------------------
q_unbucketed = """
    SELECT u.country, COUNT(*) AS n
    FROM   facts_unbucketed f
    JOIN   users_unbucketed u ON f.user_id = u.user_id
    WHERE  f.metric > 50
    GROUP  BY u.country
"""

q_bucketed = """
    SELECT u.country, COUNT(*) AS n
    FROM   facts_bucketed f
    JOIN   users_bucketed u ON f.user_id = u.user_id
    WHERE  f.metric > 50
    GROUP  BY u.country
"""

# ---------------------------------------------------------------
# Measure execution times
# ---------------------------------------------------------------
t_unbucketed = time_sql(q_unbucketed)
t_bucketed   = time_sql(q_bucketed)

print(f"\n[Part D] JOIN+GROUP BY time (unbucketed): {t_unbucketed:.2f}s")
print(f"[Part D] JOIN+GROUP BY time (bucketed):   {t_bucketed:.2f}s")

# ---------------------------------------------------------------
# Print query plans so you can compare Exchange nodes
# ---------------------------------------------------------------


print("\n[Part D] === EXPLAIN PLAN : UNBUCKETED JOIN ===")
spark.sql(q_unbucketed).explain(True)


print("\n[Part D] === EXPLAIN PLAN : BUCKETED JOIN ===")
spark.sql(q_bucketed).explain(True)

# Summary
print("\n===== Part D Summary =====")
print(f"  Unbucketed : {t_unbucketed:.2f}s")
print(f"  Bucketed   : {t_bucketed:.2f}s")
if t_bucketed < t_unbucketed:
    print("  => Bucketed join is FASTER (less shuffle / no Exchange before join)")
else:
    print("  => Times similar on local mode; check explain plans for Exchange nodes")


input("\n[Part D] Press ENTER to stop Spark...\n")

spark.stop()