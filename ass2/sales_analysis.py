import sys
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("SalesAnalysis").master("local[2]").config("spark.sql.shuffle.partitions", 4).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

raw = spark.read.csv(str(Path(__file__).with_name("sales.csv")), header=True)
df = (raw.withColumn("QuantitySold", F.expr("try_cast(QuantitySold as int)"))
         .withColumn("UnitPrice", F.expr("try_cast(UnitPrice as decimal(12,2))"))
         .withColumn("TransactionDate", F.expr("try_cast(TransactionDate as date)")))

source_rows = raw.count()
print(f"== Schema and source sample ({source_rows} source transactions) ==")
df.printSchema()
df.show(truncate=False)

def missing(column):
    return F.col(column).isNull() | (F.trim(F.col(column).cast("string")) == "")

print("== Missing or unparseable counts ==")
df.select([F.count(F.when(missing(c), 1)).alias(c) for c in df.columns]).show()

invalid = (F.col("QuantitySold") <= 0) | (F.col("UnitPrice") <= 0)
for column in df.columns:
    invalid = invalid | missing(column)

print("== Rejected transactions ==")
df.filter(invalid).show(truncate=False)
clean = df.filter(~invalid)

sales = clean.withColumn("TotalAmount", F.col("QuantitySold") * F.col("UnitPrice"))
print("== Total per transaction ==")
sales.select("TransactionID", F.col("TotalAmount").alias("TotalBRL")).show(source_rows, truncate=False)

print("== Category revenue: DataFrame and RDD comparison ==")
category_revenue = sales.groupBy("Category").agg(F.sum("TotalAmount").alias("Revenue"))
dataframe_totals = {row.Category: row.Revenue for row in category_revenue.collect()}
rdd_totals = dict(
    sales.select("Category", "TotalAmount").rdd
    .map(lambda row: (row.Category, row.TotalAmount))
    .reduceByKey(lambda left, right: left + right)
    .collect()
)
if dataframe_totals != rdd_totals:
    raise RuntimeError("RDD and DataFrame category totals differ")
print(f"{'Category':<15}{'DataFrame (BRL)':>18}{'RDD (BRL)':>18}")
for category in sorted(dataframe_totals, key=lambda name: (-dataframe_totals[name], name)):
    print(f"{category:<15}{dataframe_totals[category]:>18,.2f}{rdd_totals[category]:>18,.2f}")
print("Both APIs returned the same category totals.")

print("== Top 5 products by units ==")
sales.groupBy("ProductName").agg(F.sum("QuantitySold").alias("UnitsSold")) \
     .orderBy(F.desc("UnitsSold"), "ProductName").limit(5).show(truncate=False)

print("== Location-wise revenue ==")
sales.groupBy("StoreLocation").agg(F.sum("TotalAmount").alias("Revenue")) \
     .orderBy(F.desc("Revenue"), "StoreLocation").show(source_rows, truncate=False)

# BRL-to-INR reference rate for the purchase date, 2018-01-02.
brl_to_inr = Decimal("19.3904")
high_value = sales.withColumn("TotalINR", F.round(F.col("TotalAmount") * F.lit(brl_to_inr), 2))
print("== Transactions above INR 10,000 ==")
(high_value.filter(F.col("TotalINR") > 10000)
           .select("TransactionID", "StoreLocation", F.col("TotalAmount").alias("TotalBRL"), "TotalINR")
           .orderBy(F.desc("TotalINR"), "TransactionID")
           .show(source_rows, truncate=False))

print("== Execution plan (lazy evaluation / Catalyst) ==")
plan_df = (sales.filter(F.col("StoreLocation") == "sao paulo - SP")
                .groupBy("Category")
                .agg(F.sum("TotalAmount").alias("Revenue")))
print("The query is defined. explain() displays its plans, and show() executes it.")
plan_df.explain(True)
plan_df.show(source_rows, truncate=False)

if "--keep-ui" in sys.argv:
    print(f"Spark UI at {spark.sparkContext.uiWebUrl}. Press Enter to exit.", flush=True)
    input()
spark.stop()
