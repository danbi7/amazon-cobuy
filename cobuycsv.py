"""
Co-Purchasing Pattern Analysis using PySpark FP-Growth, 
reading directly from a reviews CSV (bypasses Neo4j entirely).

Use this when you want to mine co-purchase patterns straight from the raw review data 
and don't need the Neo4j graph for anything else. 
If you've already ingested into Neo4j, src/cobuy.py is the equivalent entry point
that reads transactions from there instead.

Optimized for large datasets (~6.5M reviews): grouped aggregation 
instead of collecting rows into Python.
"""

import os
import shutil
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.fpm import FPGrowth

# FP-Growth parameters
MIN_SUPPORT = float(os.getenv("MIN_SUPPORT", "0.005"))
MIN_CONFIDENCE = float(os.getenv("MIN_CONFIDENCE", "0.2"))
TOP_N = int(os.getenv("TOP_N", "20"))

# Spark configuration
SPARK_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "8g")
SHUFFLE_PARTITIONS = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "200"))
CSV_PATH = os.getenv("REVIEWS_CSV", "reviews.csv")

# Set to a float in (0, 1] via SAMPLE_FRACTION env var to subsample while testing
_sample_env = os.getenv("SAMPLE_FRACTION")
SAMPLE_FRACTION = float(_sample_env) if _sample_env else None

CUSTOMER_COL = "customer_id"
PRODUCT_COL = "asin"

ITEMSETS_OUT = os.getenv("ITEMSETS_CSV", "frequent_itemsets.csv")
RULES_OUT = os.getenv("RULES_CSV", "association_rules.csv")


def save_to_single_csv(df, output_path, temp_dir):
    df.coalesce(1).write.csv(temp_dir, header=True, mode="overwrite")

    csv_file = [f for f in os.listdir(temp_dir) if f.endswith('.csv')][0]
    csv_path = os.path.join(temp_dir, csv_file)

    shutil.move(csv_path, output_path)
    shutil.rmtree(temp_dir)


def main():
    if not os.path.exists(CSV_PATH):
        print(f"ERROR: reviews CSV not found at '{CSV_PATH}'. "
              f"Set REVIEWS_CSV env var if it lives elsewhere.")
        sys.exit(1)

    spark = SparkSession.builder \
        .appName("Co-Purchasing Pattern Analysis") \
        .master("local[*]") \
        .config("spark.driver.memory", SPARK_MEMORY) \
        .config("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.csv(CSV_PATH, header=True, inferSchema=True)

    if SAMPLE_FRACTION is not None:
        df = df.sample(withReplacement=False, fraction=SAMPLE_FRACTION, seed=42)

    df.printSchema()

    total_rows = df.count()
    print(f"Loaded {total_rows:,} rows from {CSV_PATH}")

    df_clean = df.filter(
        (F.col(CUSTOMER_COL).isNotNull()) &
        (F.col(PRODUCT_COL).isNotNull())
    )
    rows_after_filter = df_clean.count()
    print(f"{rows_after_filter:,} rows remain after dropping null customer/asin")

    transactions_df = df_clean.groupBy(CUSTOMER_COL) \
        .agg(F.collect_set(PRODUCT_COL).alias("items")) \
        .filter(F.size("items") > 1)

    total_transactions = transactions_df.count()
    print(f"{total_transactions:,} customers have 2+ distinct products (transactions)")

    if total_transactions == 0:
        print("ERROR: no multi-item transactions found; nothing to mine.")
        spark.stop()
        sys.exit(1)

    transactions_df.cache()

    try:
        fp_growth = FPGrowth(
            itemsCol="items", minSupport=MIN_SUPPORT, minConfidence=MIN_CONFIDENCE)
        model = fp_growth.fit(transactions_df)

        frequent_itemsets = model.freqItemsets
        frequent_itemsets.cache()
        num_itemsets = frequent_itemsets.count()

        association_rules = model.associationRules
        association_rules.cache()
        num_rules = association_rules.count()
    except Exception as e:
        print(f"ERROR: FP-Growth failed (try raising MIN_SUPPORT): {e}")
        spark.stop()
        sys.exit(1)

    print(f"Found {num_itemsets:,} frequent itemsets and {num_rules:,} association rules "
          f"(minSupport={MIN_SUPPORT}, minConfidence={MIN_CONFIDENCE})")

    print(f"\nTop {min(TOP_N, num_itemsets)} itemsets by frequency:")
    top_itemsets = frequent_itemsets.orderBy(F.desc("freq")).limit(TOP_N).toPandas()
    for _, row in top_itemsets.iterrows():
        support = row['freq'] / total_transactions
        print(f"  {row['items']}  freq={row['freq']}  support={support:.4f}")

    if num_rules > 0:
        print(f"\nTop {min(TOP_N, num_rules)} rules by confidence:")
        top_rules = association_rules.orderBy(
            F.desc("confidence"), F.desc("lift")).limit(TOP_N).toPandas()
        for _, row in top_rules.iterrows():
            print(f"  {row['antecedent']} -> {row['consequent']}  "
                  f"confidence={row['confidence']:.3f}  lift={row['lift']:.3f}")

    # Spark's CSV writer can't serialize array<string> columns directly, 
    # so we pipe-join them into plain strings. Column names here ("items", "antecedent", "consequent") 
    # intentionally match what app.py's load_itemsets_csv / load_rules_csv expect.
    freq_output = frequent_itemsets.withColumn("items", F.concat_ws("|", "items")) \
        .select("items", "freq")
    save_to_single_csv(freq_output, ITEMSETS_OUT, "temp_freq")
    print(f"\nWrote itemsets -> {ITEMSETS_OUT}")

    if num_rules > 0:
        rules_output = association_rules \
            .withColumn("antecedent", F.concat_ws("|", "antecedent")) \
            .withColumn("consequent", F.concat_ws("|", "consequent")) \
            .select("antecedent", "consequent", "confidence", "lift", "support")
        save_to_single_csv(rules_output, RULES_OUT, "temp_rules")
        print(f"Wrote rules -> {RULES_OUT}")
    else:
        print(f"No rules met minConfidence={MIN_CONFIDENCE}; {RULES_OUT} was not written.")

    spark.stop()


if __name__ == "__main__":
    main()
