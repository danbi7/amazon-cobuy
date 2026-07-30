"""
Co-Purchasing Pattern Analysis using PySpark FP-Growth from reviews.csv
Optimized for large datasets (~6.5M reviews)
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.fpm import FPGrowth
import os
import shutil

# FP-Growth parameters
# Minimum support threshold (0.5%) - start higher to avoid memory issues
MIN_SUPPORT = 0.005
MIN_CONFIDENCE = 0.2   
TOP_N = 20               

# Spark configuration
SPARK_MEMORY = "8g"
SHUFFLE_PARTITIONS = 200
CSV_PATH = "reviews.csv"  # Path to your reviews CSV

SAMPLE_FRACTION = None

CUSTOMER_COL = "customer_id"
PRODUCT_COL = "asin"          


def save_to_single_csv(df, output_path, temp_dir):
    df.coalesce(1).write.csv(temp_dir, header=True, mode="overwrite")

    csv_file = [f for f in os.listdir(temp_dir) if f.endswith('.csv')][0]
    csv_path = os.path.join(temp_dir, csv_file)

    shutil.move(csv_path, output_path)

    shutil.rmtree(temp_dir)


def main():

    spark = SparkSession.builder \
        .appName("Co-Purchasing Pattern Analysis") \
        .master("local[*]") \
        .config("spark.driver.memory", SPARK_MEMORY) \
        .config("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.csv(CSV_PATH, header=True, inferSchema=True)

    if SAMPLE_FRACTION is not None:
        df = df.sample(withReplacement=False,
                       fraction=SAMPLE_FRACTION, seed=42)

    df.printSchema()


    total_rows = df.count()

    df_clean = df.filter(
        (F.col(CUSTOMER_COL).isNotNull()) &
        (F.col(PRODUCT_COL).isNotNull())
    )

    rows_after_filter = df_clean.count()

    transactions_df = df_clean.groupBy(CUSTOMER_COL) \
        .agg(F.collect_set(PRODUCT_COL).alias("items"))


    transactions_df = transactions_df.filter(F.size("items") > 1)

    total_transactions = transactions_df.count()


    try:
        transactions_df.cache()

        fpGrowth = FPGrowth(
            itemsCol="items", minSupport=MIN_SUPPORT, minConfidence=MIN_CONFIDENCE)
        model = fpGrowth.fit(transactions_df)

        frequent_itemsets = model.freqItemsets
        frequent_itemsets.cache()
        num_itemsets = frequent_itemsets.count()

        association_rules = model.associationRules
        association_rules.cache()
        num_rules = association_rules.count()

    except Exception as e:
        spark.stop()
        return

    freq_df = frequent_itemsets.orderBy(F.desc("freq")).limit(TOP_N).toPandas()
    for idx, row in freq_df.iterrows():
        items = row['items']
        freq = row['freq']
        support = freq / total_transactions


    rules_df = association_rules.orderBy(
        F.desc("confidence"), F.desc("lift")).limit(TOP_N).toPandas()
    for _, row in rules_df.iterrows():
        antecedent = ', '.join(row['antecedent'])
        consequent = ', '.join(row['consequent'])
        confidence = row['confidence']
        lift = row['lift']

    freq_output = frequent_itemsets.withColumn("items_str", F.concat_ws("|", "items")) \
        .select("items_str", "freq")
    save_to_single_csv(freq_output, "frequent_itemsets.csv", "temp_freq")

    if num_rules > 0:
        rules_output = association_rules.withColumn("antecedent_str", F.concat_ws("|", "antecedent")) \
            .withColumn("consequent_str", F.concat_ws("|", "consequent")) \
            .select("antecedent_str", "consequent_str", "confidence", "lift", "support")
        save_to_single_csv(rules_output, "association_rules.csv", "temp_rules")

    spark.stop()


if __name__ == "__main__":
    main()
