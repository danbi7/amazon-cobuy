"""
Co-purchase pattern mining (Neo4j -> Spark FP-Growth -> CSV)
Pulls each customer's set of reviewed products out of Neo4j
Treats each customer as a transaction and runs FP-Growth over those transactions to find:
  - frequent_itemsets.csv   groups of products often reviewed together
  - association_rules.csv   "customers who reviewed X also reviewed Y"
                            rules, with confidence/lift
"""

import os
from typing import List

from pyspark.sql import SparkSession
from pyspark.ml.fpm import FPGrowth
from neo4j import GraphDatabase

NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "neo4jpassword")

MIN_SUPPORT = float(os.getenv("MIN_SUPPORT", "0.01"))
MIN_CONFIDENCE = float(os.getenv("MIN_CONFIDENCE", "0.2"))

ITEMSETS_OUT = os.getenv("ITEMSETS_CSV", "frequent_itemsets.csv")
RULES_OUT = os.getenv("RULES_CSV", "association_rules.csv")


FETCH_BATCH_SIZE = int(os.getenv("FETCH_BATCH_SIZE", "5000"))


def fetch_customer_transactions_from_neo4j(uri: str, user: str, password: str) -> List[List[str]]:
    driver = GraphDatabase.driver(uri, auth=(user, password))
    try:
        driver.verify_connectivity()
    except Exception as e:
        driver.close()
        print(f"Error: {e}")

    transactions = []

    try:
        with driver.session() as session:
            skip = 0
            while True:
                id_batch = [
                    r["customer_id"] for r in session.run(
                        """
                        MATCH (c:Customer)
                        RETURN c.customer_id AS customer_id
                        ORDER BY customer_id
                        SKIP $skip LIMIT $limit
                        """,
                        skip=skip, limit=FETCH_BATCH_SIZE,
                    )
                ]

                if not id_batch:
                    break

                result = session.run(
                    """
                    MATCH (c:Customer)-[:WROTE_REVIEW]->(p:Product)
                    WHERE c.customer_id IN $ids
                    WITH c.customer_id AS customer, collect(DISTINCT p.asin) AS products
                    WHERE size(products) > 1
                    RETURN products
                    """,
                    ids=id_batch,
                )
                transactions.extend(record["products"] for record in result)

                skip += FETCH_BATCH_SIZE
                print(f"  scanned {skip:,} customers, {len(transactions):,} multi-item transactions so far...")
    finally:
        driver.close()

    return transactions


def run_fpgrowth_analysis(transactions: List[List[str]],
                          min_support: float = MIN_SUPPORT,
                          min_confidence: float = MIN_CONFIDENCE):

    spark = SparkSession.builder \
        .appName("Co-Purchasing Pattern Analysis") \
        .master("local[*]") \
        .config("spark.driver.memory", "4g") \
        .config("spark.sql.shuffle.partitions", "10") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    df = spark.createDataFrame(
        [(i, trans) for i, trans in enumerate(transactions)],
        ["id", "items"]
    )

    fpGrowth = FPGrowth(
        itemsCol="items",
        minSupport=min_support,
        minConfidence=min_confidence,
    )

    model = fpGrowth.fit(df)

    return spark, model, model.freqItemsets, model.associationRules



def save_results_to_csv(frequent_itemsets, association_rules):
    freq_df = frequent_itemsets.toPandas()
    freq_df = freq_df[freq_df['items'].apply(len) >= 2]
    freq_df.to_csv(ITEMSETS_OUT, index=False)
    print(f"Wrote {len(freq_df)} itemsets -> {ITEMSETS_OUT}")

    rules_df = association_rules.toPandas()
    if not rules_df.empty:
        rules_df.to_csv(RULES_OUT, index=False)
        print(f"Wrote {len(rules_df)} rules -> {RULES_OUT}")
    else:
        print("No association rules met the min-confidence threshold; "
              f"{RULES_OUT} was not written.")


def main():
    print("Fetching customer transactions from Neo4j...")
    transactions = fetch_customer_transactions_from_neo4j(
        NEO4J_URI, NEO4J_USER, NEO4J_PASSWORD
    )

    if not transactions:
        print("ERROR: No customer transactions found in Neo4j. "
              "Did you run ingestion_script.py first?")
        return

    print(f"Loaded {len(transactions)} transactions. Running FP-Growth "
          f"(minSupport={MIN_SUPPORT}, minConfidence={MIN_CONFIDENCE}) ...")

    spark, model, frequent_itemsets, association_rules = run_fpgrowth_analysis(transactions)

    save_results_to_csv(frequent_itemsets, association_rules)

    spark.stop()


if __name__ == "__main__":
    main()
