import os
import sys

from pyspark.sql import SparkSession
from pyspark.ml.fpm import FPGrowth
from pyspark import SparkConf
from neo4j import GraphDatabase
from typing import List, Dict, Any
import pandas as pd

NEO4J_URI = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASSWORD = "neo4jpassword"

MIN_SUPPORT = 0.01


def fetch_customer_transactions_from_neo4j(uri: str, user: str, password: str) -> List[List[str]]:

    try:
        driver = GraphDatabase.driver(uri, auth=(user, password))
        driver.verify_connectivity()
    except Exception as e:
        print(f"Error: {e}")

    transactions = []

    with driver.session() as session:
        query = """
        MATCH (c:Customer)-[r:WROTE_REVIEW]->(p:Product)
        WITH c.customer_id AS customer, collect(DISTINCT p.asin) AS products
        WHERE size(products) > 1
        RETURN customer, products
        ORDER BY size(products) DESC
        """

        result = session.run(query)
        for record in result:
            print(record)
            customer = record["customer"]
            products = record["products"]
            transactions.append(products)

    driver.close()

    return transactions


def run_fpgrowth_analysis(transactions: List[List[str]],
                          min_support: float = MIN_SUPPORT,
                          ):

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
    )

    model = fpGrowth.fit(df)

    frequent_itemsets = model.freqItemsets

    return spark, model, frequent_itemsets


def save_results_to_csv(frequent_itemsets):
    freq_df = frequent_itemsets.toPandas()

    freq_df = freq_df[freq_df['items'].apply(len) >= 2]

    freq_df['items_str'] = freq_df['items'].apply(lambda x: '|'.join(x))
    freq_df[['items_str', 'freq']].to_csv('frequent_itemsets.csv', index=False)


def main():

    transactions = fetch_customer_transactions_from_neo4j(
        NEO4J_URI, NEO4J_USER, NEO4J_PASSWORD
    )

    if not transactions:
        print("ERROR: No customer transactions found in Neo4j.")
        return

    spark, model, frequent_itemsets = run_fpgrowth_analysis(
        transactions, MIN_SUPPORT)

    save_results_to_csv(frequent_itemsets)

    spark.stop()


if __name__ == "__main__":
    main()
