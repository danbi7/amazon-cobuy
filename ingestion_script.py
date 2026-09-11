"""
Load cleaned product/category and customer/review CSVs into Neo4j.

Expects (in the working directory, by default):
    products_categories_clean.csv  -- output of src/parse_amazon_categories.py
    customer.csv                   -- flattened customer/review records

Connection settings are read from environment variables 
so this script can share config with app.py, cobuy.py, etc. 
Sensible local-dev defaults are provided for docker-compose usage.
"""

import os
import sys

import pandas as pd
from neo4j import GraphDatabase

NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "neo4jpassword")

PRODUCTS_CSV = os.getenv("PRODUCTS_CSV", "products_categories_clean.csv")
CUSTOMERS_CSV = os.getenv("CUSTOMERS_CSV", "customer.csv")

CHUNK_SIZE = int(os.getenv("INGEST_CHUNK_SIZE", "5000"))


def ensure_constraints(driver):
    """Create uniqueness constraints (and their backing indexes) 
    on the properties every MERGE in this script looks up by.

    Without these, each MERGE (p:Product {asin: ...}) or MERGE (c:Customer {customer_id: ...}) 
    forces Neo4j to label-scan every existing node of that type to check for a match.
    """
    statements = [
        "CREATE CONSTRAINT product_asin IF NOT EXISTS FOR (p:Product) REQUIRE p.asin IS UNIQUE",
        "CREATE CONSTRAINT customer_id IF NOT EXISTS FOR (c:Customer) REQUIRE c.customer_id IS UNIQUE",
        "CREATE CONSTRAINT category_name IF NOT EXISTS FOR (c:Category) REQUIRE c.name IS UNIQUE",
    ]
    with driver.session() as session:
        for stmt in statements:
            session.run(stmt)
    print("Constraints ensured (product_asin, customer_id, category_name).")


def ingest_products(driver, records):
    if not records:
        return

    query = """
    UNWIND $batch AS row
    MERGE (p:Product {asin: row.asin})
    SET p.group = row.group

    WITH p, row
    WHERE row.cat_top2_clean IS NOT NULL
      AND NOT toString(row.cat_top2_clean) IN ['NaN', 'nan', '']
    MERGE (c:Category {name: row.cat_top2_clean})
    MERGE (p)-[:HAS_CATEGORY]->(c)
    """

    with driver.session() as session:
        session.run(query, batch=records)
        print(f"Products processed: {len(records)}")


def ingest_reviews(driver, records):
    if not records:
        return

    query = """
    UNWIND $batch AS row
    MATCH (p:Product {asin: row.asin})
    MERGE (c:Customer {customer_id: row.customer_id})
    MERGE (c)-[r:WROTE_REVIEW]->(p)
    SET r.rating = toInteger(row.rating),
        r.date = row.date,
        r.votes = toInteger(row.votes),
        r.helpful = toInteger(row.helpful)
    """

    with driver.session() as session:
        session.run(query, batch=records)
        print(f"Reviews processed: {len(records)}")


def main():
    print(f"Connecting to Neo4j at {NEO4J_URI} ...")
    try:
        neo4j = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))
        neo4j.verify_connectivity()
    except Exception as e:
        print(f"Connection error: {e}")
        sys.exit(1)

    ensure_constraints(neo4j)

    try:
        # Products
        if os.path.exists(PRODUCTS_CSV):
            print("\nIngesting Products...")
            for chunk in pd.read_csv(PRODUCTS_CSV, encoding='latin1', chunksize=CHUNK_SIZE):
                chunk['asin'] = chunk['asin'].astype(str)

                # Cast to object dtype before assigning None.
                chunk['cat_top2_clean'] = chunk['cat_top2_clean'].astype(object)
                chunk['cat_top2_clean'] = chunk['cat_top2_clean'].apply(
                    lambda x: None if pd.isna(x) or str(x).strip().lower() in ('', 'nan', 'none') else x
                )

                chunk['group'] = chunk['group'].astype(object)
                chunk['group'] = chunk['group'].apply(
                    lambda x: None if pd.isna(x) or str(x).strip().lower() in ('', 'nan', 'none') else x
                )

                ingest_products(neo4j, chunk.to_dict('records'))
        else:
            print(f"Skipping products (file not found: {PRODUCTS_CSV})")

        # Reviews
        if os.path.exists(CUSTOMERS_CSV):
            print("\nIngesting Reviews...")
            for chunk in pd.read_csv(CUSTOMERS_CSV, encoding='latin1', chunksize=CHUNK_SIZE):
                chunk['asin'] = chunk['asin'].astype(str)
                chunk['customer_id'] = chunk['customer_id'].astype(str)

                for col in ['rating', 'votes', 'helpful']:
                    chunk[col] = chunk[col].fillna(0)

                ingest_reviews(neo4j, chunk.to_dict('records'))
        else:
            print(f"Skipping reviews (file not found: {CUSTOMERS_CSV})")
    finally:
        neo4j.close()

    print("\nDone.")


if __name__ == "__main__":
    main()
