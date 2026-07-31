"""
Load cleaned product/category and customer/review CSVs into Neo4j
Expects:
    products_categories_clean.csv  -- output of src/parse_amazon_categories.py
    customer.csv                   -- flattened customer/review records

Connection settings are read from environment variables so this script can share config with app.py, cobuy.py, etc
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

def ingest_products(driver, records):
    if not records: return
    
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
    if not records: return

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
    print("Connecting...")
    try:
        neo4j = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))
        neo4j.verify_connectivity()
    except Exception as e:
        print(f"Connection error: {e}")
        sys.exit(1)

    try:
        # Products
        if os.path.exists(PRODUCTS_CSV):
            print("\nIngesting Products...")
            for chunk in pd.read_csv(PRODUCTS_CSV, encoding='latin1', chunksize=CHUNK_SIZE):
                chunk['asin'] = chunk['asin'].astype(str)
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
            print("Skipping products (file not found)")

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
            print("Skipping reviews (file not found)")

    finally:
        neo4j.close()

    print("\nDone.")

if __name__ == "__main__":
    main()
