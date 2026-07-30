import os
import pandas as pd
from pymongo import MongoClient
from neo4j import GraphDatabase

# Config
MONGO_URI = "mongodb://localhost:27017,localhost:27018,localhost:27019/?replicaSet=rs0"
NEO4J_URI = "bolt://localhost:7687"
NEO4J_AUTH = ("neo4j", "neo4jpassword")

def ingest_products(driver, records):
    if not records: return
    
    query = """
    UNWIND $batch AS row
    MERGE (p:Product {asin: row.asin})
    SET p.group = row.group
    
    WITH p, row
    WHERE row.cat_top2_clean IS NOT NULL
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
        mongo = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        neo4j = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)
        neo4j.verify_connectivity()
    except Exception as e:
        print(f"Connection error: {e}")
        return

    # Products
    if os.path.exists("products_categories_clean.csv"):
        print("\nIngesting Products...")
        for chunk in pd.read_csv("products_categories_clean.csv", encoding='latin1', chunksize=5000):
            chunk['asin'] = chunk['asin'].astype(str)
            chunk['cat_top2_clean'] = chunk['cat_top2_clean'].where(pd.notna(chunk['cat_top2_clean']), None)
            chunk['group'] = chunk['group'].where(pd.notna(chunk['group']), None)
            
            ingest_products(neo4j, chunk.to_dict('records'))
    else:
        print("Skipping products (file not found)")

    # Reviews
    if os.path.exists("customer.csv"):
        print("\nIngesting Reviews...")
        for chunk in pd.read_csv("customer.csv", encoding='latin1', chunksize=5000):
            chunk['asin'] = chunk['asin'].astype(str)
            chunk['customer_id'] = chunk['customer_id'].astype(str)
            
            for col in ['rating', 'votes', 'helpful']:
                chunk[col] = chunk[col].fillna(0)
            
            ingest_reviews(neo4j, chunk.to_dict('records'))
    else:
        print("Skipping reviews (file not found)")

    neo4j.close()
    mongo.close()
    print("\nDone.")

if __name__ == "__main__":
    main()
