# Amazon Co-Purchase Network Analysis

A graph-based pipeline for mining co-purchasing patterns from the [SNAP Amazon product co-purchasing dataset](https://snap.stanford.edu/data/amazon-meta.html). Raw product/review data is parsed, loaded into a **Neo4j** graph, mined for co-purchase patterns with **Spark FP-Growth**, and explored through an interactive **Streamlit** dashboard.

> This was originally built as a team project for **CptS 415 (Big Data)**. I've since made a number of refinements to the codebase - see [Refinements](#refinements-made-after-the-original-submission) below.

## What it does

- Parses the raw `amazon-meta.txt` dump into structured product, category, and review data
- Loads that data into Neo4j as a graph: `Product`, `Category`, and `Customer` nodes connected by `HAS_CATEGORY`, `SIMILAR_TO`, and `WROTE_REVIEW` relationships
- Runs **FP-Growth** (via PySpark) over customer review history to surface frequent itemsets and co-purchase association rules ("customers who reviewed X also reviewed Y")
- Includes a small hand-rolled **query engine** that takes a simplified SQL-like `WHERE` clause, classifies each condition as cheap ("searchable" node property) or expensive (computed graph traversal), picks an execution order, and compiles it to parameterized Cypher
- Ships a **Streamlit dashboard** with three views: filterable product search, a `SIMILAR_TO` neighborhood graph, and an explorer for the mined co-purchase rules

## Architecture

```
amazon-meta.txt (raw SNAP dump)
        │
        ├── src/amazonClean.py            → products.csv
        ├── src/parse_amazon_categories.py → products_categories_clean.csv
        └── src/customerProcess.py        → customer.csv
                        │
                        ▼
              ingestion_script.py
                        │
                        ▼
                     Neo4j  ◄──────────────┐
                (Product / Category /      │
                 Customer graph)           │
                        │                  │
                        ▼                  │
                  src/cobuy.py             │  (or, skip Neo4j entirely and
              (Spark FP-Growth,            │   mine straight from a reviews
             transactions from Neo4j)      │   CSV with cobuycsv.py)
                        │                  │
                        ▼                  │
       frequent_itemsets.csv / association_rules.csv
                        │
                        ▼
                     app.py
              (Streamlit dashboard)
```

Neo4j, Spark, and a 3-node Mongo replica set run via `docker-compose.yml`. Mongo is provisioned for storing/replicating the raw data at scale but the current ingestion path writes straight to Neo4j from CSV; treat it as available infra rather than a required hop.

## Setup

**Requirements:** Python 3.10+, Docker, and the raw `amazon-meta.txt` file (not included — [download from SNAP](https://snap.stanford.edu/data/amazon-meta.html)).

```bash
pip install -r requirements.txt
docker compose up -d          # starts Neo4j, Spark, and Mongo
```

Connection settings are read from environment variables everywhere (with local-dev defaults matching `docker-compose.yml`), so you generally shouldn't need to edit any script directly:

```bash
export NEO4J_URI=bolt://localhost:7687
export NEO4J_USER=neo4j
export NEO4J_PASSWORD=neo4jpassword
```

## Running the pipeline

```bash
# 1. Parse the raw dump
python src/amazonClean.py --in amazon-meta.txt --out products.csv
python src/parse_amazon_categories.py --in amazon-meta.txt --out products_categories_clean.csv
python src/customerProcess.py --in amazon-meta.txt --out customer.csv

# 2. Load into Neo4j
python ingestion_script.py

# 3. Mine co-purchase patterns (reads transactions from Neo4j)
python src/cobuy.py
# — or, to mine directly from a reviews CSV without touching Neo4j:
# REVIEWS_CSV=reviews.csv python cobuycsv.py

# 4. Explore
streamlit run app.py
```

Step 3 writes `frequent_itemsets.csv` and `association_rules.csv` into the working directory — `app.py` reads both by default (override with the `ITEMSETS_CSV` / `RULES_CSV` env vars).

## Refinements made after the original submission

The original team submission had a working core (Neo4j ingestion, FP-Growth mining, the Streamlit dashboard) but a few gaps that would've broken a clean pipeline run. I went through the codebase end-to-end and fixed:

- **A syntax error in `src/amazonClean.py`** — the file had inconsistent indentation and wouldn't even compile.
- **A broken hop in the pipeline** — `src/customerProcess.py` wrote a nested `customer.json`, but every downstream script (`ingestion_script.py`, `src/customercount.py`) expected a flat `customer.csv`. The correct CSV-writing logic existed but was commented out; I enabled and cleaned it up.
- **A column-name mismatch** between `src/parse_amazon_categories.py` (wrote `cat_top2`) and `ingestion_script.py` (read `cat_top2_clean`) that would have thrown a `KeyError` on ingestion.
- **A schema mismatch between the FP-Growth outputs and the dashboard** — both `src/cobuy.py` and `cobuycsv.py` wrote columns like `items_str`/`antecedent_str`, but `app.py` looks for `items`/`antecedent`/`consequent`. The rule search and chart in the "Co-purchase" tab were silently non-functional as a result.
- **Duplicate, drifting copies of `cobuy.py`** at the repo root and in `src/` — consolidated into one canonical version in `src/`, which now also computes association rules (previously only the CSV-based variant did).
- **A connection-failure bug in `ingestion_script.py`** — if Neo4j failed to connect, the script kept running and crashed later with an undefined-variable error instead of failing fast with a clear message.
- **Hardcoded credentials scattered across scripts** — `ingestion_script.py`, `src/cobuy.py`, `cobuycsv.py`, and `query_engine.py` now all read `NEO4J_URI` / `NEO4J_USER` / `NEO4J_PASSWORD` from the environment, consistent with how `app.py` already did it.
- **Unparameterized Cypher in `query_engine.py`** — values were interpolated directly into the query string; rewrote it to bind them as Cypher parameters instead, and to reject unrecognized attributes rather than silently building an invalid query.
- **Dead code cleanup** — `cobuycsv.py` had loops that computed per-row values and discarded them each iteration (leftover from removed print statements), and swallowed FP-Growth exceptions with a silent `return`. Replaced with actual progress logging and clear error exits.
- Added `.gitignore` (raw data, pipeline outputs, caches) and `requirements.txt`.

## Tech stack

Neo4j · PySpark (FP-Growth) · Streamlit · Plotly · NetworkX · Pandas · MongoDB · Docker Compose

## Notes / known limitations

- The Mongo replica set in `docker-compose.yml` is provisioned but not currently written to by any script — it's there as infrastructure for a future raw-storage/replication milestone.
- The query engine in `query_engine.py` supports a deliberately small grammar (single-attribute numeric comparisons joined by `AND`) — it's a demonstration of query classification and planning, not a general SQL-to-Cypher translator.
