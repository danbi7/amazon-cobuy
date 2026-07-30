import os
import ast
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
import networkx as nx
from neo4j import GraphDatabase

DEFAULT_NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
DEFAULT_NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
DEFAULT_NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "neo4jpassword")

RULES_CSV = os.getenv("RULES_CSV", "association_rules.csv")
ITEMSETS_CSV = os.getenv("ITEMSETS_CSV", "frequent_itemsets.csv")


@st.cache_resource
def get_driver(uri: str, user: str, password: str):
    return GraphDatabase.driver(uri, auth=(user, password))


def run_cypher(driver, query: str, params: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    params = params or {}
    with driver.session() as session:
        result = session.run(query, params)
        return [r.data() for r in result]


def _safe_parse_list_cell(x: Any) -> Any:
    """Parse Spark CSV cells like "['A', 'B']" into a Python list when possible."""
    if not isinstance(x, str):
        return x
    s = x.strip()
    # Try parsing Python-like list strings
    if (s.startswith("[") and s.endswith("]")) or (s.startswith("(") and s.endswith(")")):
        try:
            return ast.literal_eval(s)
        except Exception:
            return x
    return x


def load_rules_csv(path: str) -> Optional[pd.DataFrame]:
    if not os.path.exists(path):
        return None
    df = pd.read_csv(path)
    for col in ["antecedent", "consequent"]:
        if col in df.columns:
            df[col] = df[col].apply(_safe_parse_list_cell)
    return df


def load_itemsets_csv(path: str) -> Optional[pd.DataFrame]:
    if not os.path.exists(path):
        return None
    df = pd.read_csv(path)
    if "items" in df.columns:
        df["items"] = df["items"].apply(_safe_parse_list_cell)
    return df

st.set_page_config(page_title="Milestone 4 Prototype", layout="wide")
st.title("Milestone 4 Prototype (Neo4j + Spark Results)")

with st.sidebar:
    st.subheader("Neo4j Connection")
    neo4j_uri = st.text_input("NEO4J_URI", value=DEFAULT_NEO4J_URI)
    neo4j_user = st.text_input("NEO4J_USER", value=DEFAULT_NEO4J_USER)
    neo4j_password = st.text_input("NEO4J_PASSWORD", value=DEFAULT_NEO4J_PASSWORD, type="password")

    st.caption("Tip: set env vars NEO4J_URI / NEO4J_USER / NEO4J_PASSWORD instead of typing here.")


# Connect
driver = None
conn_error = None
try:
    driver = get_driver(neo4j_uri, neo4j_user, neo4j_password)
    # Quick connectivity check
    _ = run_cypher(driver, "RETURN 1 AS ok")
except Exception as e:
    conn_error = str(e)

if conn_error:
    st.error(f"Neo4j connection failed: {conn_error}")
    st.stop()

tabs = st.tabs(["Product Search", "Graph View (SIMILAR_TO)", "Co-purchase (FP-Growth)"])

with tabs[0]:
    st.subheader("Product Search (Interactive Query → Table + Charts)")

    # Load categories for dropdown (limit to keep it fast)
    categories = ["(Any)"]
    try:
        cat_rows = run_cypher(driver, "MATCH (c:Category) RETURN c.name AS name ORDER BY name LIMIT 200")
        categories += [r["name"] for r in cat_rows if r.get("name")]
    except Exception:
        pass

    col1, col2, col3, col4 = st.columns(4)
    with col1:
        min_rating = st.slider("Min average_rating", 0.0, 5.0, 4.0, 0.1)
    with col2:
        max_salesrank = st.number_input("Max salesrank (optional)", value=0, min_value=0, step=1000)
        use_salesrank = st.checkbox("Use salesrank filter", value=False)
    with col3:
        category = st.selectbox("Category", categories, index=0)
    with col4:
        top_k = st.number_input("Top K results", value=50, min_value=1, max_value=500, step=10)

    # Build query dynamically
    where_clauses = ["p.average_rating IS NOT NULL", "p.average_rating >= $min_rating"]
    params: Dict[str, Any] = {"min_rating": float(min_rating), "k": int(top_k)}

    if use_salesrank and max_salesrank > 0:
        where_clauses.append("p.salesrank IS NOT NULL")
        where_clauses.append("p.salesrank <= $max_salesrank")
        params["max_salesrank"] = int(max_salesrank)

    if category != "(Any)":
        where_clauses.append("c.name = $category")
        params["category"] = category

    cypher = f"""
    MATCH (p:Product)
    OPTIONAL MATCH (p)-[:HAS_CATEGORY]->(c:Category)
    WHERE {" AND ".join(where_clauses)}
    RETURN
      p.asin AS asin,
      p.title AS title,
      p.average_rating AS average_rating,
      p.salesrank AS salesrank,
      c.name AS category
    ORDER BY p.salesrank ASC
    LIMIT $k
    """

    if st.button("Run Search"):
        rows = run_cypher(driver, cypher, params)
        df = pd.DataFrame(rows)

        if df.empty:
            st.warning("No results. Try relaxing filters.")
        else:
            st.success(f"Returned {len(df)} products.")
            st.dataframe(df, use_container_width=True)

            # Visualization 1: rating histogram
            if "average_rating" in df.columns:
                fig1 = px.histogram(df, x="average_rating", nbins=10, title="Average Rating Distribution")
                st.plotly_chart(fig1, use_container_width=True)

            # Visualization 2: category counts
            if "category" in df.columns and df["category"].notna().any():
                cat_counts = df["category"].fillna("(None)").value_counts().reset_index()
                cat_counts.columns = ["category", "count"]
                fig2 = px.bar(cat_counts.head(20), x="category", y="count", title="Top Categories in Results (Top 20)")
                st.plotly_chart(fig2, use_container_width=True)

            st.code(cypher.strip(), language="cypher")

def plot_similar_graph(center_asin: str, center_title: str, similars: List[Dict[str, Any]]) -> go.Figure:
    G = nx.Graph()
    G.add_node(center_asin, label=center_title, is_center=True)

    for s in similars:
        asin = s.get("asin")
        if not asin:
            continue
        title = s.get("title") or asin
        G.add_node(asin, label=title, is_center=False)
        G.add_edge(center_asin, asin)

    if G.number_of_nodes() <= 1:
        fig = go.Figure()
        fig.update_layout(title="No SIMILAR_TO neighbors found", height=520)
        return fig

    pos = nx.spring_layout(G, seed=42)

    # edges
    edge_x, edge_y = [], []
    for u, v in G.edges():
        x0, y0 = pos[u]
        x1, y1 = pos[v]
        edge_x += [x0, x1, None]
        edge_y += [y0, y1, None]

    edge_trace = go.Scatter(
        x=edge_x, y=edge_y,
        mode="lines",
        hoverinfo="none"
    )

    # nodes
    node_x, node_y, hover_text = [], [], []
    for n, attrs in G.nodes(data=True):
        x, y = pos[n]
        node_x.append(x)
        node_y.append(y)
        hover_text.append(f"{n}<br>{attrs.get('label','')}")

    node_trace = go.Scatter(
        x=node_x, y=node_y,
        mode="markers+text",
        text=[("CENTER" if G.nodes[n].get("is_center") else "") for n in G.nodes()],
        textposition="top center",
        hovertext=hover_text,
        hoverinfo="text",
        marker=dict(size=14)
    )

    fig = go.Figure(data=[edge_trace, node_trace])
    fig.update_layout(
        title="SIMILAR_TO Graph (Center → Neighbors)",
        height=520,
        showlegend=False,
        margin=dict(l=10, r=10, t=50, b=10)
    )
    return fig


with tabs[1]:
    st.subheader("Graph View (SIMILAR_TO)")

    asin = st.text_input("Enter a Product ASIN", value="")
    limit_neighbors = st.slider("Max neighbors", 1, 50, 15)

    if st.button("Load Graph"):
        cypher = """
        MATCH (p:Product {asin:$asin})
        OPTIONAL MATCH (p)-[:HAS_CATEGORY]->(pc:Category)
        OPTIONAL MATCH (p)-[:SIMILAR_TO]->(s:Product)
        OPTIONAL MATCH (s)-[:HAS_CATEGORY]->(sc:Category)
        RETURN
          p.asin AS center_asin,
          p.title AS center_title,
          p.average_rating AS center_rating,
          p.salesrank AS center_salesrank,
          pc.name AS center_category,
          collect(distinct {
            asin: s.asin,
            title: s.title,
            average_rating: s.average_rating,
            salesrank: s.salesrank,
            category: sc.name
          }) AS similars
        LIMIT 1
        """
        rows = run_cypher(driver, cypher, {"asin": asin})
        if not rows:
            st.warning("ASIN not found.")
        else:
            r = rows[0]
            center_title = r.get("center_title") or r.get("center_asin")
            similars = r.get("similars") or []
            # Remove null entries and cap at limit
            cleaned = []
            for s in similars:
                if isinstance(s, dict) and s.get("asin"):
                    cleaned.append(s)
            cleaned = cleaned[:limit_neighbors]

            st.markdown("**Center Product**")
            st.write({
                "asin": r.get("center_asin"),
                "title": center_title,
                "average_rating": r.get("center_rating"),
                "salesrank": r.get("center_salesrank"),
                "category": r.get("center_category"),
            })

            st.markdown("**Neighbors (table)**")
            df_sim = pd.DataFrame(cleaned)
            st.dataframe(df_sim, use_container_width=True)

            # Visualization: network graph
            fig = plot_similar_graph(r.get("center_asin", asin), center_title, cleaned)
            st.plotly_chart(fig, use_container_width=True)

            st.code(cypher.strip(), language="cypher")

with tabs[2]:
    st.subheader("Co-purchase Patterns (FP-Growth CSV → Table + Chart)")

    rules_df = load_rules_csv(RULES_CSV)
    itemsets_df = load_itemsets_csv(ITEMSETS_CSV)

    col1, col2 = st.columns(2)

    with col1:
        st.caption("association_rules.csv")
        if rules_df is None:
            st.info(f"Missing: {RULES_CSV}. Put your Spark output CSV in the same folder (or set RULES_CSV env var).")
        else:
            st.write(f"Loaded {len(rules_df)} rules.")
            st.dataframe(rules_df.head(50), use_container_width=True)

    with col2:
        st.caption("frequent_itemsets.csv")
        if itemsets_df is None:
            st.info(f"Missing: {ITEMSETS_CSV}. Put your Spark output CSV in the same folder (or set ITEMSETS_CSV env var).")
        else:
            st.write(f"Loaded {len(itemsets_df)} itemsets.")
            st.dataframe(itemsets_df.head(50), use_container_width=True)

    if rules_df is not None:
        st.divider()
        st.markdown("### Explore Rules")

        search_asin = st.text_input("Filter rules containing ASIN (optional)", value="")
        min_conf = st.slider("Min confidence (if column exists)", 0.0, 1.0, 0.0, 0.01)
        top_n = st.number_input("Top N rules", value=30, min_value=5, max_value=200, step=5)

        df = rules_df.copy()

        # Confidence filter (if present)
        if "confidence" in df.columns:
            df = df[df["confidence"] >= float(min_conf)]

        # ASIN contains filter
        if search_asin.strip():
            s = search_asin.strip()

            def contains_asin(cell: Any) -> bool:
                if isinstance(cell, list):
                    return any(str(x) == s for x in cell)
                return str(cell).find(s) != -1

            if "antecedent" in df.columns:
                df = df[df["antecedent"].apply(contains_asin)]
            if "consequent" in df.columns:
                df = df[df["consequent"].apply(contains_asin)]

        # Sort by confidence if possible
        if "confidence" in df.columns:
            df = df.sort_values("confidence", ascending=False)

        df_show = df.head(int(top_n))
        st.dataframe(df_show, use_container_width=True)

        # Visualization: top rules by confidence
        if "confidence" in df_show.columns:
            # Build a readable label
            def rule_label(row: pd.Series) -> str:
                a = row.get("antecedent")
                c = row.get("consequent")
                return f"{a} → {c}"

            df_plot = df_show.copy()
            df_plot["rule"] = df_plot.apply(rule_label, axis=1)
            fig = px.bar(df_plot, x="rule", y="confidence", title="Top Rules by Confidence")
            fig.update_layout(xaxis_tickangle=-45)
            st.plotly_chart(fig, use_container_width=True)
