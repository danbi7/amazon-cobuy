"""
Takes a tiny SQL-like WHERE clause, classifies each condition 
as "searchable" (a plain Product property) or "non-searchable"
(something that has to be computed from the graph, e.g. similar_count),
picks a cheap execution order, and runs the equivalent Cypher against Neo4j.

Example:
    SELECT * FROM U WHERE average_rating >= 4.5 AND salesrank < 5000
"""

import os
import re
from typing import Any, Dict, List, Tuple

from neo4j import GraphDatabase

# Parsing ---------------------------------------------------------

COND_PATTERN = re.compile(r"^(\w+)\s*(>=|<=|=|>|<)\s*([\w\.]+)$")


def parse_query(query: str) -> List[Dict[str, str]]:
    """Extract simple 'attr OP value' conditions from a WHERE clause.

    Ex:
      Input:  SELECT * FROM U WHERE average_rating >= 4.5 AND salesrank < 5000
      Output: [{'attr': 'average_rating', 'op': '>=', 'value': '4.5'}, ...]
    """
    if "WHERE" not in query:
        return []

    where_clause = query.split("WHERE", 1)[1].strip()
    conds = [c.strip() for c in where_clause.split("AND")]
    parsed = []

    for c in conds:
        m = COND_PATTERN.match(c)
        if not m:
            continue
        attribute, operator, value = m.groups()
        parsed.append({"attr": attribute, "op": operator, "value": value})

    return parsed


# Classification ----------------------------------------------------

# Attributes that exist directly on Neo4j Product nodes
SEARCHABLE = {"average_rating", "salesrank", "product_group", "category"}

# Non-searchable attributes we know how to compute from the graph, and the Cypher expression that computes them. 
# Anything not in either set is rejected rather than silently interpolated into a query.
NON_SEARCHABLE_EXPRESSIONS = {
    "similar_count": "SIZE((p)-[:SIMILAR_TO]->())",
}


def classify_conditions(conditions: List[Dict[str, str]]) -> List[Dict[str, str]]:
    """Mark each condition as searchable or non-searchable."""
    for cond in conditions:
        if cond["attr"] in SEARCHABLE:
            cond["type"] = "searchable"
        elif cond["attr"] in NON_SEARCHABLE_EXPRESSIONS:
            cond["type"] = "non_searchable"
        else:
            raise ValueError(f"Unknown/unsupported attribute: '{cond['attr']}'")
    return conditions


# Cost model + plan generation --------------------------------------

def estimate_cost(conditions: List[Dict[str, str]]) -> int:
    """Simple cost model: searchable -> +1, non-searchable -> +3."""
    return sum(1 if c["type"] == "searchable" else 3 for c in conditions)


def generate_plans(conditions: List[Dict[str, str]]) -> List[Dict[str, Any]]:
    plan1 = conditions.copy()  # original order
    plan2 = sorted(conditions, key=lambda c: 0 if c["type"] == "searchable" else 1)

    return [
        {"plan": plan1, "cost": estimate_cost(plan1)},
        {"plan": plan2, "cost": estimate_cost(plan2)},
    ]


def pick_best_plan(plans: List[Dict[str, Any]]) -> Dict[str, Any]:
    return min(plans, key=lambda x: x["cost"])


# Cypher translation -------------------------------------------------

def to_cypher_condition(cond: Dict[str, str], param_name: str) -> str:
    """Translate one condition into a parameterized Cypher fragment.

    The value is bound via a Cypher parameter ($param_name) 
    rather than interpolated into the query string, 
    so this is safe against injection even though the values here come from a trusted parser.
    """
    attr, op = cond["attr"], cond["op"]

    if cond["type"] == "searchable":
        return f"p.{attr} {op} ${param_name}"

    expr = NON_SEARCHABLE_EXPRESSIONS[attr]
    return f"{expr} {op} ${param_name}"


def build_cypher(plan: List[Dict[str, str]], k: int) -> Tuple[str, Dict[str, Any]]:
    """Build final parameterized Cypher query + its parameter dict."""
    clauses = []
    params: Dict[str, Any] = {"k": int(k)}

    for i, cond in enumerate(plan):
        param_name = f"v{i}"
        clauses.append(to_cypher_condition(cond, param_name))
        # Conditions are numeric comparisons in this mini-language
        params[param_name] = float(cond["value"]) if "." in cond["value"] else _coerce_number(cond["value"])

    where_clause = " AND ".join(clauses) if clauses else "true"

    cypher = f"""
    MATCH (p:Product)
    WHERE {where_clause}
    RETURN p
    LIMIT $k
    """
    return cypher.strip(), params


def _coerce_number(value: str):
    try:
        return int(value)
    except ValueError:
        return float(value)


# Neo4j executor (main engine) --------------------------------------

class QueryEngine:
    def __init__(self, uri: str, user: str, password: str):
        self.driver = GraphDatabase.driver(uri, auth=(user, password))

    def close(self):
        self.driver.close()

    def run(self, query_string: str, k: int = 10):
        parsed = parse_query(query_string)
        classified = classify_conditions(parsed)
        plans = generate_plans(classified)
        best_plan = pick_best_plan(plans)
        cypher, params = build_cypher(best_plan["plan"], k)

        with self.driver.session() as session:
            result = session.run(cypher, params)
            return [record["p"] for record in result], best_plan, cypher


if __name__ == "__main__":
    # Quick manual smoke test against a running Neo4j instance.
    uri = os.getenv("NEO4J_URI", "bolt://localhost:7687")
    user = os.getenv("NEO4J_USER", "neo4j")
    password = os.getenv("NEO4J_PASSWORD", "neo4jpassword")

    engine = QueryEngine(uri, user, password)
    try:
        query = "SELECT * FROM U WHERE average_rating >= 4.5 AND salesrank < 5000"
        results, plan, cypher = engine.run(query, k=5)

        print("\nChosen plan : ", plan)
        print("\nCypher : \n", cypher)
        print("\nResults : ")
        for r in results:
            print(r)
    finally:
        engine.close()
