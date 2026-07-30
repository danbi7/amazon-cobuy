import re
from neo4j import GraphDatabase

# Query parser
def parse_query(query: str):
    # Extract conditions
    # Ex: 
    #   Input: SELECT * FROM U WHERE average_rating >= 4.5 AND salesrank < 5000
    #   Output: [{'attr': 'average_rating', 'op': '>=', 'value': '4.5'}, ...]
    if "WHERE" not in query:
        return []

    where_clause = query.split("WHERE")[1].strip()

    conds = [c.strip() for c in where_clause.split("AND")]
    parsed = []

    pattern = r"(\w+)\s*(>=|<=|=|>|<)\s*([\w\.]+)"

    for c in conds:
        m = re.match(pattern, c)
        if not m:
            continue
        attribute, operator, value = m.groups()
        parsed.append({
            "attr": attribute,
            "op": operator,
            "value": value
        })

    return parsed

# Classification of conditions
# searchable attributes exist in Neo4j Product nodes
SEARCHABLE = {"average_rating", "salesrank", "product_group", "category"}

def classify_conditions(conditions):
    # Mark each condition as searchable or non-searchable.
    for cond in conditions:
        if cond["attr"] in SEARCHABLE:
            cond["type"] = "searchable"
        else:
            cond["type"] = "non_searchable"
    return conditions

# Cost model + Plan generation
def estimate_cost(conditions):
    # Simple cost model: searchable -> +1, non-searchable -> +3
    cost = 0
    for c in conditions:
        if c["type"] == "searchable":
            cost += 1
        else:
            cost += 3
    return cost

def generate_plans(conditions):
    # plan1
    plan1 = conditions.copy()

    # plan2: put searchable first
    plan2 = sorted(conditions, key=lambda c: 0 if c["type"] == "searchable" else 1)

    return [
        {"plan": plan1, "cost": estimate_cost(plan1)},
        {"plan": plan2, "cost": estimate_cost(plan2)}
    ]

def pick_best_plan(plans):
    return min(plans, key=lambda x: x["cost"])

# Cypher translation
def to_cypher_condition(cond):
    # Tranlsate one condition into valid cypher
    #   Searchable -> direct attribute filter
    #   Non-searchable -> computed with graph functions
    attr = cond["attr"]
    op = cond["op"]
    val = cond["value"]

    if cond["type"] == "searchable":
        return f"p.{attr} {op} {val}"

    # Non-searchable attributes:
    # Example we support: similar_count -> number of outgoing SIMILAR_TO relations
    if attr == "similar_count":
        return f"SIZE((p)-[:SIMILAR_TO]->()) {op} {val}"

    raise NotImplementedError(f"Non-searchable attribute '{attr}' is not implemented.")


def build_cypher(plan, k):
    # Build final cypher query string
    where_clause = " AND ".join([to_cypher_condition(c) for c in plan])

    cypher = f"""
    MATCH (p:Product)
    WHERE {where_clause}
    RETURN p
    LIMIT {k}
    """
    return cypher.strip()

# Neo4j executor (main engine)
class QueryEngine:
    def __init__(self, uri, user, password):
        self.driver = GraphDatabase.driver(uri, auth=(user, password))

    def run(self, query_string, k=10):
        # Step 1: parse
        parsed = parse_query(query_string)

        # Step 2: classify
        classified = classify_conditions(parsed)

        # Step 3: generate plans
        plans = generate_plans(classified)

        # Step 4: choose best plan
        best_plan = pick_best_plan(plans)

        # Step 5: build cypher
        cypher = build_cypher(best_plan["plan"], k)

        # Step 6: execute cypher
        with self.driver.session() as session:
            result = session.run(cypher)
            return [record["p"] for record in result], best_plan, cypher

# (Test directly)
if __name__ == "__main__":
    engine = QueryEngine("bolt://localhost:7687", "neo4j", "neo4jpassword")

    query = "SELECT * FROM U WHERE average_rating >= 4.5 AND salesrank < 5000"
    results, plan, cypher = engine.run(query, k=5)

    print("\nChosen plan : ", plan)
    print("\nCypher : \n", cypher)
    print("\nResults : ")
    for r in results:
        print(r)
