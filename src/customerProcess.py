import json
import csv
import re

input_file = "amazon-meta.txt"
output_file = "customer.json"

asin_re = re.compile(r"^ASIN:\s+(\S+)")
review_re = re.compile(r"^\s*(\d{4}-\d{1,2}-\d{1,2})\s+cutomer:\s*(\S+)\s+rating:\s*(\d+)\s+votes:\s*(\d+)\s+helpful:\s*(\d+)")

customers = {}

current_asin = None

with open(input_file, "r", encoding="utf-8") as file:
    for line in file:
        line = line.strip()
        if line.lstrip().startswith("ASIN:"):
            match_asin = asin_re.match(line)
            if match_asin:
                current_asin = match_asin.group(1)
                # Use for debugging
                # print(f"ASIN: {current_asin}")
        elif "cutomer:" in line:
            match_review = review_re.search(line)
            if match_review:
                date, customer_id, rating, votes, helpful = match_review.groups()
                if customer_id not in customers:
                    customers[customer_id] = {"customer_id": customer_id, "reviews": []}
                customers[customer_id]["reviews"].append({
                    "asin": current_asin,
                    "date": date,
                    "rating": rating,
                    "votes": votes,
                    "helpful": helpful
                })

                # Use for debugging
                # print(f"customer_id: {customer_id}")
        elif line.startswith("reviews:"):
            continue

with open(output_file, "w", encoding="utf-8") as out:
    json.dump(list(customers.values()), out, indent=2, ensure_ascii=False)
    
# with open(output_file, "w", encoding="utf-8", newline="") as csvfile:
#     field = ["customer_id", "asin", "date", "rating", "votes", "helpful"]
#     writer = csv.DictWriter(csvfile, fieldnames=field)
#     writer.writeheader()

#     for customer in customers.values():
#         for review in customer["reviews"]:
#             writer.writerow({
#                 "customer_id" : customer["customer_id"],
#                 "asin": review["asin"],
#                 "date": review["date"],
#                 "rating": review["rating"],
#                 "votes": review["votes"],
#                 "helpful": review["helpful"]
#             })

# User for debugging
# print(f"Total customer #: {len(customers)}")
