"""
Extract review records (customer_id, asin, date, rating, votes, helpful)
from the raw amazon-meta.txt dump into customer.csv file

This is the flat format ingestion_script.py and src/customercount.py expect

* Note: An earlier version of this script wrote a nested customr.json instead, 
        which downstream scripts couldn't consume
"""

import argparse
import csv
import re

ASIN_RE = re.compile(r"^ASIN:\s+(\S+)")
REVIEW_RE = re.compile(r"^\s*(\d{4}-\d{1,2}-\d{1,2})\s+cutomer:\s*(\S+)\s+rating:\s*(\d+)\s+votes:\s*(\d+)\s+helpful:\s*(\d+)")
FIELDNAMES = ["customer_id", "asin", "date", "rating", "votes", "helpful"]

def parse_customer_reviews(input_file, output_file):
    current_asin = None
    review_count = 0
    customer_ids = set()

    with open(input_file, "r", encoding="utf-8", errors="ignore") as infile, open(output_file, "w", encoding="utf-8", newline="") as outfile:
        writer = csv.DictWriter(outfile, fieldnames=FIELDNAMES)
        writer.writeheader()

        for line in infile:
            line = line.strip()

            if line.startswith("ASIN:"):
                match_asin = ASIN_RE.match(line)
                if match_asin:
                    current_asin = match_asin.group(1)
                    # Use for debugging
                    # print(f"ASIN: {current_asin}")
            elif "cutomer:" in line:
                match_review = REVIEW_RE.search(line)
                if match_review:
                    date, customer_id, rating, votes, helpful = match_review.groups()
                    writer.writerow({
                        "customer_id": customer_id,
                        "asin": current_asin,
                        "date": date,
                        "rating": rating,
                        "votes": votes,
                        "helpful": helpful,
                    })
                    review_count += 1
                    customer_ids.add(customer_id)

                    # Use for debugging
                    # print(f"customer_id: {customer_id}")
    
    print("Parsing complete!")
    print(f"Reviews written to: {output_file}")
    print(f"Total reviews: {review_count}")
    print(f"Unique customers: {len(customer_ids)}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Extract customer reviews into customer.csv"
    )

    parser.add_argument(
        "--in", 
        dest="input_file", 
        default="amazon-meta.txt",
        help="Path to the raw amazon-meta.txt dump"
    )
    parser.add_argument(
        "--out",
        dest="output_file",
        default="customer.csv",
        help="Path to write the flat customer/review CSV"
    )

    args = parser.parse_args()
    parse_customer_reviews(args.input_file, args.output_file)