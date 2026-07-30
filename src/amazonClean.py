"""
Parse the raw SNAP amazon-meta.txt dump into a flat products.csv
Each product record in the source file looks like this:

    Id:   0
    ASIN: 0771044445
    title: A Guide to Colonial Restaurants
    group: Book
    salesrank: 1129277
    similar: 5  0002005018  0060973129 ...
    reviews: total: 2  downloaded: 2  avg rating: 3
      2000-7-28  cutomer: A2JW67OY8U6HHK  rating: 5  votes: 10  helpful: 9
      ...

This script pulls out the product attributes + a comma-joined list of that product's review ratings
"""

import csv
import re


FIELDNAMES = ['Id', 'ASIN', 'title', 'group', 'salesrank', 'similar', 'ratings']

RATING_RE = re.compile(r'rating:\s*(\d+)')


def parse_amazon_data(input_file, products_output):
    products = []
    current_product = {}
    current_ratings = []
    in_reviews = False

    with open(input_file, 'r', encoding='utf-8', errors='ignore') as f:
        for line in f:
            line = line.strip()

            if not line or line.startswith('#') or line.startswith('Total items:'):
                continue

            if line.startswith('Id:'):
                if current_product.get('Id'):
                    current_product['ratings'] = ','.join(current_ratings)
                    products.append(current_product)

                current_product = {
                    'Id': line.split('Id:')[1].strip(),
                    'ASIN': '',
                    'title': '',
                    'group': '',
                    'salesrank': '',
                    'similar': '',
                    'ratings': ''
                }
                current_ratings = []
                in_reviews = False

            elif line.startswith('ASIN:'):
                current_product['ASIN'] = line.split('ASIN:')[1].strip()

            elif line.startswith('title:'):
                current_product['title'] = line.split('title:')[1].strip()

            elif line.startswith('group:'):
                current_product['group'] = line.split('group:')[1].strip()

            elif line.startswith('salesrank:'):
                current_product['salesrank'] = line.split('salesrank:')[1].strip()

            elif line.startswith('similar:'):
                similar_data = line.split('similar:')[1].strip().split()
                if len(similar_data) > 1:
                    current_product['similar'] = ' '.join(similar_data[1:])
                else:
                    current_product['similar'] = ''

            elif line.startswith('reviews:'):
                in_reviews = True

            elif in_reviews and 'cutomer:' in line:
                match = RATING_RE.search(line)
                if match:
                    current_ratings.append(match.group(1))

    # This flushes the last product in the file
    if current_product:
        current_product['ratings'] = ','.join(current_ratings)
        products.append(current_product)

    # This normalizes blanks so downstream tools see an explicit sentinel
    for product in products:
        for key in product:
            if product[key] == '':
                product[key] = 'NONE'

    with open(products_output, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(products)

    print("Parsing complete!")
    print(f"Products written to: {products_output}")
    print(f"Total products: {len(products)}")

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="Parse amazon-meta.txt into products.csv"
    )

    # Define input and output file arguments with defaults
    parser.add_argument(
        "--in",
        dest="input_file",
        default="amazon-meta.txt",
        help="Path to the raw amazon-meta.txt dump",
    )
    parser.add_argument(
        "--out",
        dest="products_output",
        default="products.csv",
        help="Path to write the parsed products CSV",
    )

    args = parser.parse_args()

    # Run data parsing using parsed arguments
    parse_amazon_data(args.input_file, args.products_output)
