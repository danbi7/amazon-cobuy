import csv
import re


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
                    current_product['salesrank'] = line.split('salesrank:')[
                        1].strip()

                elif line.startswith('similar:'):
                    similar_data = line.split('similar:')[1].strip().split()
                    if len(similar_data) > 1:
                        current_product['similar'] = ' '.join(similar_data[1:])
                    else:
                        current_product['similar'] = ''

                elif line.startswith('reviews:'):
                    in_reviews = True

                elif in_reviews and 'cutomer:' in line:
                    match = re.search(r'rating:\s*(\d+)', line)
                    if match:
                        rating_value = match.group(1)
                        current_ratings.append(rating_value)

        if current_product:
            current_product['ratings'] = ','.join(current_ratings)
            products.append(current_product)

        for product in products:
            for key in product:
                if product[key] == '':
                    product[key] = 'NONE'

        with open(products_output, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=[
                                    'Id', 'ASIN', 'title', 'group', 'salesrank', 'similar', 'ratings'])
            writer.writeheader()
            writer.writerows(products)

        print(f"Parsing complete!")
        print(f"Products written to: {products_output}")
        print(f"Total products: {len(products)}")


if __name__ == "__main__":
    input_file = "amazon-meta.txt"
    products_output = "products.csv"

    parse_amazon_data(input_file, products_output)
