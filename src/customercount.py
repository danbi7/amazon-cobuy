import csv
from collections import Counter


def count_customer_reviews(csv_file):
    review_counts = Counter()
    with open(csv_file, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            customer_id = row['customer_id']
            review_counts[customer_id] += 1

    return dict(review_counts)


def main():
    csv_file = 'customer.csv'

    counts = count_customer_reviews(csv_file)

    print(f"Total unique customers: {len(counts)}")
    print(f"\nReview counts per customer:")
    print("-" * 50)

    for customer_id, count in sorted(counts.items(), key=lambda x: x[1], reverse=True):
        print(f"{customer_id}: {count} reviews")

    with open('customer_review_counts.csv', 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['customer_id', 'review_count'])
        for customer_id, count in sorted(counts.items(), key=lambda x: x[1], reverse=True):
            writer.writerow([customer_id, count])


if __name__ == "__main__":
    main()
