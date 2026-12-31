
import csv
import random
from decimal import Decimal
from pathlib import Path

from faker import Faker

# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

random.seed(42)
Faker.seed(42)
fake = Faker()

NUM_CUSTOMERS = 100
NUM_TRANSACTIONS = 1000

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"

RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# 2. Generate customers
# --------------------------------------------------

def generate_customers(number_of_customers):
    customers = []

    countries = ["Italy", "Germany", "France", "Switzerland", "India"]
    account_types = ["Savings", "Current", "Business"]
    account_statuses = ["Active", "Inactive", "Closed"]

    for i in range(1, number_of_customers + 1):
        customer = {
            "customer_id": f"CUST{i:05d}",
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "date_of_birth": fake.date_of_birth(
                minimum_age=18,
                maximum_age=85
            ).isoformat(),
            "country": random.choice(countries),
            "email": fake.email(),
            "signup_date": fake.date_between(
                start_date="-10y",
                end_date="today"
            ).isoformat(),
            "account_type": random.choice(account_types),
            "account_status": random.choice(account_statuses)
        }

        customers.append(customer)

    return customers


# --------------------------------------------------
# 3. Generate transactions
# --------------------------------------------------

def generate_transactions(number_of_transactions, customers):
    transactions = []

    currencies = ["EUR", "USD", "GBP", "CHF", "INR"]
    transaction_types = ["DEBIT", "CREDIT", "TRANSFER"]
    merchant_categories = [
        "Groceries",
        "Travel",
        "Shopping",
        "Restaurants",
        "Utilities",
        "Healthcare",
        "Entertainment"
    ]
    transaction_statuses = ["SUCCESS", "FAILED", "PENDING"]
    channels = ["ONLINE", "POS", "ATM", "BANK_TRANSFER"]

    customer_ids = [customer["customer_id"] for customer in customers]

    for i in range(1, number_of_transactions + 1):
        amount = Decimal(random.randint(100, 500000)) / 100

        transaction = {
            "transaction_id": f"TXN{i:07d}",
            "customer_id": random.choice(customer_ids),
            "transaction_timestamp": fake.date_time_between(
                start_date="-2y",
                end_date="now"
            ).isoformat(),
            "amount": f"{amount:.2f}",
            "currency": random.choice(currencies),
            "transaction_type": random.choice(transaction_types),
            "merchant_category": random.choice(merchant_categories),
            "transaction_status": random.choice(transaction_statuses),
            "channel": random.choice(channels)
        }

        transactions.append(transaction)

    return transactions


# --------------------------------------------------
# 4. Save records to CSV files
# --------------------------------------------------

def save_to_csv(records, filename):
    if not records:
        raise ValueError(f"No records to write to {filename}")

    output_path = RAW_DATA_DIR / filename

    with output_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=records[0].keys())
        writer.writeheader()
        writer.writerows(records)

    print(f"Created: {output_path}")


# --------------------------------------------------
# 5. Main execution
# --------------------------------------------------

def main():
    print("Starting NeoLedger data generation...")

    customers = generate_customers(NUM_CUSTOMERS)

    transactions = generate_transactions(
        NUM_TRANSACTIONS,
        customers
    )

    save_to_csv(customers, "customers.csv")
    save_to_csv(transactions, "transactions.csv")

    print("\nData generation completed!")
    print(f"Customers generated: {len(customers)}")
    print(f"Transactions generated: {len(transactions)}")


if __name__ == "__main__":
    main()