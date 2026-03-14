import pandas as pd
import random
import json
import os
from faker import Faker
from datetime import datetime, timedelta

fake = (Faker('pt_BR'))

output_dir = "/opt/airflow/data/landing"

def generate_data(output_dir):
    categories = {
        "Electronics": ["Smartphone XYZ", "Smart TV 55", "Tablet Pro"],
        "Computers": ["Dev Laptop", "Monitor 27", "Mechanical Keyboard"],
        "Accessories": ["Bluetooth Headphones", "Fast Charger", "Powerbank"],
        "Home": ["Robot Vacuum", "Espresso Machine", "Smart Bulb"]
    }

    products = []
    product_id_counter = 100

    for category, items in categories.items():
        for item in items:
            products.append({
                "product_id": f"PROD-{product_id_counter}",
                "product_name": item,
                "category": category,
                "unit_price": round(random.uniform(50.0, 5000.0), 2)
            })
            product_id_counter += 1

    df_products = pd.DataFrame(products)
    df_products.to_csv(f"{output_dir}/products.csv", index=False)
    print(f"[OK] products.csv generated with {len(products)} records.")

    return products


def generate_customers(output_dir, num_customers=100):
    customers = []
    
    for i in range(1, num_customers + 1):
        customers.append({
            "customer_id": f"CUST-{i:03d}",
            "customer_name": fake.name(),
            "state": fake.state_abbr(),
            "registration_date": fake.date_between(start_date='-2y', end_date='today').strftime('%Y-%m-%d')
        })

    df_customers = pd.DataFrame(customers)
    df_customers.to_csv(f"{output_dir}/customers.csv", index=False)
    print(f"[OK] customers.csv generated with {len(customers)} records.")

    return customers


def generate_sales(products, customers, output_dir, num_sales=500):
    sales = []
    status_list = ["Approved", "Delivered", "Canceled", "Awaiting Payment", "System Error"]

    for i in range(1, num_sales + 1):
        product = random.choice(products)
        customer = random.choice(customers)

        quantity = random.randint(1, 5)
        total_amount = product["unit_price"] * quantity

        sale_date = fake.date_time_between(start_date='-30d', end_date='now')
        date_str = sale_date.strftime('%Y-%m-%d %H:%M:%S')

        # insert random inconsistencies 

        if random.random() < 0.05: 
            total_amount = total_amount * -1  # 5% chance to create an negative total amount

        if random.random() < 0.10:  
            date_str = sale_date.strftime('%d/%m/%Y %H:%M')  # 10% chance to use a different date format

        sale_id = f"SALE-{i:04d}"
        if random.random() < 0.05:
            sale_id = None  # 5% chance to create a null sale_id


        sale = {
            "sale_id": sale_id,
            "customer_id": customer["customer_id"],
            "product_id": product["product_id"],
            "sale_date": date_str,
            "quantity": quantity,
            "total_amount": round(total_amount, 2),
            "status": random.choice(status_list)
        }

        sales.append(sale)

        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filename = f"sales_{timestamp}.json"

        with open(f"{output_dir}/{filename}", 'w', encoding='utf-8') as f:
            for sale in sales:
                f.write(json.dumps(sale, ensure_ascii=False) + '\n')
        
    print(f"[OK] {filename} generated with {len(sales)} records.")


def main():
    os.makedirs(output_dir, exist_ok=True)

    print("Starting data generation...")
    products = generate_data(output_dir)
    customers = generate_customers(output_dir)
    generate_sales(products, customers, output_dir)
    print("Process completed! Files are in the data/landing/ directory.")

if __name__ == "__main__":    
    main()
