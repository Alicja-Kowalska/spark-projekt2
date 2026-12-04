#!/usr/bin/env python3

import argparse
import csv
import os
import random
import uuid
from datetime import datetime, timedelta


COUNTRIES_CITIES = {
    "Afghanistan": ["Kabul", "Herat"],
    "Poland": ["Warsaw", "Poznan", "Krakow"],
    "Italy": ["Rome", "Milan"],
    "Japan": ["Tokyo", "Osaka"],
}

CUISINES = [
    "Italian", "Chinese", "Mexican", "Polish", "Indian",
    "Japanese", "American", "Greek", "French", "Thai"
]

PAYMENT_TYPES = ["Cash", "Card", "Online"]
STATUSES = ["Completed", "Cancelled", "Pending"]


def generate_data(output_dir: str, num_restaurants: int = 30, num_orders: int = 600, seed: int = 42):
    rng = random.Random(seed)
    ds1_dir = os.path.join(output_dir, "datasource1")
    ds4_dir = os.path.join(output_dir, "datasource4")
    os.makedirs(ds1_dir, exist_ok=True)
    os.makedirs(ds4_dir, exist_ok=True)

    restaurants = []
    countries = list(COUNTRIES_CITIES.keys())
    for i in range(num_restaurants):
        country = rng.choice(countries)
        city = rng.choice(COUNTRIES_CITIES[country])
        cuisine = rng.choice(CUISINES)
        r_id = str(uuid.UUID(int=rng.getrandbits(128), version=4))
        restaurants.append({
            "restaurant_id": r_id,
            "name": f"Restaurant_{i+1}_{cuisine}",
            "city": city,
            "country": country,
            "cuisine": cuisine,
        })

    restaurants_csv = os.path.join(ds4_dir, "restaurants.csv")
    with open(restaurants_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f, fieldnames=["restaurant_id", "name", "city", "country", "cuisine"]
        )
        writer.writeheader()
        writer.writerows(restaurants)

    base_dt = datetime(2023, 1, 1, 8, 0)
    orders_csv = os.path.join(ds1_dir, "orders.csv")
    with open(orders_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "order_id",
                "restaurant_id",
                "order_date",
                "items_count",
                "total_price_usd",
                "payment_type",
                "status",
            ],
        )
        writer.writeheader()
        for _ in range(num_orders):
            rest = rng.choice(restaurants)
            dt = base_dt + timedelta(
                days=rng.randint(0, 729),
                hours=rng.randint(0, 23),
                minutes=rng.randint(0, 59),
            )
            items = rng.randint(1, 8)
            price = round(rng.uniform(12.0, 180.0), 2)
            writer.writerow({
                "order_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
                "restaurant_id": rest["restaurant_id"],
                "order_date": dt.strftime("%Y-%m-%dT%H:%M"),
                "items_count": items,
                "total_price_usd": price,
                "payment_type": rng.choice(PAYMENT_TYPES),
                "status": rng.choices(STATUSES, weights=[0.6, 0.25, 0.15])[0],
            })

    print(f"Wygenerowano dane testowe w: {os.path.abspath(output_dir)}")
    print(f" - {restaurants_csv} ({num_restaurants} wierszy)")
    print(f" - {orders_csv} ({num_orders} wierszy)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generator danych testowych dla Zestawu 15")
    parser.add_argument("--output-dir", default="./sample_data", help="Katalog wyjściowy")
    parser.add_argument("--restaurants", type=int, default=30, help="Liczba restauracji")
    parser.add_argument("--orders", type=int, default=600, help="Liczba zamówień")
    args = parser.parse_args()
    generate_data(args.output_dir, args.restaurants, args.orders)
