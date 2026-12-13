import csv
import io
import os
import random
import sys
from datetime import datetime, timedelta
import boto3
from botocore.client import Config

# Minio
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
BUCKET_RAW = "raw"

# Справочник товаров:
# (id, название, категория, базовая_цена, штук_в_коробке, тип_поставщика, базовый_запас_на_день)
PRODUCTS = [
    ("P001", "Молоко 3.2% 1л", "Молочные продукты", 85.0, 12, "Прямой поставщик (Завод)", 60),
    ("P002", "Хлеб Нарезной", "Выпечка", 55.0, 10, "Прямой поставщик (Хлебозавод)", 50),
    ("P003", "Яйцо куриное С0 10шт", "Молочные продукты", 110.0, 20, "РЦ (Распределительный центр)", 45),
    ("P004", "Бананы 1кг", "Фрукты и овощи", 130.0, 15, "РЦ (Распределительный центр)", 40),
    ("P005", "Куриные ножки 1кг", "Мясо", 380.0, 8, "Прямой поставщик (Птицефабрика)", 30),
    ("P006", "Кофе в зернах 250г", "Бакалея", 450.0, 6, "РЦ (Распределительный центр)", 25),
    ("P007", "Сыр Тильзитер 200г", "Молочные продукты", 210.0, 12, "РЦ (Распределительный центр)", 35),
    ("P008", "Шоколад молочный", "Сладости", 95.0, 24, "РЦ (Распределительный центр)", 50),
    ("P009", "Вода питьевая 1.5л", "Напитки", 45.0, 6, "РЦ (Распределительный центр)", 80),
    ("P010", "Масло сливочное 180г", "Молочные продукты", 180.0, 16, "РЦ (Распределительный центр)", 35),
]

STORES = ["STORE_01", "STORE_02", "STORE_03", "STORE_04", "STORE_05"]


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_buckets_exist(s3_client, bucket_names):
    existing = [b["Name"] for b in s3_client.list_buckets().get("Buckets", [])]
    for name in bucket_names:
        if name not in existing:
            s3_client.create_bucket(Bucket=name)
            print(f"Бакет '{name}' создан.")


def inject_dirty_data(row):
    """С вероятностью ~2.5% портит чек для проверки Data Quality в Spark."""
    if random.random() > 0.025:
        return row

    error_type = random.choice(["negative_price", "null_product", "huge_qty", "zero_price"])
    if error_type == "negative_price":
        row["price"] = -abs(row["price"])
    elif error_type == "zero_price":
        row["price"] = 0.0
    elif error_type == "null_product":
        row["product_id"] = ""
    elif error_type == "huge_qty":
        row["quantity"] = random.randint(500, 1000)

    return row


def generate_day_data(target_date: datetime, base_receipts_per_store=120):
    """Генерирует чеки за день и финальные остатки товаров на полках."""
    sales_records = []
    stock_records = []

    is_weekend = target_date.weekday() >= 4  # Пт, Сб, Вс
    volume_multiplier = 1.35 if is_weekend else 1.0

    for store_id in STORES:
        current_stock = {
            p[0]: int(p[6] * random.uniform(0.7, 1.2)) for p in PRODUCTS
        }

        num_receipts = int(base_receipts_per_store * volume_multiplier * random.uniform(0.9, 1.1))

        for r_idx in range(num_receipts):
            receipt_id = f"REC-{target_date.strftime('%Y%m%d')}-{store_id}-{r_idx:04d}"
            sale_time = target_date.replace(
                hour=random.randint(8, 22),
                minute=random.randint(0, 59),
                second=random.randint(0, 59)
            )

            basket = random.sample(PRODUCTS, k=random.randint(1, 4))

            for prod_id, prod_name, category, base_price, box_qty, supplier, _ in basket:
                available = current_stock[prod_id]
                if available <= 0:
                    continue

                desired_qty = random.randint(1, 3)
                actual_qty = min(desired_qty, available)
                current_stock[prod_id] -= actual_qty

                is_promo = 1 if random.random() < 0.15 else 0
                price = round(base_price * 0.8, 2) if is_promo else base_price

                row = {
                    "receipt_id": receipt_id,
                    "sale_timestamp": sale_time.strftime("%Y-%m-%d %H:%M:%S"),
                    "store_id": store_id,
                    "product_id": prod_id,
                    "product_name": prod_name,
                    "category": category,
                    "quantity": actual_qty,
                    "price": price,
                    "is_promo": is_promo,
                }

                sales_records.append(inject_dirty_data(row))

        for prod_id, prod_name, category, _, box_qty, supplier, _ in PRODUCTS:
            stock_records.append({
                "snapshot_date": target_date.strftime("%Y-%m-%d"),
                "store_id": store_id,
                "product_id": prod_id,
                "product_name": prod_name,
                "ending_stock": current_stock[prod_id],
                "box_qty": box_qty,
                "supplier_type": supplier
            })

    return sales_records, stock_records


def upload_csv_to_minio(s3_client, records, bucket, key):
    if not records:
        return
    csv_buffer = io.StringIO()
    writer = csv.DictWriter(csv_buffer, fieldnames=list(records[0].keys()))
    writer.writeheader()
    writer.writerows(records)

    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=csv_buffer.getvalue().encode("utf-8"),
        ContentType="text/csv"
    )
    print(f"Загружено: s3://{bucket}/{key} (строк: {len(records)})")


def run_for_date(date_str: str):
    """Точка входа для вызова из Airflow на конкретную дату (YYYY-MM-DD)."""
    s3 = get_s3_client()
    ensure_buckets_exist(s3, [BUCKET_RAW, "quarantine"])
    dt = datetime.strptime(date_str, "%Y-%m-%d")
    sales, stocks = generate_day_data(dt, base_receipts_per_store=120)
    upload_csv_to_minio(s3, sales, BUCKET_RAW, f"sales/sales_{date_str}.csv")
    upload_csv_to_minio(s3, stocks, BUCKET_RAW, f"stocks/stock_{date_str}.csv")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        # Запуск на конкретную дату из аргумента командной строки
        run_for_date(sys.argv[1])
    else:
        # Первичная генерация истории за последние 14 дней
        s3 = get_s3_client()
        ensure_buckets_exist(s3, [BUCKET_RAW, "quarantine"])
        today = datetime.now()
        for days_ago in range(14, 0, -1):
            dt = today - timedelta(days=days_ago)
            run_for_date(dt.strftime("%Y-%m-%d"))
