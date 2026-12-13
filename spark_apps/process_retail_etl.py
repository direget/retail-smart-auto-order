import sys
import math
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

# Параметры подключений
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

CH_URL = "jdbc:clickhouse://clickhouse:8123/retail_dwh"
CH_PROPERTIES = {
    "user": "admin",
    "password": "clickhouse_pass",
    "driver": "com.clickhouse.jdbc.ClickHouseDriver"
}


def create_spark_session():
    return (
        SparkSession.builder
        .appName("RetailAutoOrderETL")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def process_date(spark, target_date_str: str):
    target_dt = datetime.strptime(target_date_str, "%Y-%m-%d")
    next_dt = target_dt + timedelta(days=1)
    next_date_str = next_dt.strftime("%Y-%m-%d")

    print(f"=== Запуск обработки за дату: {target_date_str} ===")

    # Читаем сырые чеки за целевую дату из MinIO
    sales_path = f"s3a://raw/sales/sales_{target_date_str}.csv"
    raw_sales_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(sales_path)
    )

    total_rows = raw_sales_df.count()

    # DQ проверки и разделение потоков
    # Определяем причину брака для каждой строки
    checked_df = raw_sales_df.withColumn(
        "error_reason",
        F.when(F.col("product_id").isNull() | (F.trim(F.col("product_id")) == ""), "MISSING_PRODUCT_ID")
        .when(F.col("price").isNull() | (F.col("price") <= 0), "INVALID_PRICE_LE_ZERO")
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "INVALID_QTY_LE_ZERO")
        .when(F.col("quantity") > 50, "ANOMALY_HUGE_QTY")
        .otherwise(F.lit(None))
    )

    valid_sales_df = checked_df.filter(F.col("error_reason").isNull()).drop("error_reason")
    quarantine_df = checked_df.filter(F.col("error_reason").isNotNull())

    valid_rows = valid_sales_df.count()
    quarantine_rows = quarantine_df.count()
    error_rate = round((quarantine_rows / total_rows * 100), 2) if total_rows > 0 else 0.0

    print(f"DQ Итоги: Всего={total_rows}, Валидных={valid_rows}, Карантин={quarantine_rows} ({error_rate}%)")

    # Сохраняем бракованные строки в бакет quarantine
    if quarantine_rows > 0:
        quarantine_out = f"s3a://quarantine/quarantine_{target_date_str}"
        quarantine_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(quarantine_out)
        print(f"Бракованные записи сохранены в {quarantine_out}")

    # Подготавливаем витрину sales_fact для ClickHouse
    sales_fact_df = (
        valid_sales_df
        .withColumn("sale_date", F.to_date(F.lit(target_date_str)))
        .withColumn("sale_timestamp", F.to_timestamp(F.col("sale_timestamp")))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("revenue", F.round(F.col("quantity") * F.col("price"), 2))
        .withColumn("is_promo", F.col("is_promo").cast("int"))
        .select(
            "sale_date", "receipt_id", "sale_timestamp", "store_id",
            "product_id", "product_name", "category", "quantity",
            "price", "revenue", "is_promo"
        )
    )

    # Расчет умного автозаказа на завтра
    # Читаем все доступные файлы чеков для расчета скользящего среднего за последние 7 дней
    history_start_str = (target_dt - timedelta(days=6)).strftime("%Y-%m-%d")
    all_sales_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("s3a://raw/sales/*.csv")
        .filter(
            (F.col("product_id").isNotNull()) &
            (F.trim(F.col("product_id")) != "") &
            (F.col("price") > 0) &
            (F.col("quantity") > 0) &
            (F.col("quantity") <= 50)
        )
        .withColumn("s_date", F.to_date(F.col("sale_timestamp")))
        .filter((F.col("s_date") >= F.lit(history_start_str)) & (F.col("s_date") <= F.lit(target_date_str)))
    )

    # Считаем средние дневные продажи по каждому магазину и товару за окно в 7 дней
    daily_agg = (
        all_sales_df
        .groupBy("store_id", "product_id", "category", "s_date")
        .agg(F.sum("quantity").alias("daily_qty"))
    )

    avg_sales_df = (
        daily_agg
        .groupBy("store_id", "product_id", "category")
        .agg(F.round(F.avg("daily_qty"), 2).alias("avg_daily_sales"))
    )

    # Читаем вечерние остатки за целевую дату
    stocks_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(f"s3a://raw/stocks/stock_{target_date_str}.csv")
    )

    # Коэффициент спроса на завтра: в Пт, Сб, Вс (weekday >= 4) спрос выше на 35%
    weekend_mult = 1.35 if next_dt.weekday() >= 4 else 1.0
    safety_stock_mult = 1.15  # +15% страховой запас от упущенной выгоды

    # UDF для округления потребности вверх до целых коробок
    calc_boxes_udf = F.udf(
        lambda units, box_qty: int(math.ceil(units / box_qty)) if units > 0 and box_qty > 0 else 0,
        IntegerType()
    )

    order_plan_df = (
        stocks_df.alias("st")
        .join(avg_sales_df.alias("avg"), on=["store_id", "product_id"], how="left")
        .fillna({"avg_daily_sales": 5.0, "category": "Прочее"})
        .withColumn("calculation_date", F.to_date(F.lit(target_date_str)))
        .withColumn("target_order_date", F.to_date(F.lit(next_date_str)))
        # Прогноз спроса на завтра
        .withColumn("predicted_demand", F.ceil(F.col("avg_daily_sales") * F.lit(weekend_mult)).cast("int"))
        # Целевой запас с учетом страхового буфера (+15%)
        .withColumn("target_stock", F.ceil(F.col("predicted_demand") * F.lit(safety_stock_mult)).cast("int"))
        # Сколько штук не хватает с учетом вечернего остатка
        .withColumn(
            "raw_need_units",
            F.when(F.col("target_stock") > F.col("ending_stock"), F.col("target_stock") - F.col("ending_stock"))
            .otherwise(F.lit(0))
        )
        # Округляем заказ до целых коробок
        .withColumn("recommended_boxes", calc_boxes_udf(F.col("raw_need_units"), F.col("box_qty")))
        .withColumn("recommended_units", (F.col("recommended_boxes") * F.col("box_qty")).cast("int"))
        # Флаг Out-of-Stock (полка пустая к вечеру)
        .withColumn("is_out_of_stock", F.when(F.col("ending_stock") == 0, F.lit(1)).otherwise(F.lit(0)))
        .select(
            "calculation_date", "target_order_date", "store_id", "product_id",
            "product_name", "category", "supplier_type", "avg_daily_sales",
            "predicted_demand", F.col("ending_stock").cast("int"), F.col("box_qty").cast("int"),
            "recommended_units", "recommended_boxes", "is_out_of_stock"
        )
    )

    # Записываем результат в ClickHouse
    print("Запись очищенных фактов продаж в ClickHouse (sales_fact)...")
    sales_fact_df.write.jdbc(url=CH_URL, table="sales_fact", mode="append", properties=CH_PROPERTIES)

    print("Запись ведомости автозаказа в ClickHouse (auto_order_plan)...")
    order_plan_df.write.jdbc(url=CH_URL, table="auto_order_plan", mode="append", properties=CH_PROPERTIES)

    # Записываем DQ-метрики
    dq_df = spark.createDataFrame(
        [(target_date_str, int(total_rows), int(valid_rows), int(quarantine_rows), float(error_rate))],
        ["process_date_str", "total_rows", "valid_rows", "quarantine_rows", "error_rate_pct"]
    ).withColumn("process_date", F.to_date(F.col("process_date_str"))).select(
        "process_date", "total_rows", "valid_rows", "quarantine_rows", "error_rate_pct"
    )
    dq_df.write.jdbc(url=CH_URL, table="dq_metrics", mode="append", properties=CH_PROPERTIES)

    print(f"=== Обработка за {target_date_str} успешно завершена! ===")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Укажите дату в формате YYYY-MM-DD")
        sys.exit(1)

    target_date = sys.argv[1]
    spark_session = create_spark_session()
    spark_session.sparkContext.setLogLevel("WARN")
    try:
        process_date(spark_session, target_date)
    finally:
        spark_session.stop()
