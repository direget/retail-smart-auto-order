from datetime import datetime, timedelta
import clickhouse_connect
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator

default_args = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

def evaluate_dq_metrics(**context):
    """Проверяет процент брака в ClickHouse и выбирает ветку выполнения."""
    execution_date = context["ds"]
    client = clickhouse_connect.get_client(
        host="clickhouse",
        port=8123,
        username="admin",
        password="clickhouse_pass",
        database="retail_dwh",
    )
    query = f"SELECT error_rate_pct FROM dq_metrics WHERE process_date = '{execution_date}' LIMIT 1"
    result = client.query(query).result_rows

    if not result:
        print(f"Нет данных DQ за {execution_date}, переходим в ветку тревоги.")
        return "alert_high_error_rate"

    error_rate = float(result[0][0])
    print(f"Процент бракованных чеков за {execution_date}: {error_rate}%")

    if error_rate > 5.0:
        return "alert_high_error_rate"
    return "notify_order_ready"

with DAG(
    dag_id="retail_smart_auto_order",
    default_args=default_args,
    description="Ежедневный пайплайн автозаказа: генерация, Spark DQ + прогноз, контроль качества",
    schedule_interval="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["retail", "spark", "dq", "auto-order"],
) as dag:

    # Генерация чеков и остатков за дату запуска DAG
    t1_generate = BashOperator(
        task_id="generate_daily_data",
        bash_command="python /opt/airflow/scripts/generate_retail_data.py {{ ds }}",
    )

    # Обработка в Spark: DQ-проверки, карантин и расчет автозаказа в ClickHouse
    t2_spark_etl = BashOperator(
        task_id="spark_dq_and_forecast",
        bash_command=(
            "docker exec spark-master /opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "--conf spark.jars.ivy=/tmp/.ivy2 "
            "--packages org.apache.hadoop:hadoop-aws:3.3.4,com.clickhouse:clickhouse-jdbc:0.6.4 "
            "/opt/spark/apps/process_retail_etl.py {{ ds }}"
        ),
    )

    # Ветвление по результатам Data Quality из ClickHouse
    t3_dq_branch = BranchPythonOperator(
        task_id="check_data_quality",
        python_callable=evaluate_dq_metrics,
    )

    # Завершение: витрина автозаказа готова
    t4_success = BashOperator(
        task_id="notify_order_ready",
        bash_command='echo "УСПЕХ: Ведомость автозаказа за {{ ds }} сформирована и прошла DQ-контроль!"',
    )

    # Обратить внимание при высоком браке (> 5%)
    t4_alert = BashOperator(
        task_id="alert_high_error_rate",
        bash_command='echo "ТРЕВОГА: Превышен порог аномалий (>5%) за {{ ds }}! Проверьте бакет quarantine в MinIO."',
    )

    t1_generate >> t2_spark_etl >> t3_dq_branch >> [t4_success, t4_alert]
