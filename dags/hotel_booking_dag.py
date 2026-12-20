from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
import subprocess


def prepare_data():
    subprocess.run(
        ["python", "/opt/airflow/scripts/prepare_data.py"],
        check=True,
    )
    
def enrich_data():
    subprocess.run(
        ["python", "/opt/airflow/scripts/enrich_data.py"],
        check=True,
    )

def booking_duration_analysis():
    subprocess.run(
        ["python", "/opt/airflow/scripts/1_booking_duration.py"],
        check=True,
    )

def cancellation_analysis():
    subprocess.run(
        ["python", "/opt/airflow/scripts/2_cancellation.py"],
        check=True,
    )

def lead_time_analysis():
    subprocess.run(
        ["python", "/opt/airflow/scripts/3_lead_time.py"],
        check=True,
    )

def revenue_analysis():
    subprocess.run(
        ["python", "/opt/airflow/scripts/4_revenue.py"],
        check=True,
    )

def repeat_guest_analysis():
    subprocess.run(
        ["python", "/opt/airflow/scripts/5_important_guest.py"],
        check=True,
    )

def occupancy_analysis():
    subprocess.run(
        ["python", "/opt/airflow/scripts/6_occupancy.py"],
        check=True,
    )

def validate_results():
    output_dir = "/opt/airflow/output"

    results = {
        "Запрос 1 - Длительность бронирования": [
            "booking_duration/max_month",
            "booking_duration/min_month",
            "booking_duration/monthly_average",
            "booking_duration/by_room_type_average"
        ],
        "Запрос 2 — Отмены бронирований": [
            "cancellation_analysis/top_3_months"
        ],
        "Запрос 3 — Lead Time": [
            "lead_time_analysis/monthly_lead_time",
            "lead_time_analysis/segment_lead_time"
        ],
        "Запрос 4 — Выручка": [
            "revenue_analysis"
        ],
        "Запрос 5 — Постоянные гости": [
            "repeat_guest_analysis/total_stats",
            "repeat_guest_analysis/top_5_bookings",
            "repeat_guest_analysis/top_5_stats"
        ],
        "Запрос 6 — Загрузка отеля": [
            "occupancy_analysis/date_stats",
            "occupancy_analysis/daily_occupancy",
            "occupancy_analysis/occupancy_stats",
            "occupancy_analysis/top_5_max_occupancy",
            "occupancy_analysis/top_5_min_occupancy"
        ]
    }

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName("ValidateResults")
        .getOrCreate()
    )

    failed_queries = []

    for query, paths in results.items():
        for path in paths:
            try:
                result = spark.read.parquet(
                    f"{output_dir}/{path}"
                )

                if result.isEmpty():
                    failed_queries.append(query)
                    print(f"{query}: результат {path} пустой")

            except Exception:
                failed_queries.append(query)
                print(f"{query}: результат {path} отсутствует или не читается: {error}")

    spark.stop()

    if failed_queries:
        failed_queries = list(set(failed_queries))
        raise ValueError(
            "Не пройдена проверка запросов: "
            + ", ".join(failed_queries)
        )

    print("Все аналитические запросы вернули непустые результаты.")

def finish_dag(**context):
    dag_run = context["dag_run"]

    required_tasks = [
        "prepare_data",
        "enrich_data",
        "booking_duration_analysis",
        "cancellation_analysis",
        "lead_time_analysis",
        "revenue_analysis",
        "repeat_guest_analysis",
        "occupancy_analysis",
        "validate_results",
    ]

    task_instances = dag_run.get_task_instances()

    failed_tasks = [
        task.task_id
        for task in task_instances
        if task.task_id in required_tasks and task.state != "success"
    ]

    if failed_tasks:
        message = (
            "DAG завершился с ошибкой. "
            f"Проблемные задачи: {', '.join(failed_tasks)}"
        )
        print(message)
        raise ValueError(message)

    print("DAG успешно выполнен! Все задачи завершились успешно.")
    
with DAG(
    dag_id="hotel_booking_analytics",
    description="Daily hotel booking analytics using PySpark",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["hotel", "pyspark", "analytics"],
) as dag:

    prepare_task = PythonOperator(
        task_id="prepare_data",
        python_callable=prepare_data,
    )
    
    enrich_task = PythonOperator(
        task_id="enrich_data",
        python_callable=enrich_data,
    )

    prepare_task >> enrich_task
    
    duration_task = PythonOperator(
        task_id="booking_duration_analysis",
        python_callable=booking_duration_analysis,
    )

    enrich_task >> duration_task
    
    cancellation_task = PythonOperator(
        task_id="cancellation_analysis",
        python_callable=cancellation_analysis,
    )

    enrich_task >> cancellation_task

    lead_time_task = PythonOperator(
        task_id="lead_time_analysis",
        python_callable=lead_time_analysis,
    )

    enrich_task >> lead_time_task

    revenue_task = PythonOperator(
        task_id="revenue_analysis",
        python_callable=revenue_analysis,
    )
    enrich_task >> revenue_task
    
    repeat_guest_task = PythonOperator(
        task_id="repeat_guest_analysis",
        python_callable=repeat_guest_analysis,
    )
    
    enrich_task >> repeat_guest_task
    
    occupancy_task = PythonOperator(
        task_id="occupancy_analysis",
        python_callable=occupancy_analysis,
    )
    enrich_task >> occupancy_task
    
    validate_task = PythonOperator(
        task_id="validate_results",
        python_callable=validate_results,
    )

    [
        duration_task,
        cancellation_task,
        lead_time_task,
        revenue_task,
        repeat_guest_task,
        occupancy_task
    ] >> validate_task
    
    finish_task = PythonOperator(
        task_id="finish_dag",
        python_callable=finish_dag,
        trigger_rule="all_done",
    )

    validate_task >> finish_task
