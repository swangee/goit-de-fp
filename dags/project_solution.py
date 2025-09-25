from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.timezone import datetime
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 8, 4, 0, 0),
}

# Визначення DAG
with DAG(
        'ylebediev_project_solution',
        default_args=default_args,
        schedule_interval=None,  # DAG не має запланованого інтервалу виконання
        catchup=False,  # Вимкнути запуск пропущених задач
        tags=["ylebediev"]  # Теги для класифікації DAG
) as dag:
    landing_to_bronze = SparkSubmitOperator(
        task_id='landing_to_bronze',
        conn_id="spark",
        application="/opt/airflow/spark-apps/task2/landing_to_bronze.py",
        dag=dag
    )
    bronze_to_silver = SparkSubmitOperator(
        task_id='bronze_to_silver',
        conn_id="spark",
        application="/opt/airflow/spark-apps/task2/bronze_to_silver.py",
        dag=dag
    )
    silver_to_gold = SparkSubmitOperator(
        task_id='silver_to_gold',
        conn_id="spark",
        application="/opt/airflow/spark-apps/task2/silver_to_gold.py",
        dag=dag
    )

    landing_to_bronze >> bronze_to_silver >> silver_to_gold
