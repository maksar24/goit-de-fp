from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="batch_datalake_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    landing = BashOperator(
        task_id="landing_to_bronze",
        bash_command="python /opt/airflow/dags/landing_to_bronze.py"
    )

    bronze = BashOperator(
        task_id="bronze_to_silver",
        bash_command="python /opt/airflow/dags/bronze_to_silver.py"
    )

    silver = BashOperator(
        task_id="silver_to_gold",
        bash_command="python /opt/airflow/dags/silver_to_gold.py"
    )

    landing >> bronze >> silver