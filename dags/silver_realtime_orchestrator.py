# """Airflow DAG for silver real-time transformation."""

# from datetime import timedelta
# import pendulum
# from airflow import DAG
# from airflow.operators.python import PythonOperator

# from module.silver_realtime_transformation import transform_silver_realtime

# with DAG(
#     "silver_realtime_transformation",
#     schedule_interval="0 * * * *",
#     start_date=pendulum.datetime(2026, 1, 1, tz="Australia/Sydney"),
#     catchup=False,
#     dagrun_timeout=timedelta(minutes=60),
# ) as dag:

#     silver_realtime_transformation_task = PythonOperator(
#         task_id="silver_realtime_transformation",
#         python_callable=transform_silver_realtime,
#     )