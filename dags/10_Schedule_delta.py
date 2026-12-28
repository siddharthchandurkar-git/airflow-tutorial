from datetime import timedelta

from airflow.sdk import dag, task
from pendulum import datetime, duration
from airflow.timetables.trigger import DeltaTriggerTimetable

@dag(
    dag_id="delta_dag",
    start_date=datetime(2026, 12, 28,tz = "UTC"),
    schedule =DeltaTriggerTimetable(duration(days=3)), # This will run the DAG every 3 days
    end_date=datetime(2026, 12, 31,tz = "UTC"),
    is_paused_upon_creation = False,
    catchup=True
)
def delta_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("This is the third task") 

    #Defining Task Dependencies
    first = first_task()
    second = second_task()  
    third = third_task()

    first >> second >> third
# Instant -  Initiating the DAG
delta_dag()