from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.trigger import CronTriggerTimetable

@dag(
    dag_id="cron_dag",
    start_date=datetime(2026, 12, 28,tz = "UTC"),
    schedule =CronTriggerTimetable("0 16 * * 1-5", timezone="UTC"), # This cron expression will run the DAG every weekday at midnight
    end_date=datetime(2026, 12, 31,tz = "UTC"),
    is_paused_upon_creation = False,
    catchup=True
)
def cron_dag():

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
cron_dag()