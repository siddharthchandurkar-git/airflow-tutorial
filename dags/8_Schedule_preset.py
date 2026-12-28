from airflow.sdk import dag, task
from pendulum import datetime

@dag(
    dag_id="preset_dag",
    start_date=datetime(2024, 12, 28,tz = "UTC"),
    schedule ="@daily",
    is_paused_upon_creation = False
)
def preset_dag():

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
preset_dag()