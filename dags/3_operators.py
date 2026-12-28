from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator

@dag(
    dag_id="Bash_dag",
)
def bash_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.bash
    def run_after_loop():
        return "echo https://airflow.apache.org/"

    bash_task_old_way = BashOperator(
        task_id="bash_task_old_way",
        bash_command="echo https://airflow.apache.org/"
    )

    #Defining Task Dependencies
    first = first_task()
    second = second_task()  
    third = run_after_loop()
    
    first >> second >> third >> bash_task_old_way
# Instant -  Initiating the DAG
bash_dag()