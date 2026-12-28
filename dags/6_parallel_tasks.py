from airflow.sdk import dag, task

@dag(
    dag_id="parallel_dag",
)
def parallel_dag():

    @task.python
    def extract_data_task(**kwargs):
        print("Extracting Data....")
        ti = kwargs['ti']
        extracted_data_dict = {"api_extracted_data":[1,2,3],
                               "db_extracted_data":[4,5,6],
                               "s3_extracted_data":[7,8,9]}
        ti.xcom_push(key='return_value', value=extracted_data_dict)

    @task.python
    def transform_task_api(**kwargs):
        ti = kwargs['ti']
        api_extracted_data = ti.xcom_pull(task_ids='extract_data_task', key='return_value')['api_extracted_data']
        transformed_api_data = [x*2 for x in api_extracted_data]
        ti.xcom_push(key='return_value', value=transformed_api_data)

    @task.python
    def transform_task_db(**kwargs):
        ti = kwargs['ti']
        db_extracted_data = ti.xcom_pull(task_ids='extract_data_task', key='return_value')['db_extracted_data']
        transformed_db_data = [x*2 for x in db_extracted_data]
        ti.xcom_push(key='return_value', value=transformed_db_data)

    @task.python
    def transform_task_s3(**kwargs):
        ti = kwargs['ti']
        s3_extracted_data = ti.xcom_pull(task_ids='extract_data_task', key='return_value')['s3_extracted_data']
        transformed_s3_data = [x*2 for x in s3_extracted_data]
        ti.xcom_push(key='return_value', value=transformed_s3_data)

    @task.bash
    def load_task(**kwargs):
        print("Loading data to destination....")
        api_data = kwargs['ti'].xcom_pull(task_ids='transform_task_api', key='return_value')
        db_data = kwargs['ti'].xcom_pull(task_ids='transform_task_db', key='return_value')
        s3_data = kwargs['ti'].xcom_pull(task_ids='transform_task_s3', key='return_value')

        return f"echo 'Loaded Data: {api_data}, {db_data}, {s3_data}'"  
      
    #Defining Task Dependencies
    extract = extract_data_task()
    transform_api = transform_task_api()    
    transform_db = transform_task_db()
    transform_s3 = transform_task_s3()
    load = load_task()

    extract >> [transform_api, transform_db, transform_s3] >> load
# Instant -  Initiating the DAG
parallel_dag()