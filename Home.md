
import google.auth
from google.cloud import bigquery
import time
from pprint import pprint
from airflow.contrib.operators import bigquery_operator
from airflow.contrib.operators import bigquery_get_data
from airflow.operators.python_operator import PythonOperator
from airflow import DAG
from airflow.utils.dates import days_ago
import pandas as pd
import os
import airflow
args = {
    'owner': 'airflow',
}

credentials, your_project_id = google.auth.default(
    scopes=["https://www.googleapis.com/auth/cloud-platform"]
)

bqclient = bigquery.Client(credentials=credentials, project=your_project_id,)
table = bigquery.TableReference.from_string(
    "praxis-electron-300812.testcomposer.composer_dag_data"
)
with airflow.DAG(
        'json_test2',
        default_args=args,
        # Not scheduled, trigger only
        schedule_interval=None,
        start_date=days_ago(2),
        template_searchpath=['/home/airflow/gcs/data/SQL/']) as dag:


        # Print the dag_run's configuration, which includes information about the
        # Cloud Storage object change.
        def read_csv_file(file_path):
            if os.path.exists(file_path):
                return pd.read_csv(file_path)


        def task_creator(df,task_dependency=None):
            task_name = ''
            task_dict = {}
            for index, row in df.iterrows():
                if index == 0:
                    dag_seq = row['dagseq']
                    task_seq = int(row['no'])
                    task_name = 'task_name_'+str(task_seq)
                    task_dict[task_seq] = task_name
                    print("0: task_name -->"+task_name)
        
                    task_dependency = task_name
                    battery_data_quality = bigquery_operator.BigQueryOperator(
                         task_id=task_name,
                         sql='SP1.sql',
                         destination_dataset_table='project-name.DataSetName.TableName${{ds_nodash}}',
                         write_disposition='WRITE_TRUNCATE', 
                         use_legacy_sql=False,
                         dag=dag
                    )
                    print(task_dict)
                else:
                    task_seq = int(row['no'])
                    task_name = 'task_name_'+str(task_seq)
                    print("task_name -->"+task_name)
                    task_dict[task_seq] = task_name
                    print(task_dict)
                    print(row['seq'])
                    dep_task_name = task_dict[int(row['seq'])]
                    print("dep_task_name --> "+dep_task_name)
                    battery_data_quality = bigquery_operator.BigQueryOperator(
                         task_id=task_name,
                         sql='SP1.sql',
                         destination_dataset_table='project-name.DataSetName.TableName${{ds_nodash}}',
                         write_disposition='WRITE_TRUNCATE', 
                         use_legacy_sql=False,
                         dag=dag
                    )
                    task_dependency = dep_task_name + " >>> " + task_name
                
                    print(task_dependency)
            print(task_dependency)
        df = read_csv_file("/home/airflow/gcs/data/last_execution.csv")
        print(df.columns.values)
        task_creator(df)