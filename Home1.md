`import google.auth
from google.cloud import bigquery
import time
from pprint import pprint
from airflow.contrib.operators import bigquery_operator
from airflow.contrib.operators import bigquery_get_data
from airflow.operators.python_operator import PythonOperator
from airflow import DAG
from airflow.utils.dates import days_ago
import pandas as pd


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


dag = DAG(
    dag_id='example_yy_operator',
    default_args=args,
    schedule_interval=None,
    start_date=days_ago(2),
    template_searchpath=['/home/airflow/gcs/data/SQL/'],
    tags=['example'],
)

get_data = bigquery_get_data.BigQueryGetDataOperator(
      task_id='get_data_from_bq',
      dataset_id='testcomposer',
      table_id='composer_dag_data',
      max_results='100',
      dag=dag
      )

def process_data_from_bq(**kwargs):
      ti = kwargs['ti']
      bq_data = ti.xcom_pull(task_ids='get_data_from_bq')
      # Now bq_data here would have your data in Python list
      print(bq_data)
      credentials, your_project_id = google.auth.default(
            scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )
        
      bqclient = bigquery.Client(credentials=credentials, project=your_project_id,)
      table = bigquery.TableReference.from_string(
            "praxis-electron-300812.testcomposer.composer_dag_data"
      )
      rows = bqclient.list_rows(
          table,
          selected_fields=[
              bigquery.SchemaField("no", "STRING"),
              bigquery.SchemaField("name", "STRING"),
              bigquery.SchemaField("dependency", "STRING"),
              bigquery.SchemaField("seq", "STRING"),
              bigquery.SchemaField("dagseq", "STRING"),]
      )
      df = rows.to_dataframe()
      df.to_csv('/home/airflow/gcs/data/last_execution.csv') 


process_data = PythonOperator(
      task_id='process_data_from_bq',
      python_callable=process_data_from_bq,
      provide_context=True,
      dag=dag
      )

get_data >> process_data`