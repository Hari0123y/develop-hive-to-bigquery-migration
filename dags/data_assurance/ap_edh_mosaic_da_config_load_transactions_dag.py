#1. Import python modules which are compatible with the Airflow version 2.2.3
import json
import requests
import datetime
from airflow.providers.google.cloud.operators.dataproc import  DataprocCreateClusterOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocDeleteClusterOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.python import PythonOperator
from airflow.operators import bash_operator
from airflow.utils import trigger_rule
from airflow.utils import state
from airflow.exceptions import AirflowFailException
from google.cloud import logging
from uuid import uuid4
from google.protobuf.timestamp_pb2 import Timestamp
from google.cloud import dataproc_v1
from google.cloud import pubsub_v1
from airflow.utils.helpers import render_template 
from jinja2 import Template 
from airflow.exceptions import AirflowFailException, AirflowException
from concurrent.futures import TimeoutError
import time
import uuid
from platformDagLib import dataproc_compliance, dataproc_platform
import os
import datetime
import pendulum
from airflow import models
from airflow.providers.google.cloud.operators import dataproc
from airflow.operators import bash_operator
from airflow.operators.python_operator import PythonOperator
from airflow import DAG
 
#END 1. Import python modules which are compatible with the Airflow version 2.2.3
 
#2. Read Airflow variables
 
CLUSTER_NAME = 'ap-dcledh-bld-01-dcl-euwe2-g-load-transactions-dag'
PROJECT_ID = models.Variable.get('dataproc_project')
REGION = models.Variable.get('region')
MOSAIC_CONFIG_ASSURANCE_BUCKET = models.Variable.get('mosaic_config_assurance_bucket', 'default')
MOSAIC_DATA_ASSURANCE = models.Variable.get('mosaic_data_assurance_bucket', 'default')
#END 2. Read Airflow variables
 
 
#3. Set job variables/parameters
t = (datetime.datetime.now()+datetime.timedelta(hours=8)).timestamp()
seconds = int(t)
nanos = int(t % 1 * 1e9)
proto_timestamp = Timestamp(seconds=seconds, nanos=nanos)
compliance = 'none'
hivehqluri = "gs://{}/hql/DA_METRIC_CONFIG_LOAD.hql".format(MOSAIC_CONFIG_ASSURANCE_BUCKET)
hivehqluri1 = "gs://{}/hql/DA_RULE_CONFIG_LOAD.hql".format(MOSAIC_CONFIG_ASSURANCE_BUCKET)
hivehqluri2 = "gs://{}/hql/DA_RULE_METRIC_MAP_CONFIG_LOAD.hql".format(MOSAIC_CONFIG_ASSURANCE_BUCKET)
hivehqluri3 = "gs://{}/hql/DA_IFSFILE_RULE_MAP_CONFIG_LOAD.hql".format(MOSAIC_CONFIG_ASSURANCE_BUCKET)
#END 3. Set job variables/parameters
 
 
#4. Define ephemeral dataproc cluster config and Define tasks/jobs configuration
LABELS = {
    "owner": "mosaic",
    "cmdb_appid": "al08015",
    "cost_centre": "455378",
    "dataclassification": "confidential",
    "data_domain": "mosaic",
    "cluster_type": "ephemeral",
    "job_name": "ap_edh_mosaic_da_config_load_transactions_dag",
    "job_type": "use_case",
    "layer": "curation",
    "tws_job": "na_adhoc",
    "workstream_name": "mosaic"
}
CREATE_DATAPROC_CLUSTER = 'True'
INIT_HIVE_CONN = models.Variable.get('mosaic_hive_conn_script')
MASTER_MACHINE_TYPE = "n1-standard-8"
WORKER_MACHINE_TYPE = "n1-standard-8"
NUMBER_OF_DATAPROC_WORKERS = 2
WORKER_DISK_SIZE = 30
SERVICE_ACCOUNT_NAME = models.Variable.get('mosaic_service_account')
 
CLOUD_STORAGE_COMMANDS = [
        f'sh gsutil -m cp -r gs://{MOSAIC_CONFIG_ASSURANCE_BUCKET}/csv_files/TRANSACTIONS_METRIC_CONFIG.csv gs://{MOSAIC_DATA_ASSURANCE}/temp_metric_config/;'
        f'sh gsutil -m cp -r gs://{MOSAIC_CONFIG_ASSURANCE_BUCKET}/csv_files/TRANSACTIONS_RULE_CONFIG.csv gs://{MOSAIC_DATA_ASSURANCE}/temp_rule_config/;'
        f'sh gsutil -m cp -r gs://{MOSAIC_CONFIG_ASSURANCE_BUCKET}/csv_files/DA_RULE_METRIC_MAP_CONFIG_TRANSACTIONS.csv gs://{MOSAIC_DATA_ASSURANCE}/temp_rule_metric_map_config/;'
        f'sh gsutil -m cp -r gs://{MOSAIC_CONFIG_ASSURANCE_BUCKET}/csv_files/DA_IFSFILE_RULE_MAP_CONFIG_TRANSACTIONS.csv gs://{MOSAIC_DATA_ASSURANCE}/temp_ifsfile_rule_map_config/;'
        ]
 
CLOUD_STORAGE_COMMANDS2 = [
    f'sh gsutil -m rm -r gs://{MOSAIC_DATA_ASSURANCE}/temp_metric_config/;'
    f'sh gsutil -m rm -r gs://{MOSAIC_DATA_ASSURANCE}/temp_rule_config/;'
    f'sh gsutil -m rm -r gs://{MOSAIC_DATA_ASSURANCE}/temp_rule_metric_map_config/;'
    f'sh gsutil -m rm -r gs://{MOSAIC_DATA_ASSURANCE}/temp_ifsfile_rule_map_config/;'
]
 
COPY_JOB = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "pig_job": {
        "query_list": {
            "queries": CLOUD_STORAGE_COMMANDS
        },
    },
    "labels": {
         "data_domain": "mosaic",
         "layer": "curation",
         "job_type": "use_case",
         "tws_job": "na_adhoc",
         "workstream_name": "mosaic",
         "job_name": "ap_edh_mosaic_da_config_load_transactions_dag",
    },
}
 
HIVE_JOB = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "hive_job": {"query_file_uri": hivehqluri, "script_variables": {"mosaic_data_assurance_gcs": MOSAIC_DATA_ASSURANCE}, },
    "labels": {
        "data_domain": "mosaic",
        "layer": "curation",
        "job_type": "use_case",
        "tws_job": "na_adhoc",
        "workstream_name": "mosaic",
        "job_name": "ap_edh_mosaic_da_config_load_transactions_dag",
    },
}
 
HIVE_JOB1 = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "hive_job": {"query_file_uri": hivehqluri1, "script_variables": {"mosaic_data_assurance_gcs": MOSAIC_DATA_ASSURANCE}, },
    "labels": {
        "data_domain": "mosaic",
        "layer": "curation",
        "job_type": "use_case",
        "tws_job": "na_adhoc",
        "workstream_name": "mosaic",
        "job_name": "ap_edh_mosaic_da_config_load_transactions_dag",
    },
}
 
HIVE_JOB2 = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "hive_job": {"query_file_uri": hivehqluri2, "script_variables": {"mosaic_data_assurance_gcs": MOSAIC_DATA_ASSURANCE}, },
    "labels": {
        "data_domain": "mosaic",
        "layer": "curation",
        "job_type": "use_case",
        "tws_job": "na_adhoc",
        "workstream_name": "mosaic",
        "job_name": "ap_edh_mosaic_da_config_load_transactions_dag",
    },
}
 
HIVE_JOB3 = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "hive_job": {"query_file_uri": hivehqluri3, "script_variables": {"mosaic_data_assurance_gcs": MOSAIC_DATA_ASSURANCE}, },
    "labels": {
        "data_domain": "mosaic",
        "layer": "curation",
        "job_type": "use_case",
        "tws_job": "na_adhoc",
        "workstream_name": "mosaic",
        "job_name": "ap_edh_mosaic_da_config_load_transactions_dag",
    },
}
 
REMOVE_JOB = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "pig_job": {
        "query_list": {
            "queries": CLOUD_STORAGE_COMMANDS2
        },
    },
    "labels": {
         "data_domain": "mosaic",
         "layer": "curation",
         "job_type": "use_case",
         "tws_job": "na_adhoc",
         "workstream_name": "mosaic",
         "job_name": "ap_edh_mosaic_da_config_load_transactions_dag",
    },
}
#END 4. Define ephemeral dataproc cluster config and Define tasks/jobs configuration
 
#5. Set default dag arguments
default_args = {
    'retries': 0,
    'depends_on_past': False
}
#END 5. Set default dag arguments
 
#6. Define dag
with models.DAG(
        dag_id='ap_edh_mosaic_da_config_load_transactions_dag',
        start_date=pendulum.datetime(2022, 11, 16, tz="Europe/London"),
        #schedule_interval='0/30 * * * *',
        schedule_interval=None,
        catchup=False,
        default_args=default_args,
        tags=['data_domain:mosaic','layer:curation','job_type:use_case','tws_job:na_adhoc'],
        ) as dag:
    #END 6. Define dag
 
#7. Define tasks
    #User Tasks
    create_cluster_task = PythonOperator(
      task_id = "create_cluster_task",
      python_callable=dataproc_platform.create_default_cluster,
      provide_context=True,     #Passes Airflow context to the function
      op_kwargs = {
          "LABELS":LABELS,
          "MASTER_MACHINE_TYPE":MASTER_MACHINE_TYPE, 
          "NUMBER_OF_DATAPROC_WORKERS":NUMBER_OF_DATAPROC_WORKERS, 
          "WORKER_MACHINE_TYPE":WORKER_MACHINE_TYPE,  
          "WORKER_DISK_SIZE":WORKER_DISK_SIZE,        
          "INIT_HIVE_CONN":INIT_HIVE_CONN,  
          "SERVICE_ACCOUNT":SERVICE_ACCOUNT_NAME,
          "CLUSTER_NAME":CLUSTER_NAME,
          "RESOURCE_CALCULATOR":'True'},
          retries = 4   #the total number of retries will be 6, which will keep the cluster in error state at the end which will make sure that the deleteOperator always work!!!
    )
 
    compliance_based_decision = BranchPythonOperator(
          task_id="compliance_based_decision",
          python_callable=dataproc_compliance.call_decision_fn,
          op_args=[CLUSTER_NAME, PROJECT_ID],
          trigger_rule=trigger_rule.TriggerRule.ALL_DONE)
 
    cluster_ok = bash_operator.BashOperator(
         task_id='cluster_ok',
         bash_command='echo Ephemeral Dataproc Cluster Creation Successful')
 
 
    pig_task = dataproc.DataprocSubmitJobOperator(
        task_id='pig_task',
        job=COPY_JOB,
        region=REGION,
        project_id=PROJECT_ID,
        asynchronous=False,
        )
    hive_job = dataproc.DataprocSubmitJobOperator(
        task_id="hive_job",
        job=HIVE_JOB,
        project_id=PROJECT_ID,
        region=REGION,
        asynchronous=False,
        )
    pig_task1 = dataproc.DataprocSubmitJobOperator(
        task_id='pig_task1',
        job=REMOVE_JOB,
        region=REGION,
        project_id=PROJECT_ID,
        asynchronous=False,
        )
    hive_job1 = dataproc.DataprocSubmitJobOperator(
            task_id="hive_job1",
            job=HIVE_JOB1,
            project_id=PROJECT_ID,
            region=REGION,
            asynchronous=False,
        )
    hive_job2 = dataproc.DataprocSubmitJobOperator(
                task_id="hive_job2",
                job=HIVE_JOB2,
                project_id=PROJECT_ID,
                region=REGION,
                asynchronous=False,
        )
    hive_job3 = dataproc.DataprocSubmitJobOperator(
                task_id="hive_job3",
                job=HIVE_JOB3,
                project_id=PROJECT_ID,
                region=REGION,
                asynchronous=False,
        )
    hive_ok = bash_operator.BashOperator(
        task_id='hive_ok',
        bash_command='echo Use Case MoSAIC Hive Pipeline Job Successful'
        )
 
    
 
    delete_cluster = DataprocDeleteClusterOperator(
        task_id="delete_cluster", 
        project_id=PROJECT_ID, 
        cluster_name=CLUSTER_NAME, 
        region=REGION,
        # Setting trigger_rule to ALL_DONE causes the cluster to be deleted
        # even if the Dataproc job fails.
        trigger_rule=trigger_rule.TriggerRule.ALL_DONE,
    )
 
    check_task_status = PythonOperator(
        task_id="check_task_status",
        python_callable=dataproc_compliance.check_task_status_fn,
        provide_context = True,
        trigger_rule=trigger_rule.TriggerRule.ALL_DONE)
    #END User Tasks
    #END 7. Define task
 
    #8. Define DAG dependencies
    create_cluster_task >> compliance_based_decision >> cluster_ok >> pig_task >> hive_job >> hive_job1 >> hive_job2 >> hive_job3 >> pig_task1  >> hive_ok >> delete_cluster >> check_task_status
    #END 8. Define DAG dependencies
