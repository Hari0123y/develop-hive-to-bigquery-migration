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
import pendulum
from airflow import models
from airflow.providers.google.cloud.operators import dataproc
from airflow.operators import bash_operator
from airflow.operators.python_operator import PythonOperator
from airflow import DAG
 
#END 1. Import python modules which are compatible with the Airflow version 2.2.3
 
#2. Read Airflow variables
 
CLUSTER_NAME = 'ap-dcledh-bld-01-dcl-euwe2--da-driver-curation-dag'
PROJECT_ID = models.Variable.get('dataproc_project')
REGION = models.Variable.get('region')
MOSAIC_CONFIG_ASSURANCE_BUCKET = models.Variable.get('mosaic_config_assurance_bucket', 'default')
MOSAIC_DATA_ASSURANCE = models.Variable.get('mosaic_data_assurance_bucket', 'default')
CONFIG_MOSAIC_IFS_BUCKET = models.Variable.get('config_mosaic_ifs_bucket')
MOSAIC_DA_SPARK_JAR = models.Variable.get('mosaic_da_spark_jar_version')
BQENV = models.Variable.get('mosaic_env')
MOSAIC_TMP_BUCKET = models.Variable.get('mosaic_bq_temp_bucket', 'default')
RUN_DATE = """{{ macros.ds_format(macros.ds_add(macros.ds_format(dag_run.conf['schedule_date_time'], "%Y%m%d%H%M",  "%Y-%m-%d"),-1), "%Y-%m-%d",  "%Y-%m-%d") }}"""
#END 2. Read Airflow variables
 
 
#3. Set job variables/parameters
t = (datetime.datetime.now()+datetime.timedelta(hours=8)).timestamp()
seconds = int(t)
nanos = int(t % 1 * 1e9)
proto_timestamp = Timestamp(seconds=seconds, nanos=nanos)
compliance = 'none'
spark_uri = f'gs://{MOSAIC_CONFIG_ASSURANCE_BUCKET}/jar/{MOSAIC_DA_SPARK_JAR}'
spark_uri1 = f'gs://{MOSAIC_CONFIG_ASSURANCE_BUCKET}/jar/config-1.4.0.jar'
 
 
spark_args18 = [CONFIG_MOSAIC_IFS_BUCKET,'CURATION',RUN_DATE,'TRANSACTIONS',BQENV,MOSAIC_TMP_BUCKET]
 
spark_files_uri = f'gs://{MOSAIC_CONFIG_ASSURANCE_BUCKET}/application_properties/application.properties'
spark_main_class = f'com.lloydsbanking.fc.mosaic.data_assurance.common.DataAssuranceDriver'
#END 3. Set job variables/parameters
 
 
#4. Define ephemeral dataproc cluster config and Define tasks/jobs configuration
LABELS = {
    "owner": "mosaic",
    "cmdb_appid": "al08015",
    "cost_centre": "455378",
    "dataclassification": "confidential",
    "data_domain": "mosaic",
    "cluster_type": "ephemeral",
    "job_name": "ap_edh_mosaic_da_driver_curation_dag",
    "job_type": "data_assurance",
    "layer": "curation",
    "tws_job": "data_assurance",
    "workstream_name": "mosaic"
}
CREATE_DATAPROC_CLUSTER = 'True'
INIT_HIVE_CONN = models.Variable.get('mosaic_hive_conn_script')
MASTER_MACHINE_TYPE = "n4-standard-8"
WORKER_MACHINE_TYPE = "n4-standard-64"
NUMBER_OF_DATAPROC_WORKERS = 8
WORKER_DISK_SIZE = 375
SERVICE_ACCOUNT_NAME = models.Variable.get('mosaic_service_account')
 
 
SPARK_JOB18 = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "spark_job": {
        "jar_file_uris": [spark_uri,spark_uri1],
        "file_uris": [spark_files_uri],
        "main_class": spark_main_class,
        "properties": {},
        "args": spark_args18
    },
    "labels": {
        "data_domain": "mosaic",
        "layer": "curation",
        "job_type": "data_assurance",
        "tws_job": "data_assurance",
        "workstream_name": "mosaic",
        "job_name": "ap_edh_mosaic_da_driver_curation_dag",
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
        dag_id='ap_edh_mosaic_da_driver_curation_dag',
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
 
 
    spark_task18 = dataproc.DataprocSubmitJobOperator(
        task_id='spark_task18',
        job=SPARK_JOB18,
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
    create_cluster_task >> compliance_based_decision >> cluster_ok >> spark_task18 >> hive_ok >> delete_cluster >> check_task_status
    #END 8. Define DAG dependencies
