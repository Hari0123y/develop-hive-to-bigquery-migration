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
import datetime
import os
import datetime
import pendulum
import time
from datetime import date
from datetime import timedelta
from airflow import models
from airflow.providers.google.cloud.operators import dataproc
from airflow import macros
from airflow.operators.python_operator import PythonOperator
from airflow.operators import bash_operator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow import DAG
from google.cloud import storage
from google.cloud import logging
#END 1. Import python modules which are compatible with the Airflow version 2.2.3
 
#2. Read Airflow variables
 
CLUSTER_NAME = 'ap-dcledh-bld-01-dcl-euwe2-ion-da-metric-config-bq'
PROJECT_ID = models.Variable.get('dataproc_project')
REGION = models.Variable.get('region')
MOSAIC_CONFIG_BUCKET = models.Variable.get('mosaic_config_consumption_bucket', 'default')
MOSAIC_BQ_TMP_BUCKET = models.Variable.get('mosaic_bq_temp_bucket', 'default')
DEPLOY_ENV = models.Variable.get('deploy_env', 'default')
#END 2. Read Airflow variables
 
 
#3. Set job variables/parameters
t = (datetime.datetime.now()+datetime.timedelta(hours=8)).timestamp()
seconds = int(t)
nanos = int(t % 1 * 1e9)
proto_timestamp = Timestamp(seconds=seconds, nanos=nanos)
compliance = 'none'
DATA_DOMAIN = 'mosaic'
JOB_NAME = 'ap_edh_mosaic_curation_da_metric_config_bq'
TWS_JOB = 'ap_edh_mosaic_curation_da_metric_config_bq'
TMP_FOLDER = 'da_metric_config'
CONFIG_PROPERTY_FILE_1 = 'da_metric_config.properties'
CONFIG_FILE_LIST = ['da_metric_config.properties']
BQ_CONFIG_PATH = "BQ_HIVE_LOAD/conf/"
BQ_CONG_FILES_URI = ['gs://'+MOSAIC_CONFIG_BUCKET+'/'+BQ_CONFIG_PATH+config_filename for config_filename in CONFIG_FILE_LIST]
OPCADATE = "{{dag_run.conf['schedule_date_time']}}"
pyspark_uri2=f'gs://{MOSAIC_CONFIG_BUCKET}/BQ_HIVE_LOAD/scripts/reprocess1.py'
shell_script_args_1 = [
    f'/tmp/bqload/{TMP_FOLDER}/da_met_con/da_metric_config.properties',
    REGION,
    MOSAIC_CONFIG_BUCKET,
    CLUSTER_NAME,
    MOSAIC_BQ_TMP_BUCKET,
    DATA_DOMAIN,
    JOB_NAME,
    TWS_JOB,
    TMP_FOLDER
]
#END 3. Set job variables/parameters
 
 
#4. Define ephemeral dataproc cluster config and Define tasks/jobs configuration
LABELS = {
    "owner": "mosaic",
    "cmdb_appid": "al08015",
    "cost_centre": "455378",
    "dataclassification": "confidential",
    "data_domain":"mosaic",
    "cluster_type": "ephemeral",
    "job_name": "ap_edh_mosaic_curation_da_metric_config_bq",
    "job_type": "adhoc",
    "layer": "curation",
    "tws_job": "ap_edh_mosaic_curation_da_metric_config_bq"
}
CREATE_DATAPROC_CLUSTER = 'True'
INIT_HIVE_CONN = models.Variable.get('mosaic_hive_conn_script')
MASTER_MACHINE_TYPE = "n1-standard-8"
WORKER_MACHINE_TYPE = "n1-standard-8"
NUMBER_OF_DATAPROC_WORKERS = 2
WORKER_DISK_SIZE = 30
SERVICE_ACCOUNT_NAME = models.Variable.get('mosaic_service_account')
 
 
PYSPARK_JOB_CLEAN = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "pyspark_job": {
        "main_python_file_uri": pyspark_uri2,  # Required. The HCFS URI of the main Python file to use as the driver. Must be a .py file.
        "python_file_uris": [],  # Optional. HCFS file URIs of Python files to pass to the PySpark framework. Supported file types: .py, .egg, and .zip.
        "jar_file_uris": [],
        "file_uris": BQ_CONG_FILES_URI,  # Optional. HCFS URIs of jar files to add to the CLASSPATHs of the Python driver and tasks.
        "archive_uris": [],  # Optional. HCFS URIs of archives to be extracted into the working directory of each executor. Supported file types: .jar, .tar, .tar.gz, .tgz, and .zip.
        "properties": {}, # Optional. A mapping of property names to values, used to configure PySpark. Properties that conflict with values set by the Dataproc API may be overwritten. Can include properties set in /etc/spark/conf/spark-defaults.conf and classes in user code.
        "args": [f"{PROJECT_ID}",f"{DEPLOY_ENV}",str(CONFIG_FILE_LIST)]  # Optional. The arguments to pass to the driver.
    },
    "labels": {
        "data_domain":"mosaic",
        "layer": "curation",
        "job_type": "adhoc",
        "job_name": "ap_edh_mosaic_curation_da_metric_config_bq",
        "tws_job": "ap_edh_mosaic_curation_da_metric_config_bq",
    },
}
 
PIG_JOB_SCRIPT_1 = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "pig_job": {
        "query_list": {
            "queries":[
                f'fs -rm -r -f file:///tmp/bqload/{TMP_FOLDER}/da_met_con/;',
                f'fs -mkdir -p file:///tmp/bqload/{TMP_FOLDER}/da_met_con/;',
                f'fs -cp -f -p gs://{MOSAIC_CONFIG_BUCKET}/BQ_HIVE_LOAD/scripts/bq_loader-v2-2.0.sh file:///tmp/bqload/{TMP_FOLDER}/da_met_con/;',
                f'fs -cp -f -p gs://{MOSAIC_CONFIG_BUCKET}/BQ_HIVE_LOAD/conf/da_metric_config.properties file:///tmp/bqload/{TMP_FOLDER}/da_met_con/;',
                f'sh chmod 750 /tmp/bqload/{TMP_FOLDER}/da_met_con/bq_loader-v2-2.0.sh;',
                f'sh /tmp/bqload/{TMP_FOLDER}/da_met_con/bq_loader-v2-2.0.sh ' + (' ').join(shell_script_args_1)
            ]},
    },
    "labels": {
        "data_domain":"mosaic",
        "layer": "curation",
        "job_type": "curation_bq",
        "job_name": "ap_edh_mosaic_curation_da_metric_config_bq",
        "tws_job": "da_metric_config_job",
    },
}
#END 4. Define ephemeral dataproc cluster config and Define tasks/jobs configuration
 
#5. Set default dag arguments
default_args = {
    'retries': 0,
    'retry_delay': datetime.timedelta(minutes=5),
    'project_id': PROJECT_ID,
    'location': REGION,
    'region': REGION,
    'depends_on_past': False
}
#END 5. Set default dag arguments
 
#6. Define dag
with models.DAG(
        dag_id='ap_edh_mosaic_curation_da_metric_config_bq',
        start_date=pendulum.datetime(2023, 2, 7, tz="Europe/London"),
        #schedule_interval='00 22 * * 1-5',
        schedule_interval=None,
        catchup=False,
        default_args=default_args,
        tags=['ephemeral', 'mosaicconsumptionifs'],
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
 
 
    ad_hoc_cleaning = dataproc.DataprocSubmitJobOperator(
        task_id="ad_hoc_cleaning",
        job=PYSPARK_JOB_CLEAN,
        project_id=PROJECT_ID,
        region=REGION)
    pig_job_1 = dataproc.DataprocSubmitJobOperator(
        task_id="pig_job_1",
        job=PIG_JOB_SCRIPT_1,
        region=REGION,
        project_id=PROJECT_ID,
        asynchronous=False,
    )
    pig_ok = bash_operator.BashOperator(
        task_id='pig_ok',
        bash_command='echo Pig Job Successful')

 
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
    create_cluster_task >> compliance_based_decision >> cluster_ok >> ad_hoc_cleaning >> pig_job_1 >> pig_ok >> delete_cluster >> check_task_status
    #END 8. Define DAG dependencies
