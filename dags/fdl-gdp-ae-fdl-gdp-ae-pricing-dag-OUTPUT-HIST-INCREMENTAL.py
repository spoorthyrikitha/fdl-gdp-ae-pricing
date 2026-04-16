#!/usr/bin/env python
# coding: utf-8

# In[ ]:


"""
This DAG relies on an Airflow variable
https://airflow.apache.org/concepts.html#variables
* project_id - Google Cloud Project ID to use for the Cloud Dataproc Template.
"""

from datetime import datetime
import os
import sys
from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator,
    DataprocDeleteClusterOperator
)
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from airflow.utils.dates import days_ago
from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator

sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name is needed

# Cluster specific vars
cluster_nm_param = '{{ (dag_run.conf["cluster_nm_param"] if dag_run else "test-cluster") }}'  
# cluster_nm_param = f"{datetime.now().strftime('%Y%m%d-%H%M%S')}"
# cluster_nm_param = "multi-node-temp"
cluster_name = f"{TENANT}-{cluster_nm_param}-cluster"  # must be unique and cannot have underscore

# Constant vars
PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-dev")
GCP_ENV = PROJECT_ID.replace("anbc-", "")
SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-dev-share"
REGION = "us-east4"
DAG_REPO = f"fdl-gdp-ae-pricing"
BACKBONE_DAG_REPO = f"fdm-dataprocessing-framework"
env = "dev"
COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"


# Tenant specific vars
group_name = f"gcent-{TENANT}-ontpd"
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com" 
resource_sa = f"gcent-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
cmek_key=f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
DATAPROC_TAGS = ["dataproc-allow-internal-dev-share"]


schedule_interval=None
email_list = ['kumarim6@aetna.com']

if PROJECT_ID == "anbc-test":
    env = "test"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpq"
    resource_sa = f"gcent-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key=f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-test-share"]
    SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-test-share" 
    schedule_interval=None
    email_list = ['hinduja.bodapati@cvshealth.com','kumarim6@aetna.com',]

if PROJECT_ID == "anbc-prod":
    env = "prod"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpp"
    resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key=f"projects/cvs-key-vault-prod/locations/us-east4/keyRings/gkr-prod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-prod-share"]
    SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-fdl-prod-dag"
    schedule_interval=None
    email_list = ['hinduja.bodapati@cvshealth.com','kumarim6@aetna.com','Sujitha.Gupta2@cvshealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdm-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"


# work/projConf corresponds to Pre apc
work = "gdp_integration.gdp_int_output_text_fl_hist" # place python file which contains actual sql code  
projConf = "gdp_integration.projConf_gdp_integration"
sysConf= "sndbx.fdl_gdp_ae_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:kumarim6@aetna.com"]  # add owner email id here
# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-OUTPUT-HIST-INCREMENTAL"
# DAG_ID for airflow testing (make the file name match this DAG ID):


default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False, # if TRUE, another email is sent upon dag failure.
    "depends_on_past": False,
    "email_on_retry": True,
    'params': {
         "cluster_nm_param": "team-integration"
     }
}

custom_email_operator.recipient_email_list = default_dag_args["email"] # This is mandatory, list of email recepients else dag fails.
# oct 28 - referring framework code locally
test_integration_config = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{CODE_BUCKET}/{DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work={work}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/dataprocessing.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}


def start(**kwargs):
    return "In start"


def end(**kwargs):
    return "In end"

with models.DAG( DAG_ID, schedule_interval=schedule_interval, on_success_callback=custom_callable_func,on_failure_callback=custom_callable_func,default_args=default_dag_args, tags=DAG_TAGS) as dag:
    
    start = PythonOperator(
        dag=dag,
        task_id="start",
        python_callable=start
    )

    end = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end
    )

    create_dataproc_cluster_demogdp_trigger = TriggerDagRunOperator(
       task_id='create_dataproc_cluster_demogdp_trigger',
       trigger_dag_id='fdl-gdp-ae-fdl-gdp-ae-pricing-permanent-cluster-creation-single-node-dag',
       wait_for_completion=True,
       poke_interval=60,
       conf={"cluster_nm_param": cluster_nm_param}
   )

    test_integration_job = DataprocSubmitJobOperator(
        task_id='test_integration_job',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id= COMPUTE_PROJECT_ID,
        region=REGION,
        job=test_integration_config
    )
    

start >> create_dataproc_cluster_demogdp_trigger >> [test_integration_job] >> end
