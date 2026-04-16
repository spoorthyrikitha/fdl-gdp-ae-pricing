#!/usr/bin/env python
# coding: utf-8

# In[ ]:


""" Airflow DAG that kicks off GMS Specialty Landing Jobs.
This DAG relies on an Airflow variable
https://airflow.apache.org/concepts.html#variables
* project_id - Google Cloud Project ID to use for the Cloud Dataproc Template.
"""


from datetime import datetime
import os
import sys

from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator
)

from airflow.utils.dates import days_ago
import logging

from io_cloud.email_operator import callable_func
from io_cloud import email_operator
from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.dagrun_operator import TriggerDagRunOperator
from airflow.operators.email_operator import EmailOperator
from airflow.operators.dummy import DummyOperator

from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.utils.trigger_rule import TriggerRule

# Define tenant

#User specific vars
USER = '{{ (dag_run.conf["user_name"] if dag_run else "test-cluster") }}' # Need to pass user_name in config JSON while triggering dag : Ex: {"user_name": "siddartha-dasharadhi"}
cluster_name = f"{TENANT}-{USER}-cluster"  # must be unique and cannot have underscore
email_list = ['ajay.nawale@cvshealth.com']

# Constant vars
PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-ent-dev")
ENV = PROJECT_ID.split("-")[-1]
TENANT = "fdl-gdp-ae"
COMPUTE_PROJECT_ID = f"anbc-{ENV}-{TENANT}"
LOB = "ent"
REGION = "us-east4"
DAG_REPO = f"{TENANT}-pricing"
TOPIC_ID = "io-cloud-dag-status-dev"

# Tenant specific vars
group_name = f"gcpss-{TENANT}-ontpd"
connect_sa = f"{TENANT}-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
resource_sa = f"gc{LOB}-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
env = "dev"
#email_list = ['GER_OPS_DE_SUPPORT@CVSHealth.com']

if PROJECT_ID == "anbc-ent-test":
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl"
    DATAPROC_TAGS = [f"dataproc-allow-internal-{ENV}-share"]
    SUBNET= f"projects/insurance-vpc/regions/{REGION}/subnetworks/sn-aa-use4-anbc-{ENV}-share"
    env = "test"
    group_name = f"gcpss-{TENANT}-ontpq"
    resource_sa = f"gc{LOB}-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    email_list = ['GMS_Pricing_and_Analytics_Team@CVSHealth.com']

if PROJECT_ID == "anbc-ent-prod":
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl"
    DATAPROC_TAGS = [f"dataproc-allow-internal-{ENV}-share"]
    SUBNET= f"projects/insurance-vpc/regions/{REGION}/subnetworks/sn-aa-use4-anbc-fdl-{ENV}-prod"
    env = "prod"
    group_name = f"gcpss-{TENANT}-ontpp"
    resource_sa = f"gc{LOB}-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    email_list = ['GER_OPS_DE_SUPPORT@CVSHealth.com']
    
# Code bucket
CODE_BUCKET = f"{TENANT}-code-pss-{env}"
FDM_CODE_BUCKET = f"fdm-code-pss-{env}"


# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}-pss", "owner:ajay.nawale@CVSHealth.com"]  # add owner email id here

# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-gms_irx_mac_mnt_floors_pre_process-with-cluster-creation"
log = logging.getLogger(f"{DAG_ID}")

#CLUSTER_NM_PARAM="pricing-mac-mnt-pre-process"
#cluster_name = f"fdl-gdp-ae-{CLUSTER_NM_PARAM}-cluster"  # must be unique and cannot have underscore


default_dag_args = {
    'start_date': days_ago(1),
    'retries': 0,
    'project_id': PROJECT_ID,
    "email": email_list,
    "email_on_failure": True #,
    #"on_failure_callback": callable_func
    # 'project_id': models.Variable.get('gcp-project-id')
}

email_operator.recipient_email_list = default_dag_args["email"] 

# https://cloud.google.com/dataproc/docs/reference/rpc/google.cloud.dataproc.v1#google.cloud.dataproc.v1.ClusterConfig


gms_pre_process_ger_opt_mac_1026 = {
    "placement": {
        "cluster_name": cluster_name
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{CODE_BUCKET}/{DAG_REPO}/frw_001_fdp_driver.py",
        # specify gs:// path of your main.py file 
        "properties": {
            "spark.submit.deployMode": "cluster"
        },
        "args": ["--sysConf=sndbx.gms_env", "--work=gms_carelon.gms_pre_process_ger_opt_mac_1026",
                 "--projConf=gms_carelon.projConf_gms_carelon", f"--env={env}", f"--tenant={TENANT}"],
        "python_file_uris": [
            f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/dataprocessing.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/conf.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

gms_irx_pre_process_ger_opt_price_recommendation_reference  = {
    "placement": {
        "cluster_name": cluster_name
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{CODE_BUCKET}/{DAG_REPO}/frw_001_fdp_driver.py",
        # specify gs:// path of your main.py file 
        "properties": {
            "spark.submit.deployMode": "cluster"
        },
        "args": ["--sysConf=sndbx.gms_env", "--work=gms_carelon.gms_irx_pre_process_ger_opt_price_recommendation_reference",
                 "--projConf=gms_carelon.projConf_gms_carelon", f"--env={env}", f"--tenant={TENANT}"],
        "python_file_uris": [
            f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/dataprocessing.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/conf.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}


with models.DAG(
        DAG_ID,
        schedule_interval=None,
        on_success_callback = callable_func,
        on_failure_callback = callable_func,
        default_args=default_dag_args, is_paused_upon_creation=True,
        tags=DAG_TAGS) as dag:
    
    start_task = DummyOperator(
        task_id='start_task',
        dag=dag
    )
    
    create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
        task_id='create_dataproc_cluster_external_trigger',
        trigger_dag_id='fdm-gcp-dataproc-shared-vpc-cluster-creation-multi-node-delta-jdbc-spec-pwrd-clust-all-dag',
        wait_for_completion=True,
        #impersonation_chain=connect_sa,
        poke_interval=60,
        conf= {"cluster_nm_param": cluster_name, "ubuntu_image_param":"2.1.20-ubuntu20"}
    )
       
    gms_pre_process_ger_opt_mac_1026  = DataprocSubmitJobOperator(
        task_id='gms_pre_process_ger_opt_mac_1026',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        region=REGION,
        job=gms_pre_process_ger_opt_mac_1026 
    )

    gms_irx_pre_process_ger_opt_price_recommendation_reference  = DataprocSubmitJobOperator(
        task_id='gms_irx_pre_process_ger_opt_price_recommendation_reference',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        region=REGION,
        job=gms_irx_pre_process_ger_opt_price_recommendation_reference  
    )
    
    end_task = DummyOperator(
        task_id='end_task',
        dag=dag
    )




start_task >> create_dataproc_cluster_external_trigger >> gms_pre_process_ger_opt_mac_1026 >> gms_irx_pre_process_ger_opt_price_recommendation_reference >> end_task
