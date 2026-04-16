#!/usr/bin/env python
# coding: utf-8
# Author : Abhishek Teli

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
)
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.dates import days_ago
from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func
import logging
from airflow.utils.email import send_email
from airflow.exceptions import AirflowSkipException
from airflow.utils.state import State
import time
import tempfile
import subprocess
import json
import requests
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery, storage
from datetime import datetime
from airflow.api.common.experimental.trigger_dag import trigger_dag

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name needed
CLUSTER_NM_PARAM="abhi-teli"
cluster_name = f"{TENANT}-{CLUSTER_NM_PARAM}-cluster" 


# Constant vars

PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-dev")
GCP_ENV = PROJECT_ID.replace("anbc-", "")
SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-dev-share"
REGION = "us-east4"
DAG_REPO = f"fdl-gdp-ae-pricing"
BACKBONE_DAG_REPO = f"fdl-dataprocessing-framework"
env = "dev"
COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
LOB = 'ent' # example: ent
compute_mtdt_identifier= f"{TENANT}-{LOB}" # example: fdl-gdp-ae-ent, mandatory for framework in compute project


# Tenant specific vars
group_name = f"gcent-{TENANT}-ontpd"
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com" 
resource_sa = f"gcent-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
cmek_key=f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
DATAPROC_TAGS = ["dataproc-allow-internal-dev-share"]

schedule_interval = None
email_list = ['abhishek.teli@cvshealth.com']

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
    email_list = ['abhishek.teli@CVSHealth.com']

if PROJECT_ID == "anbc-prod":
    env = "prod"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpp"
    resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key=f"projects/cvs-key-vault-prod/locations/us-east4/keyRings/gkr-prod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-prod-share"]
    SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-prod-share"
    schedule_interval=None
    email_list = ['abhishek.teli@CVSHealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"

work1 = "mac_maintenance.prc_cmk_lp_algo_rxclaim_egress"
projConf = "mac_maintenance.projConf_mac_maintenance"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:abhishek.teli@cvshealth.com"]  # add owner email id here
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-cmk-pricing-rxclaim-egress"


client  = bigquery.Client()
        
default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False 
}

custom_email_operator.recipient_email_list = default_dag_args[
    "email"]  

def start(**kwargs):
    return "In start"


def end(**kwargs):
    return "In end"

def process_files():
    bucket_name = f'fdl-gdp-ae-ent-cmk-{env}'
    prefix = f'{env}/caremark/egress/lp_algo_files/{datetime.now().date()}/'
    rxclaim_egress_dag = 'fdl-gdp-ide-aetna-dag-lp-unix-server-egress'
    storage_client = storage.Client()
    client = bigquery.Client()
    
    blobs = storage_client.list_blobs(bucket_name, prefix=prefix)
    files = [blob.name for blob in blobs if blob.name.split("/")[-1].startswith("GER")]

    for file_name in files:
        file_name  = file_name.split("/")[-1]
        try:
            print(file_name)
            query = f"""
                UPDATE anbc-{env}.fdl_ent_abc_{env}.fdp_job_cntrl_mtdt
                SET ingstn_lnd_gcs = 'gs://fdl-gdp-ae-ent-cmk-{env}/{env}/caremark/egress/lp_algo_files/{datetime.now().date()}/{file_name}',
                WHERE grp_prcs_nm = 'gms_caremark' and prcs_nm ='egress_gms_caremark_lp_unix_server' 
            """
            client.query(query).result()
            logging.info(f"Updated job control table with file: {file_name}")
        
            dr = trigger_dag(dag_id = rxclaim_egress_dag)
            print("hello")

            while True:
                dr.refresh_from_db()
                if dr.state in [State.SUCCESS, State.FAILED]:
                    logging.info(f"Triggered DAG {rxclaim_egress_dag} for file {file_name} with state: {dr.State}")
                    break
                time.sleep(5)  # Wait for 5 seconds before checking again

            if dr.state == State.FAILED:
                logging.error(f"DAG {rxclaim_egress_dag} failed for file {file_name}")
                raise Exception(f"Skipping file {file_name} due to DAG failure")
        
        except Exception as e:
            logging.error(f"Error updating job control table for file {file_name}: {e}")
        print("hey")



with models.DAG(DAG_ID, schedule_interval=schedule_interval, on_success_callback=custom_callable_func,
                on_failure_callback=custom_callable_func, default_args=default_dag_args, tags=DAG_TAGS) as dag:
    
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

    rxclaim_egress = PythonOperator(
        task_id='rxclaim_egress',
        python_callable=process_files
    )


start >>  rxclaim_egress >> end