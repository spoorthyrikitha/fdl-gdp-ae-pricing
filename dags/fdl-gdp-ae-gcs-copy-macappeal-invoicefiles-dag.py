#!/usr/bin/env python
# coding: utf-8
# Author : Abhishek Teli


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
import tempfile
import subprocess
import pandas as pd
import json
import requests
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery,storage
from datetime import datetime, timedelta

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name needed
CLUSTER_NM_PARAM="invoicefiles"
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
    SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-fdl-prod-dag"
    schedule_interval=None
    email_list = ['abhishek.teli@CVSHealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"

# Configurations
projConf = "algo.projConf_algo"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:abhishek.teli@cvshealth.com"]  # add owner email id here
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-cmk-mac-appeal-invoicefiles"



def get_imper_cred():
    credentials, project_id = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    target_credentials = impersonated_credentials.Credentials(
        source_credentials=credentials,
        target_principal=resource_sa,
        target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
        lifetime=500,
    )
    client = bigquery.Client(credentials=target_credentials, project=COMPUTE_PROJECT_ID)
    return client

def execute_query(client, query):
    try:
        results = client.query(query)
        return results
    except Exception as e:
        logging.error('Failed to Execute the query')

client = get_imper_cred()


def copy_files_to_gcs(**context):
    """
    Copy files from source GCS bucket to destination GCS bucket
    maintaining the same folder structure
    """
    try:
        src_bucket_name = f"fdl-gdp-ae-ent-data-{env}"
        dest_bucket_name = f"fdl-gdp-ae-ent-cmk-{env}"
        folder_path = "macappeal/invoicefiles/"
        
        logging.info(f"Starting copy from gs://{src_bucket_name}/{folder_path} to gs://{dest_bucket_name}/{folder_path}")
        
        storage_client = storage.Client(project=PROJECT_ID)
        src_bucket = storage_client.bucket(src_bucket_name)
        dest_bucket = storage_client.bucket(dest_bucket_name)
        
        # List all blobs in the source folder
        blobs = list(src_bucket.list_blobs(prefix=folder_path))
        
        if not blobs:
            logging.warning(f"No files found in gs://{src_bucket_name}/{folder_path}")
            return "No files to copy"
        
        logging.info(f"Found {len(blobs)} files to copy")
        
        copied_count = 0
        skipped_count = 0
        
        for blob in blobs:
            # Skip if it's a directory marker (ends with /)
            if blob.name.endswith('/'):
                logging.info(f"Skipping directory marker: {blob.name}")
                continue
            
            # Check if destination blob already exists
            dest_blob = dest_bucket.blob(blob.name)
            
            if dest_blob.exists():
                logging.info(f"File already exists, skipping: {blob.name}")
                skipped_count += 1
                continue
            
            # Copy the blob to destination bucket with same path
            try:
                src_bucket.copy_blob(blob, dest_bucket, blob.name)
                logging.info(f"Copied: {blob.name}")
                copied_count += 1
            except Exception as e:
                logging.error(f"Failed to copy {blob.name}: {str(e)}")
                raise
        
        logging.info(f"Copy completed. Total copied: {copied_count}, Skipped (already exists): {skipped_count}")
        return f"Successfully copied {copied_count} files, skipped {skipped_count} existing files"
        
    except Exception as e:
        logging.error(f"Error in copy_files_to_gcs: {str(e)}")
        raise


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

    copy_files_to_gcs = PythonOperator(
        task_id = 'copy_files_to_gcs',
        python_callable=copy_files_to_gcs,
        provide_context=True
    )


start >> copy_files_to_gcs >> end
