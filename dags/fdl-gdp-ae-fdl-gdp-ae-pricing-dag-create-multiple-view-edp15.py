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
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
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
CLUSTER_NM_PARAM="view-test"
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
group_name = f"gcent-{TENANT}-onppp"
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com" 
resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
cmek_key=f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
DATAPROC_TAGS = ["dataproc-allow-internal-dev-share"]

schedule_interval = None
email_list = ['nagaraj.pethe@cvshealth.com']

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
    email_list = ['nagaraj.pethe@cvshealth.com']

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
    email_list = ['nagaraj.pethe@cvshealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"


# Configurations
projConf = "algo.projConf_algo"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:nagaraj.pethe@cvshealth.com"]  # add owner email id here
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-create-multiple-view-edp15"
        
default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False,
    "params": {
        "TARGET_VIEW":"",
        "SOURCE_VIEW":"",
        "tables": []  # New format: list of dicts with TARGET_VIEW and SOURCE_VIEW
    }
}

custom_email_operator.recipient_email_list = default_dag_args[
    "email"]

def get_dataset_params(**kwargs):
    return kwargs['dag_run'].conf

def normalize_table_params(params):
    """
    Normalize params to handle multiple input formats.
    Returns a list of table dictionaries.
    
    Supported input formats when triggering the DAG:
    
    Format 1 - Comma-separated lists (easiest for Airflow UI):
    {
        "TARGET_VIEW": "table1,table2,table3",
        "SOURCE_VIEW": "source1,source2,source3"
    }
    Note: Tables are paired by position (first target with first source, etc.)
    
    Format 2 - JSON array of table objects:
    {
        "tables": [
            {"TARGET_VIEW": "project.dataset.view1", "SOURCE_VIEW": "project.dataset.source1"},
            {"TARGET_VIEW": "project.dataset.view2", "SOURCE_VIEW": "project.dataset.source2"}
        ]
    }
    
    Format 3 - Single table (backward compatible):
    {
        "TARGET_VIEW": "project.dataset.view1",
        "SOURCE_VIEW": "project.dataset.source1"
    }
    """
    tables = []
    
    # Check if Format 1: Comma-separated lists
    if 'TARGET_VIEW' in params and 'SOURCE_VIEW' in params:
        target_views = params['TARGET_VIEW']
        source_views = params['SOURCE_VIEW']
        
        # Check if they are comma-separated strings
        if isinstance(target_views, str) and isinstance(source_views, str):
            # Check if comma-separated (multiple tables)
            if ',' in target_views or ',' in source_views:
                target_list = [t.strip() for t in target_views.split(',') if t.strip()]
                source_list = [s.strip() for s in source_views.split(',') if s.strip()]
                
                if len(target_list) != len(source_list):
                    raise ValueError(
                        f"TARGET_VIEW and SOURCE_VIEW must have the same number of tables. "
                        f"Found {len(target_list)} targets and {len(source_list)} sources."
                    )
                
                if len(target_list) == 0:
                    raise ValueError("No valid tables found in comma-separated lists")
                
                # Pair them up
                tables = [
                    {'TARGET_VIEW': target, 'SOURCE_VIEW': source}
                    for target, source in zip(target_list, source_list)
                ]
            # Single table (Format 3)
            elif target_views and source_views:
                tables = [{'TARGET_VIEW': target_views, 'SOURCE_VIEW': source_views}]
    
    # Check if Format 2: JSON array format
    if not tables and 'tables' in params and isinstance(params['tables'], list) and len(params['tables']) > 0:
        tables = params['tables']
    
    if not tables:
        raise ValueError(
            "Invalid input format. Provide either:\n"
            "1. TARGET_VIEW and SOURCE_VIEW as comma-separated strings\n"
            "2. A 'tables' array with TARGET_VIEW and SOURCE_VIEW objects\n"
            "3. Single TARGET_VIEW and SOURCE_VIEW strings"
        )
    
    return tables

with models.DAG(DAG_ID, schedule_interval=None, on_success_callback=custom_callable_func,
                on_failure_callback=custom_callable_func, default_args=default_dag_args, tags=DAG_TAGS) as dag:
    
    fetch_params = PythonOperator(
        task_id='fetch_params',
        python_callable=get_dataset_params,
        provide_context=True,
    )

    def normalize_and_log_params(**kwargs):
        params = kwargs['ti'].xcom_pull(task_ids='fetch_params')
        tables = normalize_table_params(params)
        print(f"Processing {len(tables)} table(s):")
        for i, table in enumerate(tables, 1):
            print(f"  {i}. Target: {table['TARGET_VIEW']}, Source: {table['SOURCE_VIEW']}")
        return tables

    log_values = PythonOperator(
        task_id='log_xcom_values',
        python_callable=normalize_and_log_params,
        provide_context=True,
        do_xcom_push=True,
    )
    
    def create_and_execute_queries(**kwargs):
        """Create and execute queries for all tables"""
        tables = kwargs['ti'].xcom_pull(task_ids='log_xcom_values')
        results = []
        
        # Initialize BigQuery client with service account impersonation
        # In Airflow, credentials are typically handled via environment/service accounts
        # Using the resource_sa for impersonation
        try:
            from google.auth import impersonated_credentials
            from google.auth import default as default_credentials
            
            source_credentials, project = default_credentials()
            credentials = impersonated_credentials.Credentials(
                source_credentials=source_credentials,
                target_principal=resource_sa,
                target_scopes=['https://www.googleapis.com/auth/cloud-platform']
            )
            client = bigquery.Client(project=COMPUTE_PROJECT_ID, credentials=credentials)
        except Exception as e:
            # Fallback: try without explicit impersonation (if running as service account)
            print(f"Warning: Could not set up impersonated credentials: {e}")
            print("Attempting to use default credentials...")
            client = bigquery.Client(project=COMPUTE_PROJECT_ID)
        
        for i, table in enumerate(tables, 1):
            target_view = table['TARGET_VIEW']
            source_view = table['SOURCE_VIEW']
            
            print(f"\nProcessing table {i}/{len(tables)}: {target_view} <- {source_view}")
            print(f"Target view dataset check: {target_view == f'fdl_ent_enrv_{env}'}")
            
            query = f"""
                CREATE OR REPLACE VIEW `{target_view}` 
                OPTIONS(labels=[("owner", "nagaraj_pethe_cvshealth_com")])
                AS 
                (SELECT * FROM `{source_view}`);
            """
            
            try:
                query_job = client.query(query)
                query_job.result()  # Wait for the job to complete
                results.append({
                    'target_view': target_view,
                    'source_view': source_view,
                    'status': 'success'
                })
                print(f"✓ Successfully created view: {target_view}")
            except Exception as e:
                error_msg = str(e)
                results.append({
                    'target_view': target_view,
                    'source_view': source_view,
                    'status': 'failed',
                    'error': error_msg
                })
                print(f"✗ Failed to create view {target_view}: {error_msg}")
                # Continue with next table instead of failing entire DAG
                # Uncomment the line below if you want to fail on any error:
                # raise
        
        # Log summary
        success_count = sum(1 for r in results if r['status'] == 'success')
        failed_count = len(results) - success_count
        print(f"\n=== Summary ===")
        print(f"Total tables: {len(tables)}")
        print(f"Successful: {success_count}")
        print(f"Failed: {failed_count}")
        
        if failed_count > 0:
            print("\nFailed tables:")
            for r in results:
                if r['status'] == 'failed':
                    print(f"  - {r['target_view']}: {r.get('error', 'Unknown error')}")
        
        return results
    
    create_all_views = PythonOperator(
        task_id='create_all_views',
        python_callable=create_and_execute_queries,
        provide_context=True,
    )

    # Set up dependencies
    fetch_params >> log_values >> create_all_views
    