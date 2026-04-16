#!/usr/bin/env python
# coding: utf-8
"""
### =============================================
###
### Script Name: fdl-gdp-ae-pricing-dag-unified-pricing-dynamic.py
###
### Description: Dynamic Airflow DAG for unified pricing generator that creates
###              tasks dynamically based on task type configuration passed as DAG parameters
###
### Version: 1.0
###
### Date: 04-Mar-2026
###
### Author: Generated from unified pricing pattern
###
### ==============================================
"""

from datetime import datetime
import os
import sys
from airflow import models
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.dates import days_ago
from airflow.operators.python_operator import PythonOperator, BranchPythonOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.email_operator import EmailOperator
from airflow.operators.dummy_operator import DummyOperator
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
from google.cloud import bigquery, storage
from datetime import datetime, timedelta

# Define tenant
TENANT = "fdl-gdp-ae"
CLUSTER_NM_PARAM = "unified-pricing-dynamic"
cluster_name = f"{TENANT}-{CLUSTER_NM_PARAM}-cluster"

# Constant vars
PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-dev")
GCP_ENV = PROJECT_ID.replace("anbc-", "")
SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-dev-share"
REGION = "us-east4"
DAG_REPO = f"fdl-gdp-ae-pricing"
BACKBONE_DAG_REPO = f"fdl-dataprocessing-framework"
env = "dev"
COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
LOB = 'ent'
compute_mtdt_identifier = f"{TENANT}-{LOB}"

# Tenant specific vars
group_name = f"gcent-{TENANT}-ontpd"
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
resource_sa = f"gcent-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
cmek_key = f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
DATAPROC_TAGS = ["dataproc-allow-internal-dev-share"]

schedule_interval = None
email_list = ['abhishek.teli@cvshealth.com']

# Environment configuration
if PROJECT_ID == "anbc-test":
    env = "test"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpq"
    resource_sa = f"gcent-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key = f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-test-share"]
    SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-test-share"

if PROJECT_ID == "anbc-prod":
    env = "prod"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpp"
    resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key = f"projects/cvs-key-vault-prod/locations/us-east4/keyRings/gkr-prod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-prod-share"]
    SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-fdl-prod-dag"

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}"
DATA_BUCKET = f"{TENANT}-ent-data-{env}"

# Process work definitions
WORK_MODULES = {
    'generate_process_gid': "unified_pricing.unified_pricing_process_gid",
    'update_process_gid': "unified_pricing.unified_pricing_update_process_gid",
    'vcml_reference_update': "unified_pricing.unified_vcml_reference_update_query",
    'vcml_reference_insert': "unified_pricing.unified_vcml_reference_insert_query",
    'vcml_reference_work_update': "unified_pricing.unified_vcml_reference_work_update_query",
    'pricing_query': "unified_pricing.unified_pricing_query",
    'pricing_deactivate': "unified_pricing.unified_pricing_deactivate_query",
    'pricing_history': "unified_pricing.unified_pricing_history_query",
    'audit_report': "unified_pricing.unified_audit_report"
}


# Task type sequences
TASK_TYPE_SEQUENCES = {
    'type1': [
        'generate_process_gid',
        'pricing_query',
        'pricing_deactivate',
        'pricing_history',
        'audit_report',
        'vcml_reference_update',
        'vcml_reference_insert',
        'vcml_reference_work_update',
        'update_process_gid'
    ],
    'type2': [
        'generate_process_gid',
        'pricing_query',
        'pricing_history',
        'audit_report',
        'vcml_reference_update',
        'vcml_reference_insert',
        'vcml_reference_work_update',
        'update_process_gid'
    ],
    'type2-clone': [
        'generate_process_gid',
        'pricing_query',
        'pricing_history',
        'audit_report',
        'vcml_reference_update',
        'vcml_reference_insert',
        'vcml_reference_work_update',
        'update_process_gid'
    ],
    'type3': [
        'generate_process_gid',
        'pricing_query',
        'pricing_deactivate',
        'pricing_history',
        'audit_report',
        'vcml_reference_update',
        'vcml_reference_insert',
        'vcml_reference_work_update',
        'update_process_gid'
    ],
    'type3-clone': [
        'generate_process_gid',
        'pricing_query',
        'pricing_deactivate',
        'pricing_history',
        'audit_report',
        'vcml_reference_update',
        'vcml_reference_insert',
        'vcml_reference_work_update',
        'update_process_gid'
    ],
    'type4': [
        'generate_process_gid',
        'vcml_reference_update',
        'vcml_reference_work_update',
        'update_process_gid'
    ],
    'type5': [
        'generate_process_gid',
        'vcml_reference_update',
        'vcml_reference_work_update',
        'update_process_gid'
    ],
    'type6': [
        'generate_process_gid',
        'pricing_query',
        'pricing_deactivate',
        'pricing_history',
        'audit_report',
        'vcml_reference_update',
        'vcml_reference_insert',
        'vcml_reference_work_update',
        'update_process_gid'
    ]
}


# Configurations
projConf = "algo.projConf_algo"
sysConf = "sndbx.fdp_env"


# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:abhishek.teli@cvshealth.com"]
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-unified-pricing-dynamic"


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
        raise e


client = get_imper_cred()


def send_inline_email(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id='send_email_notification',
            to=['GDP_Pricing_Management_Team@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id='send_email_notification',
            to=['GDP_Pricing_Management_Team@CVSHealth.com'],
            subject=subject,
            html_content=body,
            files=files
        )
    email_operator.execute(context=context)


def get_task_type_from_config(**context):
    """
    Extract task type from DAG configuration.
    """
    dag_run = context.get('dag_run')
    if dag_run and dag_run.conf:
        return dag_run.conf.get('task_type', 'type1')
    return 'type1'


def determine_task_sequence(**context):
    """
    Determine which tasks to execute based on task type.
    """
    task_type = get_task_type_from_config(**context)
    sequence = TASK_TYPE_SEQUENCES.get(task_type, ['generate_process_gid', 'update_process_gid'])
    
    logging.info(f"Task type: {task_type}, Sequence: {sequence}")
    
    # Return the first task in the sequence to start the flow
    if sequence:
        return sequence[0]
    else:
        return 'skip_execution'


def create_dataproc_job_config(work_module, additional_args=None):
    """
    Create a Dataproc job configuration for a given work module.
    """
    base_args = [
        f"--sysConf={sysConf}",
        f"--work={work_module}",
        f"--projConf={projConf}",
        f"--tenant={TENANT}",
        f"--env={env}",
        f"--compute_mtdt_identifier={compute_mtdt_identifier}"
    ]
    
    if additional_args:
        base_args.extend(additional_args)
    
    return {
        "placement": {
            "cluster_name": f"{cluster_name}"
        },
        "pyspark_job": {
            "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
            "properties": {
                "spark.submit.deployMode": "cluster",
            },
            "args": base_args,
            "python_file_uris": [
                f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
                f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
                f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
                f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"
            ],
            "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
        }
    }


def start_task(**kwargs):
    return "Starting unified pricing workflow"


def end_task(**kwargs):
    return "Unified pricing workflow completed"


def skip_execution(**kwargs):
    raise AirflowSkipException("No valid task sequence found")


default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False
}

custom_email_operator.recipient_email_list = default_dag_args["email"]

with models.DAG(DAG_ID, schedule_interval=schedule_interval, on_success_callback=custom_callable_func,
                on_failure_callback=custom_callable_func, default_args=default_dag_args, tags=DAG_TAGS) as dag:
    
    start = PythonOperator(
        dag=dag,
        task_id="start",
        python_callable=start_task
    )

    end = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end_task
    )

    skip_task = PythonOperator(
        dag=dag,
        task_id="skip_execution",
        python_callable=skip_execution
    )

    # Create Dataproc cluster
    create_dataproc_cluster = TriggerDagRunOperator(
        task_id='create_dataproc_cluster',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        poke_interval=60,
        conf={"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param": "2.1.20-ubuntu20"}
    )

    # Task sequence determination
    determine_sequence = BranchPythonOperator(
        task_id='determine_task_sequence',
        python_callable=determine_task_sequence,
        provide_context=True
    )

    # Create all possible tasks dynamically
    task_operators = {}
    
    for task_key, work_module in WORK_MODULES.items():
        task_operators[task_key] = DataprocSubmitJobOperator(
            task_id=task_key,
            impersonation_chain=connect_sa,
            project_id=COMPUTE_PROJECT_ID,
            region=REGION,
            job=create_dataproc_job_config(work_module)
        )

    # Connect dummy operators for flow control
    join_tasks = DummyOperator(task_id='join_tasks')

    # Basic flow setup
    start >> create_dataproc_cluster >> determine_sequence
    
    # Connect all task operators to the sequence determination
    for task_key, operator in task_operators.items():
        determine_sequence >> operator
        operator >> join_tasks
    
    # Connect skip task
    determine_sequence >> skip_task >> join_tasks
    
    # Final connection
    join_tasks >> end